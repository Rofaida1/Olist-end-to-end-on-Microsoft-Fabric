# Olist end-to-end on Microsoft Fabric

## Dataset
[Brazilian E-Commerce by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce): about 100k real, anonymised orders (2016-2018). Check its licence on Kaggle (non-commercial) before reusing it.

- Several related tables, giving real joins and a star schema (order items fact).
- `customer_unique_id` can appear with different locations over time: a natural SCD2 dimension.
- KPIs: revenue, average order value, freight %, on-time delivery %.
- It has no live feed or native daily drops. We replay it as daily batches and skip Eventstream.

## Architecture
```mermaid
flowchart LR
  S[Replay script] --> L[lh_bronze Files/landing/yyyymmdd]
  L -- _manifest.json created --> A[Activator]
  A --> P[pl_ingest_olist]
  P --> V[nb_validate_arrival]
  V -- invalid --> Q[Files/quarantine]
  V -- valid --> B[nb_bronze_ingest] --> SV[nb_silver_transform] --> G[nb_gold_model]
  B --> AR[Files/archive]
  G --> SM[Direct Lake model] --> R[Report] --> KA[KPI alerts]
  P -- on failure --> M[Outlook email]
  W[Workspace job events] --> WA[Activator failure alert]
```

## Repository
```
README.md
scripts/                 local helpers (not Fabric items)
  prepare_olist_batches.py
  make_test_batches.py
fabric/                  Git folder of ws_olist_dev; Fabric writes item folders here:
  lh_bronze.Lakehouse/  lh_silver.Lakehouse/  lh_gold.Lakehouse/
  vl_olist_config.VariableLibrary/
  nb_setup_metadata.Notebook/  nb_validate_arrival.Notebook/
  nb_bronze_ingest.Notebook/  nb_silver_transform.Notebook/  nb_gold_model.Notebook/
  pl_ingest_olist.DataPipeline/
  act_olist.Reflex/
  sm_olist.SemanticModel/  rpt_olist.Report/
```
The `.py` files delivered in `fabric/` are source to paste into Fabric notebooks. After you commit from Fabric, delete the loose copies.

## Phase 1: Foundation
1. Create `ws_olist_dev`, `ws_olist_test`, `ws_olist_prod` on Fabric capacity.
2. In Dev create `lh_bronze`, `lh_silver`, `lh_gold`. In `lh_bronze/Files` create `landing`, `archive`, `quarantine`.
3. Create a GitHub repo with `main`, then a `dev` branch. Dev workspace settings > Git integration: branch `dev`, folder `fabric`. Promote to `main` by pull request. Do not connect Test or Prod to Git.
4. Create Variable Library `vl_olist_config` (all String):

| Variable | Default (Dev) | Test / Prod |
|---|---|---|
| env_name | dev | test / prod |
| landing_path | Files/landing | same |
| quarantine_path | Files/quarantine | same |
| bronze_lakehouse_id | Dev GUID | that stage's GUID |
| silver_lakehouse_id | Dev GUID | that stage's GUID |
| gold_lakehouse_id | Dev GUID | that stage's GUID |
| alert_email_to | your address | per stage |

5. Create deployment pipeline `dp_olist_e2e` and assign the three workspaces. Test/Prod GUIDs exist only after the first deployment of the lakehouses: then fill the value sets and select the active set in each workspace.
6. Create `nb_setup_metadata` and `nb_validate_arrival`, attach `lh_bronze` as default lakehouse, run setup once.

## Phase 2: Source arrival validation

### Generate and upload data
```
python scripts/prepare_olist_batches.py --src ./olist_raw --out ./batches --days 5
python scripts/make_test_batches.py ./batches/20180101 ./tests
```
Upload a batch to `Files/landing/<yyyymmdd>/`: **all CSVs first, `_manifest.json` last.** The manifest is the "batch complete" signal, so one batch starts one run, not seven.

### Pipeline `pl_ingest_olist` (arrival stage)
Parameter `p_batch_id` (String, default empty). Variable `v_batch_id` (String). Pipeline concurrency: 1.

1. **Set variable** `v_batch_id`:
```
@if(empty(pipeline().parameters.p_batch_id), last(split(coalesce(pipeline()?.TriggerEvent?.FolderName, ''), '/')), pipeline().parameters.p_batch_id)
```
2. **Get Metadata** `gm_batch`: lh_bronze, Files, directory `@concat('landing/', variables('v_batch_id'))`. Field list: `Exists`, `Child items`.
3. **Notebook** `act_validate` (on success of step 2): `nb_validate_arrival`, retry 0, base parameters (String):

| Name | Value |
|---|---|
| p_batch_id | `@variables('v_batch_id')` |
| p_run_id | `@pipeline().RunId` |
| p_pipeline_name | `@pipeline().PipelineName` |

The notebook checks file count itself, so a missing folder or file is logged the same way as other errors. Set `Exists` in Get Metadata so a missing folder returns false instead of failing first. Test this case in your tenant.

### Event trigger
In the pipeline choose **Add trigger**:
- Source: OneLake events, `lh_bronze`, folder `Files/landing`.
- Event: `Microsoft.Fabric.OneLake.FileCreated`.
- Filter: subject **ends with** `/_manifest.json`.
- Action: run `pl_ingest_olist`; save in Activator `act_olist`.

After the first real event, check `v_batch_id` in the run's activity output. It should be the 8-digit folder name.

### Tests
| Batch | Expected |
|---|---|
| 20180101 | SUCCEEDED |
| 20990101 | FAILED: required file missing |
| 20990102 | FAILED: below minimum size |
| 20990103 | FAILED: missing columns |
| 20990104 | FAILED: wrong field count |
| 20990105 | SUCCEEDED with a drift warning |

```sql
SELECT batch_id, run_status, rows_read, error_message
FROM audit_pipeline_runs ORDER BY started_at DESC;
```
Note: a successful batch stays in `landing` until Phase 3 archives it.
