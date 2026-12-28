# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "9bf3b13f-535e-4ae6-ae53-e12583fe919f",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "56acf212-50c3-4050-949f-f1a0a0924dd7",
# META       "known_lakehouses": [
# META         {
# META           "id": "9bf3b13f-535e-4ae6-ae53-e12583fe919f"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
# Fabric notebook: nb_setup_metadata  | default lakehouse: lh_bronze | run once per workspace (safe to rerun)
# Deployment pipelines move item definitions, not table data, so run this in Dev, Test and Prod.

spark.sql("""
CREATE TABLE IF NOT EXISTS meta_expected_files (
    dataset          STRING        NOT NULL,
    file_pattern     STRING        NOT NULL,   -- regex, matched against the whole file name
    min_bytes        BIGINT        NOT NULL,
    required_columns ARRAY<STRING> NOT NULL,
    is_required      BOOLEAN       NOT NULL,
    is_active        BOOLEAN       NOT NULL
) USING DELTA
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS audit_pipeline_runs (
    run_id           STRING,
    pipeline_name    STRING,
    batch_id         STRING,
    layer            STRING,      -- arrival | bronze | silver | gold
    rows_read        BIGINT,
    rows_loaded      BIGINT,
    rows_quarantined BIGINT,
    run_status       STRING,      -- SUCCEEDED | FAILED
    error_message    STRING,
    started_at       TIMESTAMP,
    finished_at      TIMESTAMP
) USING DELTA
""")

def spec(name, cols, min_bytes=50):
    return (name, rf"{name}\.csv", min_bytes, cols.split(","), True, True)

rows = [
    spec("orders", "order_id,customer_id,order_status,order_purchase_timestamp,"
                   "order_delivered_customer_date,order_estimated_delivery_date"),
    spec("order_items", "order_id,order_item_id,product_id,seller_id,price,freight_value"),
    spec("order_payments", "order_id,payment_sequential,payment_type,payment_installments,payment_value"),
    spec("customers", "customer_id,customer_unique_id,customer_zip_code_prefix,customer_city,customer_state"),
    spec("products", "product_id,product_category_name"),
    spec("sellers", "seller_id,seller_zip_code_prefix,seller_city,seller_state"),
    spec("category_translation", "product_category_name,product_category_name_english"),
]

(spark.createDataFrame(rows, spark.table("meta_expected_files").schema)
      .createOrReplaceTempView("src_expected"))

spark.sql("""
MERGE INTO meta_expected_files t USING src_expected s ON t.dataset = s.dataset
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
