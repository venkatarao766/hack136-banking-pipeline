from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    LongType, DecimalType, TimestampType
)

spark = (
    SparkSession.builder
    .appName("gcs-to-bq-bronze-interleaved")
    .getOrCreate()
)

# -------------------------------------------------------------------------
# 1. Configuration (update bucket, project, dataset, and temp GCS bucket)
# -------------------------------------------------------------------------
GCS_INPUT_PATH = "gs://hack136/source_data/hack136_ws01_Source data_EvalDB_Day0_Interleaved.txt"
BQ_PROJECT = "project-437b3d91-7f41-4318-ad5"
BQ_BRONZE_DATASET = "hack136_ws01_bronze_dataset"
BQ_TEMP_GCS_BUCKET = "hack136"  # Required by spark-bigquery-connector

# -------------------------------------------------------------------------
# 2. Read raw lines with file metadata & sequence order within each file
# -------------------------------------------------------------------------
raw_df = (
    spark.read.text(GCS_INPUT_PATH)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_line_num", F.monotonically_increasing_id())
)

# Identify entity blocks starting at HDR|<ENTITY> and ending before FTR| or next HDR|
# Using windowing per _source_file to assign each line to its active entity header
file_win = Window.partitionBy("_source_file").orderBy("_line_num")

tagged_df = (
    raw_df
    .withColumn(
        "_header_entity",
        F.when(F.col("value").startswith("HDR|"), F.split(F.col("value"), r"\|").getItem(1))
    )
    .withColumn(
        "_active_entity",
        F.last("_header_entity", ignorenulls=True).over(file_win)
    )
    .filter(
        F.col("_active_entity").isin("ACCOUNTS", "CUSTOMERS", "TRANSACTIONS")
        & (~F.col("value").startswith("HDR|"))
        & (~F.col("value").startswith("FTR|"))
        & (F.trim(F.col("value")) != "")
    )
)

# Optional: verify FTR|RECORDCOUNT|<n> per entity/file if needed
ftr_df = (
    raw_df.filter(F.col("value").startswith("FTR|RECORDCOUNT|"))
    .withColumn("parts", F.split(F.col("value"), r"\|"))
    .select("_source_file", F.col("parts").getItem(2).cast("long").alias("footer_count"))
)

# -------------------------------------------------------------------------
# 3. Helper to parse a specific entity into a typed DataFrame
# -------------------------------------------------------------------------
def build_entity_df(df, entity_name: str, columns: list[str], schema: StructType):
    entity_rows = (
        df.filter(F.col("_active_entity") == entity_name)
        .withColumn("parts", F.split(F.col("value"), r"\|"))
    )

    # Skip the column-header line (starts with first column name, e.g. "AccountID|")
    first_col = columns[0]
    data_rows = entity_rows.filter(~F.col("value").startswith(f"{first_col}|"))

    select_exprs = [
        F.nullif(F.trim(F.col("parts").getItem(idx)), F.lit("")).alias(col_name)
        for idx, col_name in enumerate(columns)
    ]

    parsed = data_rows.select(*select_exprs, F.col("_source_file"))

    for field in schema.fields:
        parsed = parsed.withColumn(field.name, F.col(field.name).cast(field.dataType))

    return (
        parsed
        .withColumn("_ingested_at", F.current_timestamp())
        .select([f.name for f in schema.fields] + ["_source_file", "_ingested_at"])
    )

# -------------------------------------------------------------------------
# 4. Define schemas & build DataFrames for accounts, customers, transactions
# -------------------------------------------------------------------------
accounts_cols = [
    "AccountID", "CustomerID", "BranchID", "AccountTypeID", "SortCode",
    "AccountNumber", "OpenDate", "CloseDate", "Status", "CurrentBalance", "Currency"
]
accounts_schema = StructType([
    StructField("AccountID", LongType(), True),
    StructField("CustomerID", LongType(), True),
    StructField("BranchID", IntegerType(), True),
    StructField("AccountTypeID", IntegerType(), True),
    StructField("SortCode", StringType(), True),
    StructField("AccountNumber", StringType(), True),
    StructField("OpenDate", TimestampType(), True),
    StructField("CloseDate", TimestampType(), True),
    StructField("Status", StringType(), True),
    StructField("CurrentBalance", DecimalType(18, 2), True),
    StructField("Currency", StringType(), True),
])

customers_cols = [
    "CustomerID", "FirstName", "LastName", "DateOfBirth",
    "NationalInsuranceNumber", "Email", "Phone", "AddressLine1",
    "Town", "County", "PostCode", "CustomerSegment", "KYCStatus", "CreatedDate"
]
customers_schema = StructType([
    StructField("CustomerID", LongType(), True),
    StructField("FirstName", StringType(), True),
    StructField("LastName", StringType(), True),
    StructField("DateOfBirth", TimestampType(), True),
    StructField("NationalInsuranceNumber", StringType(), True),
    StructField("Email", StringType(), True),
    StructField("Phone", StringType(), True),
    StructField("AddressLine1", StringType(), True),
    StructField("Town", StringType(), True),
    StructField("County", StringType(), True),
    StructField("PostCode", StringType(), True),
    StructField("CustomerSegment", StringType(), True),
    StructField("KYCStatus", StringType(), True),
    StructField("CreatedDate", TimestampType(), True),
])

transactions_cols = [
    "TransactionID", "AccountID", "TransactionTypeID", "TransactionDateTime",
    "Amount", "Currency", "Channel", "MerchantCategory", "Description",
    "BalanceAfter", "EmployeeID"
]
transactions_schema = StructType([
    StructField("TransactionID", LongType(), True),
    StructField("AccountID", LongType(), True),
    StructField("TransactionTypeID", IntegerType(), True),
    StructField("TransactionDateTime", TimestampType(), True),
    StructField("Amount", DecimalType(18, 2), True),
    StructField("Currency", StringType(), True),
    StructField("Channel", StringType(), True),
    StructField("MerchantCategory", StringType(), True),
    StructField("Description", StringType(), True),
    StructField("BalanceAfter", DecimalType(18, 2), True),
    StructField("EmployeeID", LongType(), True),
])

accounts_df = build_entity_df(tagged_df, "ACCOUNTS", accounts_cols, accounts_schema)
customers_df = build_entity_df(tagged_df, "CUSTOMERS", customers_cols, customers_schema)
transactions_df = build_entity_df(tagged_df, "TRANSACTIONS", transactions_cols, transactions_schema)

# -------------------------------------------------------------------------
# 5. Write DataFrames to BigQuery Bronze Dataset
# -------------------------------------------------------------------------
def write_to_bq_bronze(df, table_name: str, mode: str = "append"):
    full_table = f"{BQ_PROJECT}.{BQ_BRONZE_DATASET}.{table_name}"
    (
        df.write
        .format("bigquery")
        .option("table", full_table)
        .option("temporaryGcsBucket", BQ_TEMP_GCS_BUCKET)
        .option("createDisposition", "CREATE_IF_NEEDED")
        .mode(mode)
        .save()
    )

write_to_bq_bronze(accounts_df, "accounts", mode="append")
write_to_bq_bronze(customers_df, "customers", mode="append")
write_to_bq_bronze(transactions_df, "transactions", mode="append")