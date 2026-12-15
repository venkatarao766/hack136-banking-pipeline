from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import DecimalType

spark = (
    SparkSession.builder
    .appName("bq-bronze-to-bq-silver-bankeval")
    .getOrCreate()
)

# -------------------------------------------------------------------------
# 1. Configuration
# -------------------------------------------------------------------------
BQ_PROJECT = "project-437b3d91-7f41-4318-ad5"
BQ_BRONZE_DATASET = "hack136_ws01_bronze_dataset"
BQ_SILVER_DATASET = "hack136_ws01_silver_dataset"
BQ_TEMP_GCS_BUCKET = "hack136"

def read_bronze(table_name: str):
    return (
        spark.read
        .format("bigquery")
        .option("table", f"{BQ_PROJECT}.{BQ_BRONZE_DATASET}.{table_name}")
        .load()
    )

def write_silver_overwrite(df, table_name: str):
    """Overwrites Silver table with full current state after SCD Type 1 merge."""
    (
        df.write
        .format("bigquery")
        .option("table", f"{BQ_PROJECT}.{BQ_SILVER_DATASET}.{table_name}")
        .option("temporaryGcsBucket", BQ_TEMP_GCS_BUCKET)
        .option("createDisposition", "CREATE_IF_NEEDED")
        .mode("overwrite")
        .save()
    )

# -------------------------------------------------------------------------
# 2. Read Bronze Tables & Normalize Types
# -------------------------------------------------------------------------
raw_customers = (
    read_bronze("customers")
    .withColumn("CustomerID", F.col("CustomerID").cast("long"))
    .withColumn("DateOfBirth", F.to_date(F.col("DateOfBirth")))
    .withColumn("CreatedDate", F.col("CreatedDate").cast("timestamp"))
    .withColumn("_ingested_at", F.col("_ingested_at").cast("timestamp"))
)

raw_accounts = (
    read_bronze("accounts")
    .withColumn("AccountID", F.col("AccountID").cast("long"))
    .withColumn("CustomerID", F.col("CustomerID").cast("long"))
    .withColumn("BranchID", F.col("BranchID").cast("int"))
    .withColumn("AccountTypeID", F.col("AccountTypeID").cast("int"))
    .withColumn("OpenDate", F.to_date(F.col("OpenDate")))
    .withColumn("CloseDate", F.to_date(F.col("CloseDate")))
    .withColumn("CurrentBalance", F.col("CurrentBalance").cast(DecimalType(18, 2)))
    .withColumn("_ingested_at", F.col("_ingested_at").cast("timestamp"))
)

raw_transactions = (
    read_bronze("transactions")
    .withColumn("TransactionID", F.col("TransactionID").cast("long"))
    .withColumn("AccountID", F.col("AccountID").cast("long"))
    .withColumn("TransactionTypeID", F.col("TransactionTypeID").cast("int"))
    .withColumn("TransactionDateTime", F.col("TransactionDateTime").cast("timestamp"))
    .withColumn("Amount", F.col("Amount").cast(DecimalType(18, 2)))
    .withColumn("BalanceAfter", F.col("BalanceAfter").cast(DecimalType(18, 2)))
    .withColumn("EmployeeID", F.col("EmployeeID").cast("long"))
    .withColumn("_ingested_at", F.col("_ingested_at").cast("timestamp"))
)

# -------------------------------------------------------------------------
# 3. Helper: Missing Keys + Deduplication (Deterministic Tie-Breaker)
#    Rule: Keep latest _ingested_at, then latest _source_file, then
#    non-null row hash to make replays 100% deterministic.
# -------------------------------------------------------------------------
def clean_keys_and_dedupe(df, pk_cols: list[str], required_non_null_cols: list[str], order_cols: list[str]):
    missing_cond = F.lit(False)
    for c in required_non_null_cols:
        missing_cond = missing_cond | F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "")

    missing_rejected = df.filter(missing_cond)
    valid_keys_df = df.filter(~missing_cond)

    tie_breaker_expr = F.sha2(
        F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")) for c in df.columns if not c.startswith("_")]),
        256
    )

    dedupe_win = (
        Window.partitionBy(*[F.col(k) for k in pk_cols])
        .orderBy(
            *[F.col(o).desc_nulls_last() for o in order_cols],
            tie_breaker_expr.desc()
        )
    )

    ranked = valid_keys_df.withColumn("_rn", F.row_number().over(dedupe_win))
    deduped = ranked.filter(F.col("_rn") == 1).drop("_rn")
    dup_rejected = ranked.filter(F.col("_rn") > 1).drop("_rn")

    return deduped, missing_rejected.count(), dup_rejected.count()

# Customers: PK = CustomerID
cust_dedup, cust_miss_cnt, cust_dup_cnt = clean_keys_and_dedupe(
    raw_customers,
    pk_cols=["CustomerID"],
    required_non_null_cols=["CustomerID"],
    order_cols=["_ingested_at", "_source_file"]
)

# Accounts: PK = AccountID, FK = CustomerID
acct_dedup_pre, acct_miss_cnt, acct_dup_cnt_pre = clean_keys_and_dedupe(
    raw_accounts,
    pk_cols=["AccountID"],
    required_non_null_cols=["AccountID", "CustomerID"],
    order_cols=["_ingested_at", "_source_file"]
)

# Transactions: PK = TransactionID, FK = AccountID
txn_dedup_pre, txn_miss_cnt, txn_dup_cnt_pre = clean_keys_and_dedupe(
    raw_transactions,
    pk_cols=["TransactionID"],
    required_non_null_cols=["TransactionID", "AccountID"],
    order_cols=["_ingested_at", "_source_file"]
)

# -------------------------------------------------------------------------
# 4. SCD Type 1 Upsert (Insert New + Update Existing) for Customers & Accounts
#    Note: On Day 1 replay, re-running with the same Bronze data produces the
#    exact same current state with zero duplicate business keys.
# -------------------------------------------------------------------------
def scd_type_1_merge(target_df, incoming_df, key_col: str):
    if target_df is None:
        return (
            incoming_df
            .withColumn("_silver_updated_at", F.current_timestamp())
        )

    # Full outer join on business key so incoming updates overwrite existing
    # and unmatched existing records remain untouched.
    merged = (
        incoming_df.alias("inc")
        .join(target_df.alias("tgt"), F.col(f"inc.{key_col}") == F.col(f"tgt.{key_col}"), "full_outer")
    )

    out_cols = [c for c in incoming_df.columns if not c.startswith("_")]
    projected = [
        F.coalesce(F.col(f"inc.{c}"), F.col(f"tgt.{c}")).alias(c)
        for c in out_cols
    ] + [
        F.coalesce(F.col("inc._source_file"), F.col("tgt._source_file")).alias("_source_file"),
        F.coalesce(F.col("inc._ingested_at"), F.col("tgt._ingested_at")).alias("_ingested_at"),
        F.when(F.col(f"inc.{key_col}").isNotNull(), F.current_timestamp())
         .otherwise(F.col("tgt._silver_updated_at"))
         .alias("_silver_updated_at")
    ]
    return merged.select(*projected)

def load_existing_silver_if_exists(table_name: str):
    full_name = f"{BQ_PROJECT}.{BQ_SILVER_DATASET}.{table_name}"
    try:
        return (
            spark.read
            .format("bigquery")
            .option("table", full_name)
            .load()
        )
    except Exception:
        return None

existing_silver_customers = load_existing_silver_if_exists("customers")
existing_silver_accounts = load_existing_silver_if_exists("accounts")

silver_customers_all = scd_type_1_merge(existing_silver_customers, cust_dedup, "CustomerID")
silver_accounts_all = scd_type_1_merge(existing_silver_accounts, acct_dedup_pre, "AccountID")

# -------------------------------------------------------------------------
# 5. Unmatched Relationship Validation (Referential Integrity)
#    Exclude accounts without a matching customer and transactions without
#    a matching account; report rejected counts.
# -------------------------------------------------------------------------
valid_customer_ids = silver_customers_all.select("CustomerID").distinct()

valid_accounts = (
    silver_accounts_all.alias("a")
    .join(valid_customer_ids.alias("c"), F.col("a.CustomerID") == F.col("c.CustomerID"), "inner")
    .select("a.*")
)
unmatched_accounts_cnt = silver_accounts_all.count() - valid_accounts.count()

valid_account_ids = valid_accounts.select("AccountID").distinct()

valid_transactions = (
    txn_dedup_pre.alias("t")
    .join(valid_account_ids.alias("a"), F.col("t.AccountID") == F.col("a.AccountID"), "inner")
    .select("t.*")
    .withColumn("_silver_updated_at", F.current_timestamp())
)
unmatched_transactions_cnt = txn_dedup_pre.count() - valid_transactions.count()

# -------------------------------------------------------------------------
# 6. Write Silver Tables & Log Validation Summary Counts
# -------------------------------------------------------------------------
write_silver_overwrite(silver_customers_all, "customers")
write_silver_overwrite(valid_accounts, "accounts")
write_silver_overwrite(valid_transactions, "transactions")

validation_summary = [
    ("customers", "missing_key_fields", cust_miss_cnt),
    ("customers", "duplicate_business_keys", cust_dup_cnt),
    ("accounts", "missing_key_fields", acct_miss_cnt),
    ("accounts", "duplicate_business_keys", acct_dup_cnt_pre),
    ("accounts", "unmatched_customer_id", unmatched_accounts_cnt),
    ("transactions", "missing_key_fields", txn_miss_cnt),
    ("transactions", "duplicate_business_keys", txn_dup_cnt_pre),
    ("transactions", "unmatched_account_id", unmatched_transactions_cnt),
]

summary_df = spark.createDataFrame(
    validation_summary,
    ["entity", "validation_rule", "rejected_record_count"]
)
summary_df.show(truncate=False)