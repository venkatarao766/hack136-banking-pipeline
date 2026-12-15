from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import DecimalType

spark = (
    SparkSession.builder
    .appName("bq-silver-to-bq-gold-bankeval")
    .getOrCreate()
)

# -------------------------------------------------------------------------
# 1. Configuration
# -------------------------------------------------------------------------
BQ_PROJECT = "project-437b3d91-7f41-4318-ad5"
BQ_SILVER_DATASET = "hack136_ws01_silver_dataset"
BQ_GOLD_DATASET = "hack136_ws01_gold_dataset"
BQ_TEMP_GCS_BUCKET = "hack136"
HIGH_VALUE_THRESHOLD_GBP = 100000

def read_silver(table_name: str):
    return (
        spark.read
        .format("bigquery")
        .option("table", f"{BQ_PROJECT}.{BQ_SILVER_DATASET}.{table_name}")
        .load()
    )

def write_gold(df, table_name: str, mode: str = "overwrite"):
    (
        df.write
        .format("bigquery")
        .option("table", f"{BQ_PROJECT}.{BQ_GOLD_DATASET}.{table_name}")
        .option("temporaryGcsBucket", BQ_TEMP_GCS_BUCKET)
        .option("createDisposition", "CREATE_IF_NEEDED")
        .mode(mode)
        .save()
    )

# -------------------------------------------------------------------------
# 2. Read Silver Tables
# -------------------------------------------------------------------------
customers_df = read_silver("customers").alias("c")
accounts_df = read_silver("accounts").alias("a")
transactions_df = read_silver("transactions").alias("t")

# -------------------------------------------------------------------------
# 3. Joined Transaction Dataset (One Row Per Valid Transaction)
# -------------------------------------------------------------------------
joined_transactions_df = (
    transactions_df
    .join(accounts_df, F.col("t.AccountID") == F.col("a.AccountID"), "inner")
    .join(customers_df, F.col("a.CustomerID") == F.col("c.CustomerID"), "inner")
    .select(
        F.col("t.TransactionID"),
        F.col("t.TransactionDateTime"),
        F.col("t.TransactionTypeID"),
        F.col("t.Amount"),
        F.abs(F.col("t.Amount").cast(DecimalType(18, 2))).alias("AbsAmount"),
        F.col("t.Currency").alias("TransactionCurrency"),
        F.col("t.Channel"),
        F.col("t.MerchantCategory"),
        F.col("t.Description"),
        F.col("t.BalanceAfter"),
        F.col("t.EmployeeID"),
        F.col("a.AccountID"),
        F.col("a.BranchID"),
        F.col("a.AccountTypeID"),
        F.col("a.SortCode"),
        F.col("a.AccountNumber"),
        F.col("a.Status").alias("AccountStatus"),
        F.col("a.CurrentBalance").alias("AccountCurrentBalance"),
        F.col("a.Currency").alias("AccountCurrency"),
        F.col("c.CustomerID"),
        F.col("c.FirstName"),
        F.col("c.LastName"),
        F.concat_ws(" ", F.col("c.FirstName"), F.col("c.LastName")).alias("CustomerFullName"),
        F.col("c.CustomerSegment"),
        F.col("c.KYCStatus"),
        F.col("c.Town"),
        F.col("c.PostCode"),
        F.current_timestamp().alias("_gold_updated_at")
    )
    .dropDuplicates(["TransactionID"])
)

write_gold(joined_transactions_df, "customer_account_transactions")

# -------------------------------------------------------------------------
# 4. KPI 1: Customer Transaction Summary (GBP Transactions, Absolute Value)
#    For each customer, calculate transaction count and total transaction
#    value across their accounts (restricted to GBP).
# -------------------------------------------------------------------------
gbp_txns_df = joined_transactions_df.filter(F.col("TransactionCurrency") == "GBP")

customer_txn_summary_df = (
    customers_df
    .join(
        gbp_txns_df.groupBy("CustomerID").agg(
            F.count("TransactionID").cast("long").alias("gbp_transaction_count"),
            F.coalesce(F.sum("AbsAmount"), F.lit(0).cast(DecimalType(18, 2)))
             .cast(DecimalType(18, 2))
             .alias("total_gbp_transaction_value")
        ),
        on="CustomerID",
        how="left"
    )
    .select(
        F.col("CustomerID"),
        F.concat_ws(" ", F.col("FirstName"), F.col("LastName")).alias("CustomerFullName"),
        F.col("CustomerSegment"),
        F.lit("GBP").alias("Currency"),
        F.coalesce(F.col("gbp_transaction_count"), F.lit(0).cast("long")).alias("transaction_count"),
        F.coalesce(F.col("total_gbp_transaction_value"), F.lit(0).cast(DecimalType(18, 2)))
         .cast(DecimalType(18, 2))
         .alias("total_transaction_value"),
        F.current_timestamp().alias("_gold_updated_at")
    )
    .orderBy(F.col("total_transaction_value").desc(), F.col("CustomerID").asc())
)

write_gold(customer_txn_summary_df, "customer_transaction_summary")

# -------------------------------------------------------------------------
# 5. KPI 2: Top 5 Customers by Transaction Value
#    Rank customers by total GBP transaction value (highest first);
#    use CustomerID ascending to break ties.
# -------------------------------------------------------------------------
top_5_win = Window.orderBy(
    F.col("total_transaction_value").desc(),
    F.col("CustomerID").asc()
)

top_5_customers_df = (
    customer_txn_summary_df
    .withColumn("rank_by_value", F.row_number().over(top_5_win))
    .filter(F.col("rank_by_value") <= 5)
    .select(
        "rank_by_value",
        "CustomerID",
        "CustomerFullName",
        "CustomerSegment",
        "Currency",
        "transaction_count",
        "total_transaction_value",
        "_gold_updated_at"
    )
    .orderBy("rank_by_value")
)

write_gold(top_5_customers_df, "top_5_customers_by_transaction_value")

# -------------------------------------------------------------------------
# 6. KPI 3: High-Value Transactions (> 100,000 GBP)
#    List transactions with amount > 100,000 GBP (where currency is GBP),
#    including customer and account identifiers.
# -------------------------------------------------------------------------
high_value_transactions_df = (
    joined_transactions_df
    .filter(
        (F.col("TransactionCurrency") == "GBP")
        & (F.col("AbsAmount") > F.lit(HIGH_VALUE_THRESHOLD_GBP).cast(DecimalType(18, 2)))
    )
    .select(
        "TransactionID",
        "TransactionDateTime",
        "CustomerID",
        "CustomerFullName",
        "AccountID",
        "AccountNumber",
        "SortCode",
        "TransactionCurrency",
        "Amount",
        "AbsAmount",
        "Channel",
        "MerchantCategory",
        "Description",
        "_gold_updated_at"
    )
    .orderBy(F.col("AbsAmount").desc(), F.col("TransactionID").asc())
)

write_gold(high_value_transactions_df, "high_value_transactions")

# Optional preview
customer_txn_summary_df.show(10, truncate=False)
top_5_customers_df.show(truncate=False)
high_value_transactions_df.show(20, truncate=False)