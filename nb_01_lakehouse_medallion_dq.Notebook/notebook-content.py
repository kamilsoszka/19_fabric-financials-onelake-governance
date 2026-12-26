# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b8ebf6b9-34e3-4a65-a783-cde498d0ec78",
# META       "default_lakehouse_name": "lh_financials",
# META       "default_lakehouse_workspace_id": "8d424610-5107-4e44-a5d4-3ff56b08dd7b",
# META       "known_lakehouses": [
# META         {
# META           "id": "b8ebf6b9-34e3-4a65-a783-cde498d0ec78"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

%pip install openpyxl -q

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import datetime
import os
import uuid
import requests
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType
from pyspark.sql.window import Window

# ==============================================================================
# 1. SCHEMATY MEDALLION + POBRANIE ŹRÓDŁA DO BRONZE
# ==============================================================================
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

SOURCE_URL = "https://go.microsoft.com/fwlink/?LinkID=521962"
LANDING_DIR = "/lakehouse/default/Files/landing"
LANDING_PATH = f"{LANDING_DIR}/Financial_Sample.xlsx"
BATCH_ID = str(uuid.uuid4())
RUN_TS = datetime.datetime.now(datetime.timezone.utc).isoformat()

os.makedirs(LANDING_DIR, exist_ok=True)
if not os.path.exists(LANDING_PATH):
    resp = requests.get(SOURCE_URL, allow_redirects=True, timeout=30)
    resp.raise_for_status()
    with open(LANDING_PATH, "wb") as f:
        f.write(resp.content)
    print(f"Downloaded: {LANDING_PATH} ({len(resp.content)} bytes)")

# keep_default_na=False chroni "None" w kolumnie Discount Band przed zamiana na NaN
pdf = pd.read_excel(LANDING_PATH, sheet_name=0, engine="openpyxl", keep_default_na=False)
pdf.columns = [c.strip().lower().replace(" ", "_") for c in pdf.columns]

df_bronze = (
    spark.createDataFrame(pdf)
    .withColumn("_batch_id", F.lit(BATCH_ID))
    .withColumn("_ingested_at", F.lit(RUN_TS))
    .withColumn("_source_file", F.lit("Financial_Sample.xlsx"))
)
df_bronze.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("bronze.financials_raw")

# ==============================================================================
# 2. SILVER (CZYSZCZENIE, DECIMAL, REGUŁY BIZNESOWE)
# ==============================================================================
df_silver = (
    spark.table("bronze.financials_raw")
    .select(
        F.trim(F.col("segment")).alias("segment"),
        F.trim(F.col("country")).alias("country"),
        F.trim(F.col("product")).alias("product"),
        F.when(F.trim(F.col("discount_band")) == "", F.lit("None"))
         .otherwise(F.trim(F.col("discount_band"))).alias("discount_band"),
        F.col("units_sold").cast(DecimalType(18, 2)).alias("units_sold"),
        F.col("manufacturing_price").cast(DecimalType(18, 2)).alias("manufacturing_price"),
        F.col("sale_price").cast(DecimalType(18, 2)).alias("sale_price"),
        F.col("gross_sales").cast(DecimalType(18, 4)).alias("gross_sales"),
        F.col("discounts").cast(DecimalType(18, 4)).alias("discounts"),
        F.col("sales").cast(DecimalType(18, 4)).alias("net_sales"),
        F.col("cogs").cast(DecimalType(18, 4)).alias("cogs"),
        F.col("profit").cast(DecimalType(18, 4)).alias("profit"),
        F.to_date(F.col("date")).alias("order_date"),
        F.col("month_number").cast(IntegerType()).alias("month_number"),
        F.trim(F.col("month_name")).alias("month_name"),
        F.col("year").cast(IntegerType()).alias("year"),
    )
    .withColumn("is_loss_making", F.when(F.col("profit") < 0, F.lit(1)).otherwise(F.lit(0)).cast(IntegerType()))
)
df_silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.financials")

# ==============================================================================
# 3. GOLD (STAR SCHEMA)
# ==============================================================================
silver = spark.table("silver.financials")

df_dates = spark.sql("""
    SELECT
        CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
        d AS date,
        YEAR(d) AS year,
        CONCAT('Q', QUARTER(d)) AS quarter,
        QUARTER(d) AS quarter_number,
        MONTH(d) AS month_number,
        DATE_FORMAT(d, 'MMMM') AS month_name,
        DATE_FORMAT(d, 'MMM') AS month_short,
        DATE_FORMAT(d, 'yyyy-MM') AS year_month,
        CASE WHEN YEAR(d) = 2013 THEN FALSE ELSE TRUE END AS is_complete_year
    FROM (
        SELECT EXPLODE(SEQUENCE(TO_DATE('2013-09-01'), TO_DATE('2014-12-31'), INTERVAL 1 DAY)) AS d
    )
""")
df_dates.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_date")

dim_segment = (
    silver.select("segment").distinct()
    .withColumn("segment_key", F.row_number().over(Window.orderBy("segment")).cast(IntegerType()))
    .select("segment_key", F.col("segment").alias("segment_name"))
)
dim_segment.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_segment")

dim_geography = (
    silver.select("country").distinct()
    .withColumn("geography_key", F.row_number().over(Window.orderBy("country")).cast(IntegerType()))
    .withColumn(
        "region",
        F.when(F.col("country").isin("France", "Germany"), F.lit("EMEA"))
         .otherwise(F.lit("North America")),
    )
    .select("geography_key", F.col("country").alias("country_name"), "region")
)
dim_geography.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_geography")

dim_product = (
    silver.select("product", "manufacturing_price").distinct()
    .withColumn("product_key", F.row_number().over(Window.orderBy("product")).cast(IntegerType()))
    .select("product_key", F.col("product").alias("product_name"), "manufacturing_price")
)
dim_product.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_product")

dim_discount = (
    silver.select("discount_band").distinct()
    .withColumn(
        "discount_tier_order",
        F.when(F.col("discount_band") == "None", 1)
         .when(F.col("discount_band") == "Low", 2)
         .when(F.col("discount_band") == "Medium", 3)
         .otherwise(4)
         .cast(IntegerType()),
    )
    .withColumn("discount_key", F.col("discount_tier_order"))
    .select("discount_key", "discount_band", "discount_tier_order")
)
dim_discount.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_discount")

df_fact = (
    silver.alias("s")
    .join(spark.table("gold.dim_date").alias("d"), F.col("s.order_date") == F.col("d.date"), "inner")
    .join(spark.table("gold.dim_segment").alias("seg"), F.col("s.segment") == F.col("seg.segment_name"), "inner")
    .join(spark.table("gold.dim_geography").alias("g"), F.col("s.country") == F.col("g.country_name"), "inner")
    .join(spark.table("gold.dim_product").alias("p"), F.col("s.product") == F.col("p.product_name"), "inner")
    .join(spark.table("gold.dim_discount").alias("disc"), F.col("s.discount_band") == F.col("disc.discount_band"), "inner")
    .select(
        F.col("d.date_key"),
        F.col("seg.segment_key"),
        F.col("g.geography_key"),
        F.col("p.product_key"),
        F.col("disc.discount_key"),
        F.col("s.units_sold"),
        F.col("s.sale_price"),
        F.col("s.gross_sales"),
        F.col("s.discounts"),
        F.col("s.net_sales"),
        F.col("s.cogs"),
        F.col("s.profit"),
        F.col("s.is_loss_making"),
    )
)
df_fact.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.fact_financials")

# Tabela-kotwica dla miar DAX w Direct Lake on OneLake
spark.sql("SELECT CAST(1 AS INT) AS _measure_anchor").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.measures_anchor")

# ==============================================================================
# 4. DATA QUALITY & FINANCIAL RECONCILIATION
# ==============================================================================
fact = spark.table("gold.fact_financials")
bronze_cnt = spark.table("bronze.financials_raw").count()
silver_cnt = spark.table("silver.financials").count()
fact_cnt = fact.count()

totals = fact.agg(
    F.sum("gross_sales").alias("gross"),
    F.sum("discounts").alias("disc"),
    F.sum("net_sales").alias("net"),
    F.sum("cogs").alias("cogs"),
    F.sum("profit").alias("profit"),
    F.sum("units_sold").alias("units"),
    F.sum("is_loss_making").alias("loss_deals"),
).collect()[0]

net_diff = abs(float(totals["gross"]) - float(totals["disc"]) - float(totals["net"]))
profit_diff = abs(float(totals["net"]) - float(totals["cogs"]) - float(totals["profit"]))

none_band_cnt = (
    fact.join(spark.table("gold.dim_discount"), "discount_key")
    .filter(F.col("discount_band") == "None")
    .count()
)
neg_units_cnt = fact.filter(F.col("units_sold") <= 0).count()

ri_orphans = (
    fact.join(spark.table("gold.dim_date"), "date_key", "left_anti").count()
    + fact.join(spark.table("gold.dim_segment"), "segment_key", "left_anti").count()
    + fact.join(spark.table("gold.dim_geography"), "geography_key", "left_anti").count()
    + fact.join(spark.table("gold.dim_product"), "product_key", "left_anti").count()
    + fact.join(spark.table("gold.dim_discount"), "discount_key", "left_anti").count()
)

checks = [
    ("Bronze row count", "Row Count", "700", str(bronze_cnt), bronze_cnt == 700),
    ("Silver row count", "Row Count", "700", str(silver_cnt), silver_cnt == 700),
    ("Gold Fact row count", "Row Count", "700", str(fact_cnt), fact_cnt == 700),
    ("DimDate continuous rows", "Calendar", "487", str(spark.table("gold.dim_date").count()), spark.table("gold.dim_date").count() == 487),
    ("DimSegment row count", "Dimension", "5", str(spark.table("gold.dim_segment").count()), spark.table("gold.dim_segment").count() == 5),
    ("DimGeography row count", "Dimension", "5", str(spark.table("gold.dim_geography").count()), spark.table("gold.dim_geography").count() == 5),
    ("DimProduct row count", "Dimension", "6", str(spark.table("gold.dim_product").count()), spark.table("gold.dim_product").count() == 6),
    ("DimDiscount row count", "Dimension", "4", str(spark.table("gold.dim_discount").count()), spark.table("gold.dim_discount").count() == 4),
    ("None discount band preserved", "Domain", "53", str(none_band_cnt), none_band_cnt == 53),
    ("Referential Integrity orphans", "RI", "0", str(ri_orphans), ri_orphans == 0),
    ("Gross - Discounts = Net Sales diff", "Reconciliation", "< 0.05", f"{net_diff:.4f}", net_diff < 0.05),
    ("Net Sales - COGS = Profit diff", "Reconciliation", "< 0.05", f"{profit_diff:.4f}", profit_diff < 0.05),
]

dq_rows = [
    {
        "batch_id": BATCH_ID,
        "executed_at": RUN_TS,
        "check_name": name,
        "category": cat,
        "expected_value": exp,
        "actual_value": act,
        "status": "PASSED" if ok else "FAILED",
    }
    for name, cat, exp, act, ok in checks
]
df_dq = spark.createDataFrame(dq_rows)
df_dq.write.mode("append").option("mergeSchema", "true").saveAsTable("gold.dq_run_log")

df_dq.show(20, truncate=False)
print(
    f"\nSUMMARY -> Gross: {float(totals['gross']):,.2f} | Discounts: {float(totals['disc']):,.2f} | "
    f"Net Sales: {float(totals['net']):,.2f} | COGS: {float(totals['cogs']):,.2f} | "
    f"Profit: {float(totals['profit']):,.2f} | Units: {float(totals['units']):,.2f} | "
    f"Loss-making deals: {int(totals['loss_deals'])}"
)

failed = [c[0] for c in checks if not c[4]]
if failed or neg_units_cnt > 0:
    raise ValueError(f"DQ checks failed: {failed}, negative units: {neg_units_cnt}")
print("\nALL 12 DATA QUALITY & RECONCILIATION CHECKS PASSED!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
