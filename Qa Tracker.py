# ==== Append-all → SQL dedup by (Created, Interface_ID, Pay_Group, Country) ====
from pyspark.sql import functions as F, types as T
import os
import re

# ── Directory containing all Global QA Tracker CSVs ────────────────────────
base_dir = "/Volumes/a1000781_p02_musea2_dbx_main/tka1000922/tka1000922_volume/Payroll"

# ── Find latest file based on timestamp in filename ───────────────────────
all_files = [f for f in os.listdir(base_dir) if f.startswith("Global QA Tracker_") and f.endswith(".csv")]

if not all_files:
    raise FileNotFoundError(f"No matching CSV files found in {base_dir}")

def extract_timestamp(filename):
    match = re.search(r"Global QA Tracker_(\d{14})\.csv", filename)
    return match.group(1) if match else None

latest_file = sorted([f for f in all_files if extract_timestamp(f)],
                     key=lambda x: extract_timestamp(x),
                     reverse=True)[0]

latest_path = os.path.join(base_dir, latest_file)
print(f"📂 Using latest file: {latest_path}")

# ── Read latest CSV into DataFrame ─────────────────────────────────────────
df_src = (spark.read.option("header", True)
                   .option("inferSchema", True)
                   .csv(latest_path))
print(f"Source rows read: {df_src.count()}")

# ── Target table ─────────────────────────────────────────────────────────
target_table = "payroll_services_prod.silver_payroll_services_gbl.global_qa_tracker"

# ── Normalize Created (STRING) tolerant of 12h/24h/date-only ─────────────
df_src = df_src.withColumn(
    "Created",
    F.coalesce(
        F.date_format(F.expr("try_to_timestamp(Created, 'M/d/yyyy h:mm a')"), "M/d/yyyy h:mm a"),
        F.date_format(F.expr("try_to_timestamp(Created, 'M/d/yyyy H:mm')"), "M/d/yyyy h:mm a"),
        F.date_format(F.expr("try_to_timestamp(Created, 'M/d/yyyy')"), "M/d/yyyy h:mm a"),
        F.col("Created").cast("string")
    )
)

# ── Normalize Vendor_Name from Defect_Source ──────────────────────────────
df_src = df_src.withColumn(
    "Vendor Name",
    F.when(
        F.col("Defect Source").rlike(r"(?i)^\s*(vendor|user\s*error)\s*[-:]"),
        F.trim(F.regexp_replace(F.col("Defect Source"), r"(?i)^\s*(vendor|user\s*error)\s*[-:]\s*", ""))
    ).otherwise(F.col("Vendor Name"))
)

# ── Target schema is the source of truth ──────────────────────────────────
tgt_df = spark.table(target_table)
tgt_schema = tgt_df.schema
tgt_types = {f.name: f.dataType for f in tgt_schema}
tgt_cols = [f.name for f in tgt_schema]

# ── Full mapping (target_col -> source_col) based on your schema ─────────
manual_overrides = {
    "Country": "Country",
    "Audit_Owner": "Audit Owner",
    "Pay_Group": "Pay Group",
    "Year": "Year",
    "Month": "Month",
    "Pay_Period": "Pay Period",
    "How_Discovered": "How did we discover this Defect",
    "Error_Issue": "Error/Issue",
    "Defect_Source": "Defect Source",
    "Details": "Details",
    "Defects_Prevented": "Number of Defects prevented",
    "Defects_Not_Prevented_Ops": "Defects Not Prevented Payroll Ops",
    "Defects_Not_Prevented": "Defects Not Prevented Inputs to Payroll",
    "Created": "Created",
    "Created_By": "Created By",
    "Modified_By": "Modified By",
    "Tags": "Tags",
    "Interface_ID": "Interface ID",
    "Vendor_Name": "Vendor Name",
    "Load_Date": "Load Date",
}

# ── Tolerant numeric casters ──────────────────────────────────────────────
def try_bigint_sql(colname: str) -> F.Column:
    return F.expr(f"cast(try_cast(regexp_replace(`{colname}`,'[^0-9\\-\\.]','') as double) as bigint)")

def try_double_sql(colname: str) -> F.Column:
    return F.expr(f"try_cast(regexp_replace(`{colname}`,'[^0-9\\-\\.]','') as double)")

# ── Build staging aligned to target (names + types) ───────────────────────
select_exprs, mapped, unmapped = [], [], []
for tgt_name, tgt_type in tgt_types.items():
    src_name = manual_overrides.get(tgt_name) or tgt_name
    if src_name in df_src.columns:
        # Keep Created_By and Modified_By as STRING to avoid errors
        if tgt_name in ["Created", "Created_By", "Modified_By"]:
            c = F.col(src_name).cast("string")
        else:
            if isinstance(tgt_type, T.StringType):
                c = F.col(src_name).cast("string")
            elif isinstance(tgt_type, (T.IntegerType, T.LongType)):
                c = try_bigint_sql(src_name)
            elif isinstance(tgt_type, T.DoubleType):
                c = try_double_sql(src_name)
            elif isinstance(tgt_type, T.BooleanType):
                c = F.col(src_name).cast("boolean")
            elif isinstance(tgt_type, T.DateType):
                c = F.coalesce(F.try_to_date(F.col(src_name)), F.try_to_date(F.col(src_name), "M/d/yyyy"))
            elif isinstance(tgt_type, T.TimestampType):
                c = F.coalesce(
                    F.expr(f"try_to_timestamp(`{src_name}`)"),
                    F.expr(f"try_to_timestamp(`{src_name}`, 'yyyy-MM-dd HH:mm:ss')"),
                    F.expr(f"try_to_timestamp(`{src_name}`, 'M/d/yyyy h:mm a')"),
                    F.expr(f"try_to_timestamp(`{src_name}`, 'M/d/yyyy H:mm')"),
                    F.expr(f"try_to_timestamp(`{src_name}`, 'M/d/yyyy')")
                )
            else:
                c = F.col(src_name).cast(tgt_type)
        select_exprs.append(c.alias(tgt_name))
        mapped.append((tgt_name, src_name))
    else:
        select_exprs.append(F.lit(None).cast(tgt_type).alias(tgt_name))
        unmapped.append(tgt_name)

stg = df_src.select(*select_exprs)
print(f"Columns mapped: {len(mapped)}  |  Unmapped (kept NULL): {unmapped}")

# ── Append staging to target ──────────────────────────────────────────────
before_cnt = spark.table(target_table).count()
stg.write.mode("append").saveAsTable(target_table)
after_append_cnt = spark.table(target_table).count()
print(f"Appended rows: {after_append_cnt - before_cnt}")

# ── Dedup SQL: keep ONE row per (Created, Interface_ID, Pay_Group, Country) ─
tgt_cols_now = spark.table(target_table).columns
select_list = ", ".join([f"`{c}`" for c in tgt_cols_now])

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW __dedup_src AS
SELECT *,
       ROW_NUMBER() OVER (
         PARTITION BY Created, Interface_ID, Pay_Group, Country
         ORDER BY
           coalesce(try_to_date(Load_Date, 'M/d/yyyy'), try_to_date(Load_Date)) DESC,
           coalesce(
              try_to_timestamp(Created, 'M/d/yyyy h:mm a'),
              try_to_timestamp(Created, 'M/d/yyyy H:mm'),
              try_to_timestamp(Created, 'M/d/yyyy'),
              try_to_timestamp(Created)
           ) DESC
       ) AS __rn
FROM {target_table}
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {target_table} AS
SELECT {select_list}
FROM __dedup_src
WHERE __rn = 1
""")

spark.sql("DROP VIEW IF EXISTS __dedup_src")

final_cnt = spark.table(target_table).count()
print(f"✅ Dedup complete. Final row count: {final_cnt}")
