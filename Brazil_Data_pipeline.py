# Databricks notebook source
import logging
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# COMMAND ----------

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s", force=True)
log = logging.getLogger("pipelines")

# COMMAND ----------

CATALOG    = "brazil"
SRC_SCHEMA = "brazil_src_schema"
SRC_VOLUME = "brazil_src"
TGT_SCHEMA = "brazil_tgt_schema"     

BASE = f"/Volumes/{CATALOG}/{SRC_SCHEMA}/{SRC_VOLUME}"
TGT = f"{CATALOG}.{TGT_SCHEMA}"
RUN_LOG_TABLE = f"{TGT}.pipeline_run_log"

# COMMAND ----------

TABLES = {
    "orders": {
        "key_expr": "order_id",
        "cols": [("order_id", "STRING"), ("customer_id", "STRING"), ("order_status", "STRING"),
                 ("order_purchase_timestamp", "TIMESTAMP"), ("order_approved_at", "TIMESTAMP"),
                 ("order_delivered_carrier_date", "TIMESTAMP"),
                 ("order_delivered_customer_date", "TIMESTAMP"),
                 ("order_estimated_delivery_date", "TIMESTAMP")],
    },
    "customers": {
        "key_expr": "customer_id",
        "cols": [("customer_id", "STRING"), ("customer_unique_id", "STRING"),
                 ("customer_zip_code_prefix", "STRING"), ("customer_city", "STRING"),
                 ("customer_state", "STRING")],
        "extra_ddl": "edl_last_updated_by STRING, edl_last_updated_ts TIMESTAMP",   
    },
    "order_items": {
        "key_expr": "concat_ws('-', order_id, CAST(order_item_id AS STRING))",
        "cols": [("order_id", "STRING"), ("order_item_id", "INT"), ("product_id", "STRING"),
                 ("seller_id", "STRING"), ("shipping_limit_date", "TIMESTAMP"),
                 ("price", "DECIMAL(10,2)"), ("freight_value", "DECIMAL(10,2)")],
    },
}

# COMMAND ----------

AUDIT_DDL = ("SOURCE_SYSTEM_ID STRING, INPUT_FILE_NAME STRING, ROW_HASH STRING, "
             "CREATED_TS TIMESTAMP, LOAD_DATE DATE, CREATED_BY STRING")
print(AUDIT_DDL)


# COMMAND ----------

def ddl(cols) -> str:
    return ",".join(f"{n} {t}" for n, t in cols)

# COMMAND ----------

#testing upper function
print(ddl(TABLES["customers"]["cols"]))

# COMMAND ----------

#Testing config while making things ready for tgt table:
@dataclass
class DemoConfig:
    name:str
    target_table:str
    sql_params: Dict[str, str] = field(default_factory=dict) # default factory is a dataclass function : If the user doesn't provide sql_params, create a new empty dictionary automatically.
    created_by :str = "databricks_job" 

c = DemoConfig(name= "orders", target_table='brazil.brazil_tgt_schema.orders')
print(c)
print(c.created_by)
c.sql_params["x"] = "1"
print(DemoConfig("a","b").sql_params)    # {} -> not shared between instances

# COMMAND ----------

#Creating target tables
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {TGT}")
for tbl,t in TABLES.items():
    extra = f", {t['extra_ddl']}" if 'extra_ddl' in t else ""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TGT}.{tbl} ({ddl(t['cols'])}, {AUDIT_DDL}{extra})")
     
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {RUN_LOG_TABLE} (
        INPUT_FILE_NAME STRING, insert_count BIGINT, update_count INT,
        source_system STRING, table_name STRING, created_ts TIMESTAMP, created_by STRING)
""")
    

    


# COMMAND ----------

#Creating helpers row_hash computations 
def compute_row_hash(df:DataFrame,exclude:List[str],out_col:str = "ROW_HASH") -> DataFrame:
    hash_cols = []
    for name,dtype in df.dtypes: # e.g. ("order_status", "string"), ("price", "decimal(10,2)")
        if name in exclude: # skip INPUT_FILE_NAME and ROW_HASH
            continue
        c = F.col(name)
        if dtype in ("timestamp", "date"):
            expr = F.date_format(c,"yyyy-MM-dd HH:mm:ss")
        elif dtype.startswith("array"):
            expr = F.concat_ws(",",F.array_sort(c))
        else:
            expr = F.lower(F.trim(F.regexp_replace(c.cast("string"),r"\s+"," ")))
        hash_cols.append(F.coalesce(expr.cast("string"),F.lit("NULL")))
    return df.withColumn(out_col, F.md5(F.concat_ws("|",*hash_cols)))

    

# COMMAND ----------

#Testing function compute_row_hash 
#We can test by changing a row value and can see if the row_hash value is changing or not.
test = spark.createDataFrame(
    [("A1", "Hello   World ", None),
    ("A1", "hello world", None),
    ("A2", "x", "z")],
    "id STRING, txt STRING, other STRING")
compute_row_hash(test, exclude=[]).show(truncate=False)

# COMMAND ----------

#source view registration
def regester_source_view(table:str) -> str:
    #Read every CSV in the table's Volume folder and expose it as a temp view with input_file_name. 
    view = f"src_{table}" 
    (spark.read.option("header",True).schema(ddl(TABLES[table]["cols"]).csv(f"{BASE}{table}/").select("*",F.col("_metadata.file_path").alias("input_file_name")).createOrReplaceTempView(view)))
    return view 
    

# COMMAND ----------

#Config + pipeline kind 1 (Incremental Load)
@dataclass
class IncrementalLoadConfig:
    name: str
    # "orders" | "customers" | "order_items" (one config per key in TABLES)

    source_system: str
    # "OLIST" for all three tables (a label written to pipeline_run_log.source_system)

    target_table: str
    # "brazil.brazil_tgt_schema.orders" | "...customers" | "...order_items"

    sql_query: str
    # The INCREMENTAL_SQL template from Cell above, same text for all three tables:
    #   SELECT {columns}, {key_expr} AS SOURCE_SYSTEM_ID, input_file_name AS INPUT_FILE_NAME
    #   FROM {src_view}
    #   WHERE input_file_name NOT IN (SELECT DISTINCT INPUT_FILE_NAME FROM {target_table})
    # The {placeholders} are filled from sql_params at run time

    sql_params: Dict[str, str] = field(default_factory=dict)
    # For orders:
    # {"columns": "order_id, customer_id, order_status, order_purchase_timestamp, ...",
    #  "key_expr": "order_id",
    #  "src_view": "src_orders",
    #  "target_table": "brazil.brazil_tgt_schema.orders"}
    # For order_items, key_expr is "concat_ws('-', order_id, CAST(order_item_id AS STRING))"

    merge_key: str = "SOURCE_SYSTEM_ID"
    # Default kept: "SOURCE_SYSTEM_ID" (the column built from key_expr)

    file_col: str = "INPUT_FILE_NAME"
    # Default kept: "INPUT_FILE_NAME" (used for the per-file counts)

    landing_columns: Optional[List[str]] = None
    # None, so the INSERT uses every DataFrame column:
    # business columns + SOURCE_SYSTEM_ID, INPUT_FILE_NAME, ROW_HASH,
    # CREATED_TS, LOAD_DATE, CREATED_BY (orders = 8 + 6 = 14 columns)
    # customers' edl_last_updated_* columns are not inserted, so they stay NULL

    hash_exclude: List[str] = field(default_factory=lambda: ["INPUT_FILE_NAME", "ROW_HASH"])
    # Default kept: ["INPUT_FILE_NAME", "ROW_HASH"]

    row_filter: Optional[Callable[[DataFrame], DataFrame]] = None
    # None: no extra filtering after extract 

    prepare: Optional[Callable[[], object]] = None # e.g. register the source view first
    # lambda tbl=table: register_source_view(tbl)
    # For orders this runs register_source_view("orders"), creating temp view src_orders
    # from /Volumes/brazil/brazil_src_schema/brazil_src/orders/

    log_table: str = RUN_LOG_TABLE
    # "brazil.brazil_tgt_schema.pipeline_run_log" (captured from Cell 1)

    created_by: str = "databricks_job"
    # "databricks_job" (default kept; Cell above doesn't override it)

# COMMAND ----------

#Testing incremental load config 
cfg = IncrementalLoadConfig(
    name="tanish",
    source_system="OLIST",
    target_table=f"{TGT}.orders",
    sql_query="select 1",
)
print(cfg)                 # auto-generated repr showing all 13 fields
print(cfg.log_table)       # brazil.brazil_tgt_schema.pipeline_run_log
print(cfg.prepare)         # None
print(cfg.hash_exclude)    # ['INPUT_FILE_NAME', 'ROW_HASH']


# COMMAND ----------

#pipeline kind 1 (Incremental Load) 
class IncrementalLoadPipeline:
    def __init__(self,cfg:IncrementalLoadConfig):
        self.cfg = cfg
    
#Testing with the above cell example.
#p = IncrementalLoadPipeline(cfg)
#print(type(p.cfg))          # <class '__main__.IncrementalLoadConfig'>
#print(p.cfg.name)           # demo
#print(IncrementalLoadPipeline.__init__.__annotations__)   # shows the hint is just #metadata 

    def run(self) -> dict:
        #c will be having whole configuration elements now
        c = self.cfg

        if c.prepare:
            c.prepare()
        log.info("[%s] extract", c.name)
        source_df = spark.sql(c.sql_query.format(**c.sql_params))
        if c.row_filter:
            source_df = c.row_filter(source_df)
        file_counts = source_df.groupBy(c.file_col).count().collect() 
        # This is the first real Spark job. It groups by INPUT_FILE_NAME, counts rows per file, and .collect() brings the result to the driver as a Python list of Row objects, like [Row(INPUT_FILE_NAME='orders_day1.csv', count=99441)]. It must run before the merge because the extract filter depends on the target’s contents.
        total = sum(r["count"] for r in file_counts) 
        log.info("[%s] rows to load: %s",c.name , total)

        if total == 0:
            log.info("[%s] nothing new , skipping merge",c.name)
            return {"pipeline":c.name,"rows":0} 
        
        df = compute_row_hash(source_df, exclude=c.hash_exclude)
        #Adds ROW_HASH, skipping INPUT_FILE_NAME and ROW_HASH. 

        df = (df.withColumn("CREATED_TS", F.current_timestamp())
            .withColumn("LOAD_DATE", F.current_date())
            .withColumn("CREATED_BY", F.lit(c.created_by))) 
        
        view = f"insert_data_{c.name}"
        df.createOrReplaceTempView(view) 

        cols = c.landing_columns or df.columns

        spark.sql(f"""
                  MERGE INTO {c.target_table} AS target
                  USING (SELECT * FROM {view}) AS source 
                  ON target.{c.merge_key} = source.{c.merge_key}
                  WHEN NOT MATCHED THEN INSERT ({','.join(cols)}) VALUES ({','.join(f"source.{x}" for x in cols)})
                  """)
        #This is the main step. The ON clause matches on SOURCE_SYSTEM_ID. Rows with no match are inserted. There’s no WHEN MATCHED clause, so existing rows are left untouched, which makes this insert-only. The INSERT (...) line is the plain column list, and the VALUES (...) line prefixes each with source.. The MERGE runs the lazy df again, and at this point the target is still unchanged, so it sees the same rows as the collect().

        files_log = (spark.createDataFrame(
                         [(r[c.file_col], r["count"]) for r in file_counts],
                         "INPUT_FILE_NAME STRING, insert_count BIGINT")
                     .withColumn("update_count", F.lit(0))
                     .withColumn("source_system", F.lit(c.source_system))
                     .withColumn("table_name", F.lit(c.target_table.split(".")[-1]))
                     .withColumn("created_ts", F.current_timestamp())
                     .withColumn("created_by", F.lit(c.created_by))
                     .select("INPUT_FILE_NAME", "insert_count", "update_count", "source_system",
                             "table_name", "created_ts", "created_by"))
        files_log.write.mode("append").saveAsTable(c.log_table)

        log.info("[%s] merge complete", c.name)
        return {"pipeline": c.name, "rows": total, "files_log": files_log}

 
                                    
    

# COMMAND ----------

KIND = {IncrementalLoadConfig:IncrementalLoadPipeline}
# KIND is a dictionary that maps a config class to the pipeline class
# Testing of kind
# cfg = IncrementalLoadConfig(name="demo", source_system="OLIST",
#                                target_table=f"{TGT}.orders", sql_query="SELECT 1")
# pipeline = KIND[type(cfg)](cfg)
# print(type(pipeline), pipeline.cfg.name) 

def run_all(configs:list, stop_on_error:bool = False) -> list[Dict]:
    results = []
    for cfg in configs:
        try:
            resuults.append(KIND[type(cfg)](cfg).run())
        except Exception as exc:
            log.exception("[%s] FAILED: %s", cfg.name, exc)
            results.append({"pipeline": cfg.name, "error": str(exc)})
            if stop_on_error:
                raise
    return results


# COMMAND ----------

#A plain triple-quoted string, not an f-string. The {...} placeholders are filled later by .format(**sql_params) inside run().
INCREMENTAL_SQL = """
SELECT {columns},
       {key_expr} AS SOURCE_SYSTEM_ID,
       input_file_name AS INPUT_FILE_NAME
FROM {src_view}
WHERE input_file_name NOT IN (SELECT DISTINCT INPUT_FILE_NAME FROM {target_table})
"""

# COMMAND ----------

def make_config(table:str) -> IncrementalLoadConfig:
    t =  TABLES[table]
    target = f"{TGT}.{table}"

    return IncrementalLoadConfig(
        name = table,
        source_system = "OLIST",
        target_table = target,
        sql_query = INCREMENTAL_SQL,
        sql_params={
            "columns": ", ".join(n for n, _ in t["cols"]),
            "key_expr": t["key_expr"],
            "src_view": f"src_{table}",
            "target_table": target,
        },
        prepare=lambda tbl=table: register_source_view(tbl),
    )
    PIPELINES = [make_config(t) for t in TABLES]

# COMMAND ----------

