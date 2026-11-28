"""
Environment abstraction so the SAME notebook code runs:
  - on Databricks (Free Edition or Azure Databricks): Unity Catalog managed Delta tables  <catalog>.<layer>.<table>
      * Free Edition default catalog = "workspace"; landing files live in a UC Volume
      * Azure Databricks prod: set HS_CATALOG=healthstream (catalog managed storage on ADLS Gen2)
  - locally: PySpark + parquet under ./lakehouse (demos, interviews, CI)
"""
import os
import warnings
from pathlib import Path

warnings.filterwarnings("ignore", category=FutureWarning)
IS_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
PROJECT_ROOT = Path(__file__).resolve().parents[1]
CATALOG = os.environ.get("HS_CATALOG", "workspace")

if IS_DATABRICKS:
    # Volume created by databricks/notebooks/00_setup_free_edition.py
    VOLUME_ROOT = os.environ.get("HS_VOLUME_ROOT", f"/Volumes/{CATALOG}/landing/files")
    LANDING = VOLUME_ROOT
    LAKE = None
    FMT = "delta"
else:
    VOLUME_ROOT = str(PROJECT_ROOT / "lakehouse" / "_volume")
    LAKE = str(PROJECT_ROOT / "lakehouse" / "{layer}")
    LANDING = str(PROJECT_ROOT / "landing")
    FMT = "parquet"

_spark = None


def get_spark():
    global _spark
    if _spark is not None:
        return _spark
    from pyspark.sql import SparkSession
    if IS_DATABRICKS:
        _spark = SparkSession.builder.getOrCreate()
    else:
        _spark = (SparkSession.builder.master("local[*]").appName("healthstream-local")
                  .config("spark.sql.shuffle.partitions", "8")
                  .config("spark.sql.session.timeZone", "UTC")
                  .config("spark.ui.enabled", "false")
                  .getOrCreate())
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark


def table_name(layer: str, table: str) -> str:
    return f"{CATALOG}.{layer}.{table}"


def path(layer: str, table: str) -> str:
    """Local parquet path, or a Volume path on Databricks (used for Auto Loader checkpoints/schemas)."""
    if IS_DATABRICKS:
        return f"{VOLUME_ROOT}/_system/{layer}/{table}"
    return f"{LAKE.format(layer=layer)}/{table}"


def write_table(df, layer: str, table: str, mode: str = "overwrite", merge_schema: bool = False):
    """UC managed Delta table on Databricks (schema evolution optional), parquet locally."""
    w = df.write.format(FMT).mode(mode)
    if merge_schema:
        w = w.option("mergeSchema", "true")
    elif mode == "overwrite" and IS_DATABRICKS:
        w = w.option("overwriteSchema", "true")
    if IS_DATABRICKS:
        w.saveAsTable(table_name(layer, table))
    else:
        w.save(path(layer, table))


def read_table(layer: str, table: str):
    spark = get_spark()
    if IS_DATABRICKS:
        return spark.table(table_name(layer, table))
    return spark.read.format(FMT).option("mergeSchema", "true").load(path(layer, table))


def table_exists(layer: str, table: str) -> bool:
    if IS_DATABRICKS:
        return get_spark().catalog.tableExists(table_name(layer, table))
    return os.path.isdir(path(layer, table))


def _dbutils():
    try:
        from IPython import get_ipython  # notebooks expose dbutils in the user namespace (works on serverless)
        return get_ipython().user_ns["dbutils"]
    except Exception:
        return None


def get_param(name: str, default: str = "") -> str:
    """Notebook widget on Databricks (ADF baseParameters / Job parameters), env var locally."""
    if IS_DATABRICKS and _dbutils():
        try:
            _dbutils().widgets.text(name, default)
            return _dbutils().widgets.get(name)
        except Exception:
            pass
    return os.environ.get(name.upper(), default)


def get_secret(key: str, default: str = "") -> str:
    """Secret scope 'kv-healthstream' on Databricks (Key Vault-backed on Azure), env var locally."""
    if IS_DATABRICKS and _dbutils():
        try:
            return _dbutils().secrets.get(scope="kv-healthstream", key=key)
        except Exception:
            pass
    return os.environ.get(key.upper().replace("-", "_"), default)
