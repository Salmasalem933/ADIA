"""MoodFlix - Etudiante 2 : configuration et fonctions communes (Hudi).

Deux modes de stockage (variable STORAGE_MODE) :
  - local : les tables Hudi sont ecrites dans ./lakehouse/<zone>/<table>
  - s3    : les tables Hudi sont ecrites dans MinIO (s3a://<zone>/<table>)
Les chemins suivent le contrat d'interface du cahier des charges :
  silver/ratings, silver/movies, gold/reco_par_mood, gold/films_populaires,
  gold/stats_genres, gold/metriques_modele (gold/reco_servies : Etudiante 3).
"""
import os
import sys
import time
from pathlib import Path

# ---------------------------------------------------------------- versions
# A FIXER des la phase 1 (risque "incompatibilite Spark / Hudi / S3A").
HUDI_VERSION = "0.15.0"
HUDI_PACKAGE = f"org.apache.hudi:hudi-spark3.5-bundle_2.12:{HUDI_VERSION}"
S3_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"

# ---------------------------------------------------------------- chemins
STORAGE_MODE = os.getenv("STORAGE_MODE", "local").lower()  # local | s3
BASE_DIR = Path(__file__).resolve().parent.parent
LAKE_DIR = Path(os.getenv("LAKE_DIR", str(BASE_DIR / "lakehouse")))
DATA_DIR = Path(os.getenv("DATA_DIR", str(BASE_DIR / "data" / "ml-latest-small")))
REPORT_DIR = Path(os.getenv("REPORT_DIR", str(BASE_DIR / "reports")))

# ---------------------------------------------------------------- parametres metier
MIN_RATINGS = int(os.getenv("MIN_RATINGS", "20"))  # moyenne bayesienne

# Table de correspondance humeur -> genres (cahier des charges, section 3)
MOODS = {
    "joyeux": ["Comedy", "Animation", "Children", "Musical"],
    "detente": ["Comedy", "Romance", "Fantasy", "Family"],
    "aventure": ["Action", "Adventure", "Sci-Fi", "IMAX"],
    "emotion": ["Drama", "Romance", "War"],
    "frisson": ["Thriller", "Horror", "Crime", "Mystery"],
    "curiosite": ["Documentary", "Mystery", "Sci-Fi", "Drama"],
}

# ---------------------------------------------------------------- environnement Windows / Python
if os.name == "nt":
    _hh = os.getenv("HADOOP_HOME", r"C:\hadoop")
    os.environ["HADOOP_HOME"] = _hh
    os.environ["PATH"] = os.environ.get("PATH", "") + os.pathsep + os.path.join(_hh, "bin")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def now_epoch() -> int:
    return int(time.time())


def new_run_id() -> str:
    return time.strftime("%Y%m%d%H%M%S")


def table_path(zone: str, name: str) -> str:
    """Chemin d'une table Hudi : s3a://zone/name ou file:///.../lakehouse/zone/name."""
    if STORAGE_MODE == "s3":
        return f"s3a://{zone}/{name}"
    p = LAKE_DIR / zone / name
    p.parent.mkdir(parents=True, exist_ok=True)
    return "file:///" + p.resolve().as_posix().lstrip("/")


# ---------------------------------------------------------------- Spark
def get_spark(app_name: str):
    from pyspark.sql import SparkSession

    packages = HUDI_PACKAGE
    if STORAGE_MODE == "s3":
        packages += "," + S3_PACKAGES
    packages = os.getenv("SPARK_PACKAGES", packages)

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.jars.packages", packages)
        # --- configuration Hudi obligatoire (Spark 3.5) ---
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
    )
    if STORAGE_MODE == "s3":
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
            .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ACCESS_KEY", "minioadmin"))
            .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_SECRET_KEY", "minioadmin"))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------- lecture des sources
RENAME = {"userId": "user_id", "movieId": "movie_id"}


def normalize_columns(df):
    """MovieLens (userId, movieId) -> contrat d'interface (user_id, movie_id)."""
    for old, new in RENAME.items():
        if old in df.columns:
            df = df.withColumnRenamed(old, new)
    return df


def read_source(spark, csv_name, bronze_name, source="csv", bronze_format="parquet"):
    """Lit la source : CSV MovieLens (developpement) ou zone Bronze (MinIO)."""
    if source == "csv":
        df = spark.read.csv(str(DATA_DIR / f"{csv_name}.csv"), header=True, inferSchema=True)
    else:
        path = table_path("bronze", bronze_name)
        df = spark.read.parquet(path) if bronze_format == "parquet" else spark.read.json(path)
    return normalize_columns(df)


# ---------------------------------------------------------------- Hudi
MOR = "MERGE_ON_READ"
COW = "COPY_ON_WRITE"

# Silver ratings : la ligne au timestamp le plus grand gagne, MEME entre deux lots.
RATINGS_EXTRA = {
    "hoodie.datasource.write.payload.class": "org.apache.hudi.common.model.DefaultHoodieRecordPayload",
    "hoodie.payload.ordering.field": "timestamp",
}

def hudi_options(table_name, table_type, record_key, precombine, operation="upsert", extra=None):
    opts = {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.operation": operation,
        "hoodie.datasource.write.recordkey.field": record_key,        # cle composite : "a,b"
        "hoodie.datasource.write.precombine.field": precombine,
        "hoodie.datasource.write.partitionpath.field": "",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        "hoodie.upsert.shuffle.parallelism": "4",
        "hoodie.insert.shuffle.parallelism": "4",
        "hoodie.bulkinsert.shuffle.parallelism": "4",
        "hoodie.delete.shuffle.parallelism": "4",
        "hoodie.datasource.hive_sync.enable": "false",
        # Compaction MoR : declenchee par le DAG / 06_compaction.py (pas en ligne)
        "hoodie.compact.inline": os.getenv("HUDI_INLINE_COMPACT", "false"),
        "hoodie.compact.inline.max.delta.commits": "3",
    }
    if extra:
        opts.update(extra)
    return opts


def hudi_write(df, zone, name, table_type, record_key, precombine, operation="upsert", extra=None):
    path = table_path(zone, name)
    opts = hudi_options(name, table_type, record_key, precombine, operation, extra)
    df.write.format("hudi").options(**opts).mode("append").save(path)
    return path


def hudi_read(spark, zone, name, **options):
    return spark.read.format("hudi").options(**options).load(table_path(zone, name))


def hudi_table_exists(spark, zone, name) -> bool:
    try:
        spark.read.format("hudi").load(table_path(zone, name)).limit(1).count()
        return True
    except Exception:
        return False


def _sql_str(x) -> str:
    return "'" + str(x).replace("'", "''") + "'"


def _sql_double(v) -> str:
    v = float(v)
    return "CAST('NaN' AS DOUBLE)" if v != v else f"CAST({v!r} AS DOUBLE)"


def mood_dataframe(spark):
    """Table humeur -> genres, construite en SQL (sans worker Python : compatible Python 3.13)."""
    parts = [
        f"SELECT {_sql_str(k)} AS mood, array({', '.join(_sql_str(g) for g in v)}) AS mood_genres"
        for k, v in MOODS.items()
    ]
    return spark.sql(" UNION ALL ".join(parts))


def write_metrics(spark, run_id, rows):
    """Ecrit des metriques dans gold/metriques_modele. rows = [(model, metric, value), ...].
    Le DataFrame est construit en SQL pour ne pas dependre des workers Python."""
    ts = now_epoch()
    parts = [
        f"SELECT {_sql_str(run_id)} AS run_id, {_sql_str(m)} AS model, {_sql_str(k)} AS metric, "
        f"{_sql_double(v)} AS value, CAST({ts} AS BIGINT) AS run_ts"
        for (m, k, v) in rows
    ]
    df = spark.sql(" UNION ALL ".join(parts))
    return hudi_write(df, "gold", "metriques_modele", COW, "run_id,model,metric", "run_ts")
