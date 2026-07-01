from pyspark.sql import SparkSession

_DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
_DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"


def create_spark_session(app_name: str, master: str = "local[*]") -> SparkSession:
    """Create or reuse a SparkSession with Delta Lake support.

    On Databricks, ``getOrCreate()`` returns the pre-configured cluster session,
    ignoring the master and most config overrides — that is expected behavior.
    """
    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.extensions", _DELTA_EXTENSION)
        .config("spark.sql.catalog.spark_catalog", _DELTA_CATALOG)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
