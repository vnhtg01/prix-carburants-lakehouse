"""Couches Silver (nettoyage) et Gold (agrégations OLAP) avec PySpark."""
import tempfile
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import config, storage

PRICE_MIN, PRICE_MAX = 0.3, 5.0
STALE_AFTER_DAYS = 14


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("FuelPricesFrance_OLAP")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def to_silver(df_raw: DataFrame) -> DataFrame:
    """Typer, convertir les coordonnées et contrôler la qualité de chaque prix."""
    df = df_raw.select(
        F.col("id").cast("long").alias("station_id"),
        F.col("adresse").alias("address"),
        F.col("cp").alias("postal_code"),
        F.col("ville").alias("city"),
        F.col("pop").alias("road_type"),
        F.col("code_departement").alias("dept_code"),
        F.col("departement").alias("dept_name"),
        F.col("code_region").alias("region_code"),
        F.col("region").alias("region_name"),
        F.col("horaires_automate_24_24").alias("is_24_24"),
        (F.col("latitude").try_cast("double") / 100000.0).alias("lat"),
        (F.col("longitude").try_cast("double") / 100000.0).alias("lon"),
        *[F.col(f"{f}_prix").cast("double").alias(f"{f}_prix") for f in config.FUELS],
        *[F.to_timestamp(f"{f}_maj").alias(f"{f}_maj") for f in config.FUELS],
        F.col("carburants_disponibles"),
        F.col("carburants_rupture_temporaire"),
        F.col("services_service"),
    )
    for fuel in config.FUELS:
        price = F.col(f"{fuel}_prix")
        age = F.datediff(F.current_timestamp(), F.col(f"{fuel}_maj"))
        df = df.withColumn(
            f"{fuel}_prix_clean", F.when((price > PRICE_MIN) & (price < PRICE_MAX), price)
        ).withColumn(f"{fuel}_is_stale", F.coalesce(age > STALE_AFTER_DAYS, F.lit(False)))
    return df


def _fresh_gazole(df_silver: DataFrame) -> DataFrame:
    return df_silver.filter(F.col("gazole_prix_clean").isNotNull() & ~F.col("gazole_is_stale"))


def _avg(fuel: str):
    return F.round(F.avg(f"{fuel}_prix_clean"), 3).alias(f"avg_{fuel}")


def gold_by_department(df_silver: DataFrame) -> DataFrame:
    """Prix par région, département et type de route."""
    return (
        _fresh_gazole(df_silver)
        .groupBy("region_name", "dept_code", "dept_name", "road_type")
        .agg(
            F.count("station_id").alias("station_count"),
            _avg("gazole"),
            F.round(F.min("gazole_prix_clean"), 3).alias("min_gazole"),
            F.round(F.max("gazole_prix_clean"), 3).alias("max_gazole"),
            _avg("e10"),
            _avg("e85"),
        )
        .orderBy(F.col("avg_gazole").desc())
    )


def gold_by_road_type(df_silver: DataFrame) -> DataFrame:
    """Comparaison nationale : autoroute (A) contre route ordinaire (R)."""
    return (
        _fresh_gazole(df_silver)
        .groupBy("road_type")
        .agg(F.count("station_id").alias("stations"), _avg("gazole"), _avg("e10"), _avg("e85"))
        .orderBy("road_type")
    )


def bronze_to_gold(bronze_key: str) -> str:
    """Exécuter Bronze -> Silver -> Gold et renvoyer la clé Silver."""
    ts = Path(bronze_key).stem.removeprefix("flux_instantane_")
    prefix = config.S3_PREFIX
    spark = get_spark()
    try:
        with tempfile.TemporaryDirectory() as tmp:
            local_bronze = f"{tmp}/bronze.parquet"
            storage.client().download_file(config.s3_bucket(), bronze_key, local_bronze)
            raw = spark.read.parquet(local_bronze)
            print(f"[silver] {raw.count()} stations lues")

            to_silver(raw).coalesce(1).write.parquet(f"{tmp}/silver")
            silver_key = storage.upload_spark_output(
                f"{tmp}/silver", f"{prefix}/silver/stations_{ts}.parquet"
            )
            silver = spark.read.parquet(f"{tmp}/silver")

            for name, df in (
                ("olap_dept", gold_by_department(silver)),
                ("olap_route", gold_by_road_type(silver)),
            ):
                df.show(15, truncate=False)
                df.coalesce(1).write.parquet(f"{tmp}/{name}")
                key = storage.upload_spark_output(
                    f"{tmp}/{name}", f"{prefix}/gold/{name}_{ts}.parquet"
                )
                print(f"[gold] {key}")
    finally:
        spark.stop()
    return silver_key
