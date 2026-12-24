"""Configuration lue exclusivement depuis les variables d'environnement."""
import os

DATASET_URL = (
    "https://data.economie.gouv.fr/api/explore/v2.1/catalog/datasets/"
    "prix-des-carburants-en-france-flux-instantane-v2/exports/parquet"
)
XML_URL = "https://donnees.roulez-eco.fr/opendata/instantane_ruptures"

SOURCE_PARQUET_URL = os.getenv("SOURCE_PARQUET_URL", DATASET_URL)
SOURCE_XML_URL = os.getenv("SOURCE_XML_URL", XML_URL)

S3_PREFIX = os.getenv("S3_PREFIX", "projet-carburants")

MONGO_DB = os.getenv("MONGO_DB", "defaultdb")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "stations")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "60"))

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "fuel-prices-events")

FUELS = ("gazole", "e10", "sp95", "sp98", "e85", "gplc")


def require(name: str) -> str:
    """Renvoyer une variable obligatoire ou échouer avec un message clair."""
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Variable d'environnement manquante : {name} (voir .env.example)")
    return value


def mongo_uri() -> str:
    return require("MONGO_URI")


def s3_bucket() -> str:
    return require("S3_BUCKET")


def s3_endpoint() -> str:
    """Accepter AWS_ENDPOINT_URL ou AWS_S3_ENDPOINT, le nom fourni par Onyxia."""
    if os.getenv("AWS_ENDPOINT_URL"):
        return os.environ["AWS_ENDPOINT_URL"]
    return "https://" + require("AWS_S3_ENDPOINT")
