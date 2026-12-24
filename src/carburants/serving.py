"""Couche de service : chargement de MongoDB et invalidation du cache Redis."""
import io
import json
import math

import pyarrow.parquet as pq
import redis
from pymongo import ASCENDING, GEOSPHERE, MongoClient, UpdateOne

from . import config, storage


def get_collection():
    return MongoClient(config.mongo_uri())[config.MONGO_DB][config.MONGO_COLLECTION]


def get_redis() -> redis.Redis:
    return redis.Redis(host=config.REDIS_HOST, port=config.REDIS_PORT, decode_responses=True)


def invalidate_cache(client: redis.Redis, dept: str = "*") -> int:
    """Supprimer les réponses en cache d'un département (ou de tous)."""
    keys = list(client.scan_iter(f"cheapest:{dept}:*"))
    return client.delete(*keys) if keys else 0


def clean(value):
    return None if isinstance(value, float) and math.isnan(value) else value


def clean_list(value) -> list:
    """Accepter une liste, un tableau JSON ou un texte séparé par des virgules."""
    value = clean(value)
    if value is None:
        return []
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("["):
            try:
                value = json.loads(text)
            except json.JSONDecodeError:
                value = text.split(",")
        else:
            value = text.split(",")
    return [v.strip() if isinstance(v, str) else v for v in value if v not in (None, "")]


def to_document(row: dict) -> dict | None:
    """Construire le document dénormalisé d'une station (None sans coordonnées)."""
    lat, lon = clean(row["lat"]), clean(row["lon"])
    if lat is None or lon is None:
        return None
    simple = (
        "address", "postal_code", "city", "road_type",
        "dept_code", "dept_name", "region_name", "is_24_24",
    )
    return {
        "station_id": int(row["station_id"]),
        **{name: clean(row[name]) for name in simple},
        "location": {"type": "Point", "coordinates": [float(lon), float(lat)]},
        "prices": {f: clean(row[f"{f}_prix_clean"]) for f in config.FUELS},
        "stale": {f: bool(row[f"{f}_is_stale"]) for f in config.FUELS},
        "ruptures_temp": clean_list(row["carburants_rupture_temporaire"]),
        "services": clean_list(row["services_service"]),
    }


def load_silver(silver_key: str) -> int:
    """Charger Silver dans MongoDB (upsert), créer les index, vider le cache."""
    body = storage.client().get_object(Bucket=config.s3_bucket(), Key=silver_key)["Body"].read()
    docs = [d for d in map(to_document, pq.read_table(io.BytesIO(body)).to_pylist()) if d]

    col = get_collection()
    col.create_index([("station_id", ASCENDING)], unique=True)
    col.create_index([("dept_code", ASCENDING)])
    col.create_index([("location", GEOSPHERE)])
    if docs:
        res = col.bulk_write(
            [UpdateOne({"station_id": d["station_id"]}, {"$set": d}, upsert=True) for d in docs],
            ordered=False,
        )
        print(f"[mongodb] {res.matched_count} mises à jour, {res.upserted_count} insertions")
    print(f"[redis] {invalidate_cache(get_redis())} clés invalidées")
    return len(docs)
