"""API REST : uvicorn carburants.api:app --port 8000"""
import json
import time
from typing import Literal

from fastapi import FastAPI, Query

from . import config
from .serving import get_collection, get_redis

Fuel = Literal["gazole", "e10", "sp95", "sp98", "e85", "gplc"]

col = get_collection()
cache = get_redis()
app = FastAPI(
    title="Prix des carburants en France",
    description="Stations les moins chères et stations à proximité, à partir de l'open data officiel.",
    version="1.0.0",
)


def _elapsed_ms(start: float) -> float:
    return round((time.perf_counter() - start) * 1000, 2)


@app.get("/health", summary="État de l'API, de MongoDB et de Redis")
def health():
    col.database.command("ping")
    return {"status": "ok", "redis_ping": cache.ping(), "stations": col.estimated_document_count()}


@app.get("/stations/cheapest", summary="Stations les moins chères d'un département")
def cheapest(
    dept: str = Query("75", pattern=r"^(\d{2,3}|2[AB])$", description="Code département"),
    fuel: Fuel = "gazole",
    limit: int = Query(5, ge=1, le=20),
):
    start = time.perf_counter()
    cache_key = f"cheapest:{dept}:{fuel}:{limit}"
    if cached := cache.get(cache_key):
        return {"source": "redis (HIT)", "elapsed_ms": _elapsed_ms(start), "data": json.loads(cached)}

    price = f"prices.{fuel}"
    fields = ("station_id", "address", "postal_code", "city", "road_type", price)
    data = list(
        col.find(
            {"dept_code": dept, price: {"$ne": None}, f"stale.{fuel}": False},
            {"_id": 0, **{f: 1 for f in fields}},
        )
        .sort(price, 1)
        .limit(limit)
    )
    cache.setex(cache_key, config.CACHE_TTL_SECONDS, json.dumps(data, ensure_ascii=False))
    return {"source": "mongodb (MISS)", "elapsed_ms": _elapsed_ms(start), "data": data}


@app.get("/stations/nearby", summary="Stations les plus proches d'un point GPS")
def nearby(
    lat: float = Query(48.8566, ge=-90, le=90),
    lon: float = Query(2.3522, ge=-180, le=180),
    radius_km: float = Query(5.0, gt=0, le=100),
    fuel: Fuel = "gazole",
):
    start = time.perf_counter()
    price = f"prices.{fuel}"
    data = list(
        col.find(
            {
                "location": {
                    "$near": {
                        "$geometry": {"type": "Point", "coordinates": [lon, lat]},
                        "$maxDistance": int(radius_km * 1000),
                    }
                },
                price: {"$ne": None},
            },
            {"_id": 0, "station_id": 1, "address": 1, "city": 1, price: 1},
        ).limit(10)
    )
    return {"elapsed_ms": _elapsed_ms(start), "data": data}
