"""Publier le flux XML officiel dans Kafka : python -m carburants.producer"""
import io
import json
import os
import socket
import xml.etree.ElementTree as ET
import zipfile

import requests
from confluent_kafka import Producer

from . import config


def parse_station(pdv: ET.Element) -> dict:
    """Extraire l'identifiant, les prix et les ruptures d'un point de vente."""
    return {
        "station_id": int(pdv.attrib["id"]),
        "cp": pdv.attrib.get("cp", ""),
        "prices": {
            p.attrib["nom"].lower(): float(p.attrib["valeur"])
            for p in pdv.findall("prix")
            if p.attrib.get("nom") and p.attrib.get("valeur")
        },
        "ruptures": [r.attrib["nom"] for r in pdv.findall("rupture") if r.attrib.get("nom")],
    }


def fetch_stations() -> list[ET.Element]:
    resp = requests.get(config.SOURCE_XML_URL, timeout=(10, 120))
    resp.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        return ET.fromstring(zf.read(zf.namelist()[0])).findall("pdv")


def on_delivery(err, _msg) -> None:
    if err is not None:
        print(f"Échec de l'envoi : {err}")


def main() -> None:
    limit = int(os.getenv("MAX_EVENTS", "200"))
    producer = Producer(
        {"bootstrap.servers": config.KAFKA_BOOTSTRAP, "client.id": socket.gethostname()}
    )
    stations = fetch_stations()[:limit]
    for pdv in stations:
        event = parse_station(pdv)
        producer.produce(
            config.KAFKA_TOPIC,
            key=event["cp"].encode(),
            value=json.dumps(event).encode(),
            callback=on_delivery,
        )
        producer.poll(0)
    remaining = producer.flush(30)
    if remaining:
        raise SystemExit(f"{remaining} événements non remis à Kafka")
    print(f"{len(stations)} événements envoyés vers le topic '{config.KAFKA_TOPIC}'")


if __name__ == "__main__":
    main()
