"""Appliquer les événements Kafka à MongoDB : python -m carburants.consumer"""
import json
import socket

from confluent_kafka import Consumer, KafkaError, KafkaException

from . import config
from .serving import get_collection, get_redis, invalidate_cache


def apply_event(event: dict, col, cache) -> bool:
    """Mettre à jour une station, puis invalider le cache de son département."""
    update = {f"prices.{fuel}": price for fuel, price in event.get("prices", {}).items()}
    update["ruptures_live"] = event.get("ruptures", [])
    # Le département vient de MongoDB : le code postal ne suffit pas (Corse, outre-mer)
    station = col.find_one_and_update(
        {"station_id": event["station_id"]}, {"$set": update}, projection={"dept_code": 1}
    )
    if station is None:
        return False
    if station.get("dept_code"):
        invalidate_cache(cache, station["dept_code"])
    return True


def main() -> None:
    col, cache = get_collection(), get_redis()
    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "group.id": "fuel-poc-consumer",
            "client.id": socket.gethostname(),
            "auto.offset.reset": "earliest",
            "allow.auto.create.topics": True,
        }
    )
    consumer.subscribe([config.KAFKA_TOPIC])
    print(f"Écoute de '{config.KAFKA_TOPIC}' ({config.KAFKA_BOOTSTRAP})...", flush=True)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                # Le topic peut ne pas encore exister au premier démarrage
                if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    continue
                raise KafkaException(msg.error())
            event = json.loads(msg.value())
            status = "mise à jour" if apply_event(event, col, cache) else "inconnue, ignorée"
            print(f"Station {event['station_id']} {status} ({event.get('cp')})", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
