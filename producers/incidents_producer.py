import json
import time
import random
from datetime import datetime, timezone

from kafka import KafkaProducer

from config.config import KAFKA_BOOTSTRAP_SERVERS, TOPICS


# Producer Kafka pour incidents routiers (JSON -> bytes).
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# Types d'incidents simulés (catégories simples pour les agrégations).
TYPES = ["ACCIDENT", "ROAD_CLOSED", "CONGESTION"]
counter = 1


def generate_event():
    """Génère un incident avec identifiant incrémental.

    `severity` (1..5) permet d'analyser rapidement la gravité maximale
    observée sur une fenêtre de temps.
    """
    global counter
    event = {
        "incident_id": f"INC_{counter}",
        "city": "Marrakech",
        "type": random.choice(TYPES),
        "severity": random.randint(1, 5),
        "ts": datetime.now(timezone.utc).isoformat(),
    }
    counter += 1
    return event


def main():
    """Boucle infinie: publie un incident toutes les 5 secondes."""
    while True:
        event = generate_event()
        producer.send(TOPICS["incidents"], event)
        print(f"[INCIDENT] {event}")
        time.sleep(5)


if __name__ == "__main__":
    main()
