import json
import time
import random
from datetime import datetime, timezone

from kafka import KafkaProducer

from config.config import KAFKA_BOOTSTRAP_SERVERS, TOPICS


# Producer Kafka: sérialise automatiquement chaque event dict en JSON (UTF-8).
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# Petites listes "catalogue" pour générer des données plausibles.
LINES = ["L1", "L2", "L3", "L4"]
VEHICLES = [f"BUS_{i}" for i in range(1, 20)]


def generate_event():
    """Génère un événement de transport (position + état).

    Champs importants:
    - `ts`: horodatage ISO UTC (sera converti côté Spark en `event_time`)
    - `delay_min`: retard simulé (permet de calculer des KPI de ponctualité)
    """
    return {
        "vehicle_id": random.choice(VEHICLES),
        "line": random.choice(LINES),
        "city": "Marrakech",
        "lat": round(31.63 + random.uniform(-0.05, 0.05), 5),
        "lon": round(-8.00 + random.uniform(-0.05, 0.05), 5),
        "speed": round(random.uniform(0, 60), 1),
        "delay_min": random.randint(0, 15),
        "ts": datetime.now(timezone.utc).isoformat(),
    }


def main():
    """Boucle infinie: publie un événement toutes les secondes sur Kafka."""
    while True:
        event = generate_event()
        producer.send(TOPICS["transport"], event)
        print(f"[TRANSPORT] {event}")
        time.sleep(1)


if __name__ == "__main__":
    main()
