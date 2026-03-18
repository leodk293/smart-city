import json
import time
import random
from datetime import datetime, timezone

from kafka import KafkaProducer

from config.config import KAFKA_BOOTSTRAP_SERVERS, TOPICS


# Producer Kafka pour mesures de qualité de l'air (JSON -> bytes).
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# Identifiants de capteurs simulés (ex: capteurs répartis dans une ville).
SENSORS = [f"AQ_{i}" for i in range(1, 10)]


def generate_event():
    """Génère une mesure de qualité de l'air.

    - `pm25`: particules fines (µg/m³), variable continue
    - `co2`: ppm, variable discrète
    - `ts`: horodatage ISO UTC pour l'event-time côté Spark
    """
    return {
        "sensor_id": random.choice(SENSORS),
        "city": "Marrakech",
        "pm25": round(random.uniform(5, 80), 1),
        "co2": random.randint(300, 1200),
        "ts": datetime.now(timezone.utc).isoformat(),
    }


def main():
    """Boucle infinie: publie une mesure toutes les 2 secondes."""
    while True:
        event = generate_event()
        producer.send(TOPICS["air"], event)
        print(f"[AIR] {event}")
        time.sleep(2)


if __name__ == "__main__":
    main()
