import threading

from . import transport_producer, air_quality_producer, incidents_producer


def main():
    """Lance les 3 producers Kafka en parallèle.

    Objectif: simuler plusieurs sources d'événements (transport, qualité de l'air,
    incidents) qui publient continuellement sur des topics Kafka différents.

    Implémentation: threads daemon pour pouvoir arrêter le programme avec Ctrl+C.
    """
    threads = [
        threading.Thread(target=transport_producer.main),
        threading.Thread(target=air_quality_producer.main),
        threading.Thread(target=incidents_producer.main),
    ]

    for t in threads:
        t.daemon = True
        t.start()

    for t in threads:
        t.join()


if __name__ == "__main__":
    main()
