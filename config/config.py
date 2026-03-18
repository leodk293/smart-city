"""Configuration partagée Kafka et base de données.

Notes:
- Dans un projet réel, **ne stocke pas** les identifiants DB en dur dans le code.
  Utilise des variables d'environnement (ou un gestionnaire de secrets).
- Les valeurs ci-dessous servent de configuration par défaut pour exécuter le TP
  rapidement en local.
"""

import os


# Adresse du cluster Kafka (ex: `localhost:9092` en local via Docker).
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPICS = {
    "transport": "transport_events",
    "air": "air_quality",
    "incidents": "incidents",
}

DB_CONFIG = {
    # Paramètres Postgres/Supabase.
    # Astuce: injecter ces valeurs via env vars pour éviter de versionner des secrets.
    "host": os.getenv("PGHOST", "db.rqyssxiarxtqdmmylxyu.supabase.co"),
    "port": int(os.getenv("PGPORT", "5432")),
    "database": os.getenv("PGDATABASE", "postgres"),
    "user": os.getenv("PGUSER", "postgres"),
    "password": os.getenv("PGPASSWORD", "3JnTScbZD4SmrT6T"),
}

# URL JDBC utilisée par Spark pour écrire dans Postgres (SSL requis par Supabase).
DB_URL = (
    f"jdbc:postgresql://{DB_CONFIG['host']}:{DB_CONFIG['port']}"
    f"/{DB_CONFIG['database']}?sslmode=require"
)

# Propriétés JDBC (driver + auth + SSL) utilisées par `DataFrame.write.jdbc`.
DB_PROPERTIES = {
    "user": DB_CONFIG["user"],
    "password": DB_CONFIG["password"],
    "driver": "org.postgresql.Driver",
    "sslfactory": "org.postgresql.ssl.NonValidatingFactory",
}
