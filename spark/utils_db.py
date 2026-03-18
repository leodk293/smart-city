from config.config import DB_URL, DB_PROPERTIES


def write_to_postgres(df, table, mode="append"):
    """Écrit un DataFrame Spark vers Postgres via JDBC.

    Paramètres:
    - `table`: nom de la table cible (doit exister côté DB)
    - `mode`: stratégie d'écriture Spark (`append`, `overwrite`, etc.)

    Remarque: JDBC n'implémente pas d'UPSERT générique. Si la table a une clé
    primaire et que vous réécrivez des mêmes identifiants, il faudra gérer un
    upsert côté DB (MERGE/ON CONFLICT) ou changer le modèle de table.
    """
    df.write.mode(mode).jdbc(url=DB_URL, table=table, properties=DB_PROPERTIES)
