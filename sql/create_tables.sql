-- Tables pour l'état courant (Latest State)
-- Remarque importante:
-- Les scripts Spark écrivent actuellement en mode "append" dans ces tables.
-- Si vous gardez une PRIMARY KEY (vehicle_id / sensor_id), plusieurs events pour
-- un même identifiant peuvent provoquer des conflits. Deux options courantes:
-- - passer à des tables append-only (sans PK) pour historiser tous les events
-- - ou implémenter un UPSERT (ON CONFLICT) côté base pour un vrai "latest state"
CREATE TABLE transport_latest (
    vehicle_id VARCHAR(50) PRIMARY KEY,
    line VARCHAR(10),
    city VARCHAR(50),
    lat DECIMAL,
    lon DECIMAL,
    speed DECIMAL,
    delay_min INT,
    event_time TIMESTAMP
);

CREATE TABLE air_latest (
    sensor_id VARCHAR(50) PRIMARY KEY,
    city VARCHAR(50),
    pm25 DECIMAL,
    co2 INT,
    event_time TIMESTAMP
);

-- Tables pour les KPI (Agrégations par minute)
CREATE TABLE transport_kpi_1min (
    city VARCHAR(50),
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    avg_speed DECIMAL,
    late_count INT,
    PRIMARY KEY (city, window_start)
);

CREATE TABLE air_kpi_1min (
    city VARCHAR(50),
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    avg_pm25 DECIMAL,
    pollution_count INT,
    PRIMARY KEY (city, window_start)
);

CREATE TABLE incidents_kpi_1min (
    city VARCHAR(50),
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    incident_count INT,
    max_severity INT,
    PRIMARY KEY (city, window_start)
);
