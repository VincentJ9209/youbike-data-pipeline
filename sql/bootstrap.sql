CREATE TABLE IF NOT EXISTS raw_youbike_snapshot (
    source_city TEXT NOT NULL,
    station_id TEXT NOT NULL,
    station_name TEXT NOT NULL,
    district TEXT NOT NULL,
    address TEXT,
    capacity INTEGER NOT NULL CHECK (capacity >= 0),
    available_bikes INTEGER NOT NULL CHECK (available_bikes >= 0),
    available_docks INTEGER NOT NULL CHECK (available_docks >= 0),
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    active BOOLEAN NOT NULL,
    source_updated_at TIMESTAMPTZ NOT NULL,
    captured_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source_city, station_id, source_updated_at)
);
