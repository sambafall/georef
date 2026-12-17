CREATE EXTENSION IF NOT EXISTS postgis WITH SCHEMA public;
CREATE TABLE IF NOT EXISTS snapshots (
    fetched_at timestamptz PRIMARY KEY,
    digest text NOT NULL,
    sources jsonb NOT NULL
);
-- Une révision conserve le message exact jusqu'au prochain rejeu.
CREATE TABLE IF NOT EXISTS history (
    station_id text NOT NULL,
    revision integer NOT NULL CHECK (revision > 0),
    valid_from timestamptz NOT NULL REFERENCES snapshots,
    valid_to timestamptz,
    event_id text NOT NULL UNIQUE,
    payload jsonb NOT NULL,
    sent_at timestamptz,
    PRIMARY KEY (station_id, revision),
    CHECK (valid_to IS NULL OR valid_to > valid_from)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active ON history(station_id) WHERE valid_to IS NULL;
CREATE INDEX IF NOT EXISTS pending ON history(valid_from) WHERE sent_at IS NULL;
CREATE TABLE IF NOT EXISTS processed (
    event_id text PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS stations (
    station_id text PRIMARY KEY,
    revision integer NOT NULL,
    address_id text NOT NULL,
    label text NOT NULL,
    position geometry(Point,4326) NOT NULL,
    event_id text NOT NULL REFERENCES processed
);
CREATE INDEX IF NOT EXISTS stations_geo ON stations USING gist(position);
