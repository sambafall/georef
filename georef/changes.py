"""Historisation des exports PySpark et diffusion des changements de rattachement BAN."""
import argparse
import csv
import hashlib
import io
import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import psycopg
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from kafka.structs import OffsetAndMetadata
from psycopg.types.json import Jsonb

BROKER = "127.0.0.1:19092"
TOPIC = "georef.stations.changes.v1"


def connect(demo=False):
    schema = "georef_demo" if demo else "georef"
    return psycopg.connect(host="127.0.0.1", port=15432, dbname="georef", user="georef",
                           options=f"-c search_path={schema},public", autocommit=True)


def topic(demo):
    return "demo." + TOPIC if demo else TOPIC


def init(db, demo):
    with db.transaction():
        db.execute("CREATE SCHEMA IF NOT EXISTS georef_demo" if demo else "CREATE SCHEMA IF NOT EXISTS georef")
        db.execute(Path(__file__).with_name("schema.sql").read_text(encoding="utf-8"))
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    try:
        admin.create_topics([NewTopic(topic(demo), num_partitions=3, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def read_batch(folder, demo):
    meta = json.loads((folder / "bilan.json").read_text(encoding="utf-8"))
    if meta.get("synthetic", False) is not demo:
        raise ValueError("Lot incompatible avec le mode réel ou synthétique")
    at = datetime.fromisoformat(meta["source_fetched_at"])
    if at.tzinfo is None:
        raise ValueError("Horodatage sans fuseau")
    raw = (folder / "stations.csv").read_bytes()
    rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), delimiter=";"))
    if not rows or len(rows) != meta["stations_validees"]:
        raise ValueError("Nombre de stations incohérent")
    seen = set()
    for r in rows:
        key = r["station_id"]
        if (not key.strip() or key in seen or r["statut"] != "VALIDE" or not r["adresse_id"].strip()
                or r["motif"] != "ACCEPTE" or not r["voie_ban"].strip()
                or not (-180 <= float(r["lon"]) <= 180 and -90 <= float(r["lat"]) <= 90)):
            raise ValueError(f"Station invalide ou dupliquée : {key}")
        seen.add(key)
    return at, hashlib.sha256(raw).hexdigest(), meta["source_sha256"], rows


def event(row, previous, at, digest, demo):
    key = row["station_id"]
    revision = previous["revision"] + 1 if previous else 1
    after = {"address_id": row["adresse_id"],
             "label": f"{row['voie_ban']}, {row['postal_ban']} {row['commune_ban']}"}
    if previous and previous["after"]["address_id"] == after["address_id"]:
        return None
    return {
        "schema_version": 1, "station_id": key, "revision": revision,
        "event_id": str(uuid5(NAMESPACE_URL, f"{topic(demo)}/{key}/{revision}/{after['address_id']}")),
        "event_type": "STATION_ADDRESS_UPDATED" if previous else "STATION_ADDRESS_REGISTERED",
        "source_snapshot": digest, "source_fetched_at": at.isoformat(),
        "validated_at": datetime.now(UTC).isoformat(), "synthetic": demo,
        "before": previous["after"] if previous else None, "after": after,
        "lon": float(row["lon"]), "lat": float(row["lat"]),
    }


def ingest(db, folder, demo):
    at, digest, sources, rows = read_batch(folder, demo)
    count = 0
    with db.transaction():
        db.execute("LOCK TABLE snapshots IN EXCLUSIVE MODE")
        old = db.execute("SELECT digest, sources FROM snapshots WHERE fetched_at=%s", (at,)).fetchone()
        if old == (digest, sources):
            return 0
        if db.execute("SELECT 1 FROM snapshots WHERE fetched_at >= %s", (at,)).fetchone():
            raise ValueError("Lot antérieur ou contradictoire")
        db.execute("INSERT INTO snapshots VALUES (%s,%s,%s)", (at, digest, Jsonb(sources)))
        current = dict(db.execute("SELECT station_id,payload FROM history WHERE valid_to IS NULL"))
        for row in rows:
            key = row["station_id"]
            msg = event(row, current.get(key), at, digest, demo)
            if msg is None:
                continue
            db.execute("UPDATE history SET valid_to=%s WHERE station_id=%s AND valid_to IS NULL", (at, key))
            db.execute("""INSERT INTO history(station_id,revision,valid_from,event_id,payload)
                          VALUES (%s,%s,%s,%s,%s)""",
                       (key, msg["revision"], at, msg["event_id"], Jsonb(msg)))
            count += 1
    return count


def publish(db, demo):
    producer = KafkaProducer(bootstrap_servers=BROKER, acks="all", retries=3,
                             max_in_flight_requests_per_connection=1)
    count = 0
    try:
        while True:
            with db.transaction():
                pending = db.execute("""SELECT payload FROM history WHERE sent_at IS NULL
                                        ORDER BY valid_from, station_id LIMIT 1 FOR UPDATE""").fetchone()
                if not pending:
                    return count
                msg = pending[0]
                producer.send(topic(demo), key=msg["station_id"].encode(),
                              value=json.dumps(msg).encode()).get(timeout=30)
                db.execute("UPDATE history SET sent_at=now() WHERE event_id=%s", (msg["event_id"],))
                count += 1
    finally:
        producer.close(timeout=5)


def apply(db, msg, key, demo):
    if (msg["schema_version"] != 1 or msg["synthetic"] is not demo or key != msg["station_id"].encode()
            or msg["event_type"] not in {"STATION_ADDRESS_REGISTERED", "STATION_ADDRESS_UPDATED"}
            or type(msg["revision"]) is not int or msg["revision"] < 1
            or not msg["after"]["address_id"] or not msg["event_id"]
            or not (-180 <= msg["lon"] <= 180 and -90 <= msg["lat"] <= 90)):
        raise ValueError("Événement incompatible")
    with db.transaction():
        if not db.execute("INSERT INTO processed(event_id) VALUES (%s) ON CONFLICT DO NOTHING",
                          (msg["event_id"],)).rowcount:
            return 0
        return db.execute("""INSERT INTO stations VALUES (%s,%s,%s,%s,ST_SetSRID(ST_MakePoint(%s,%s),4326),%s)
            ON CONFLICT(station_id) DO UPDATE SET revision=excluded.revision,address_id=excluded.address_id,
            label=excluded.label,position=excluded.position,event_id=excluded.event_id
            WHERE stations.revision < excluded.revision""",
                          (msg["station_id"], msg["revision"], msg["after"]["address_id"],
                           msg["after"]["label"], msg["lon"], msg["lat"], msg["event_id"])).rowcount


def consume(db, demo, idle_ms=10000):
    consumer = KafkaConsumer(topic(demo), bootstrap_servers=BROKER, group_id=topic(demo) + ".postgis",
                             auto_offset_reset="earliest", enable_auto_commit=False,
                             consumer_timeout_ms=idle_ms)
    received = changed = 0
    try:
        for record in consumer:
            changed += apply(db, json.loads(record.value), record.key, demo)
            received += 1
            partition = TopicPartition(record.topic, record.partition)
            consumer.commit({partition: OffsetAndMetadata(record.offset + 1, "", -1)})
    finally:
        consumer.close()
    return {"received": received, "changed": changed}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--demo", action="store_true")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("ingest").add_argument("folder", type=Path)
    for name in ("init", "publish", "consume"):
        commands.add_parser(name)
    args = parser.parse_args()
    with connect(args.demo) as db:
        if args.action == "ingest":
            print(ingest(db, args.folder, args.demo))
        else:
            print({"init": init, "publish": publish, "consume": consume}[args.action](db, args.demo))
