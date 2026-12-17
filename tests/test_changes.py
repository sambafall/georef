"""Tests unitaires et scénario optionnel sur les services Docker de GEOREF."""
import csv
import json
import os
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from georef.changes import (
    apply,
    connect,
    consume,
    event,
    ingest,
    init,
    publish,
    read_batch,
)


def station():
    return {"station_id": "demo-" + uuid4().hex, "adresse_id": "A", "voie_ban": "8 rue Exemple",
                "postal_ban": "69007", "commune_ban": "Lyon", "lon": "4.83", "lat": "45.74",
                "motif": "ACCEPTE", "statut": "VALIDE"}


def batch(folder, rows):
    meta = {"source_fetched_at": datetime.now(UTC).isoformat(), "stations_validees": len(rows),
            "source_sha256": {}, "synthetic": True}
    (folder / "bilan.json").write_text(json.dumps(meta), encoding="utf-8")
    with (folder / "stations.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys(), delimiter=";")
        writer.writeheader()
        writer.writerows(rows)


def test_changes_only():
    row = station()
    at = datetime.now(UTC)
    first = event(row, None, at, "s1", True)
    row["voie_ban"] = "8 RUE EXEMPLE"
    assert event(row, first, at, "s2", True) is None
    row.update(adresse_id="B", voie_ban="10 rue Exemple")
    second = event(row, first, at, "s3", True)
    assert second["revision"] == 2 and second["before"] == first["after"]
    assert second["event_id"] == event(row, first, at, "s3", True)["event_id"]


def test_reject_invalid(tmp_path):
    row = station()
    batch(tmp_path, [row])
    with pytest.raises(ValueError):
        read_batch(tmp_path, False)
    batch(tmp_path, [row, row])
    with pytest.raises(ValueError):
        read_batch(tmp_path, True)
    row["statut"] = "REVISION"
    batch(tmp_path, [row])
    with pytest.raises(ValueError):
        read_batch(tmp_path, True)


@pytest.mark.integration
@pytest.mark.skipif(os.getenv("GEOREF_INTEGRATION") != "1", reason="Services Docker requis")
def test_delivery(tmp_path):
    row, other = station(), station()
    key = row["station_id"]
    with connect(True) as db:
        init(db, True)
        batch(tmp_path, [row, other])
        assert ingest(db, tmp_path, True) == 2
        assert ingest(db, tmp_path, True) == 0
        batch(tmp_path, [other])
        assert ingest(db, tmp_path, True) == 0
        assert publish(db, True) >= 2
        consume(db, True, 5000)
        query = "SELECT revision,address_id,ST_SRID(position) FROM stations WHERE station_id=%s"
        assert db.execute(query, (key,)).fetchone() == (1, "A", 4326)
        row.update(adresse_id="B", voie_ban="10 rue Exemple")
        batch(tmp_path, [row])
        assert ingest(db, tmp_path, True) == 1
        assert publish(db, True) == 1
        # Simule un arrêt entre l'accusé Kafka et l'enregistrement de sent_at.
        db.execute("UPDATE history SET sent_at=NULL WHERE station_id=%s AND revision=2", (key,))
        assert publish(db, True) == 1
        assert consume(db, True, 5000) == {"received": 2, "changed": 1}
        first = db.execute("SELECT payload FROM history WHERE station_id=%s AND revision=1 "
                           "AND valid_to IS NOT NULL", (key,)).fetchone()[0]
        first["event_id"] = str(uuid4())
        assert apply(db, first, key.encode(), True) == 0
        assert db.execute(query, (key,)).fetchone() == (2, "B", 4326)
