"""Test de bout en bout sur le topic de démonstration uniquement."""
import os
import time

import httpx
import pytest
from kafka.partitioner.default import murmur2
from test_changes import batch, station

from georef.changes import connect, consume, ingest, init, publish, topic


def wait_lag(expected, timeout=45):
    query = 'georef:lag:total{topic="' + topic(True) + '"}'
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = httpx.get("http://127.0.0.1:19090/api/v1/query", params={"query": query})
        response.raise_for_status()
        result = response.json()["data"]["result"]
        if len(result) == 1 and float(result[0]["value"][1]) == expected:
            print(f"Retard mesuré sur le groupe de démonstration : {expected}", flush=True)
            return
        time.sleep(1)
    pytest.fail(f"Retard attendu {expected}, dernière mesure {result}")


@pytest.mark.integration
@pytest.mark.skipif(os.getenv("GEOREF_MONITORING") != "1", reason="Profil de supervision requis")
def test_lag_and_recovery(tmp_path):
    with connect(True) as db:
        init(db, True)
        # Amorcer les trois partitions du topic, même sur une installation neuve.
        rows = {}
        while len(rows) < 3:
            row = station()
            partition = (murmur2(row["station_id"].encode()) & 0x7fffffff) % 3
            rows[partition] = row
        batch(tmp_path, list(rows.values()))
        assert ingest(db, tmp_path, True) == 3
        publish(db, True)
        consume(db, True, 5000)
        wait_lag(0)
        for row in rows.values():
            row.update(adresse_id="B", voie_ban="10 rue Exemple")
        batch(tmp_path, list(rows.values()))
        assert ingest(db, tmp_path, True) == 3
        assert publish(db, True) == 3
        try:
            wait_lag(3)
        finally:
            result = consume(db, True, 5000)
        assert result == {"received": 3, "changed": 3}
        wait_lag(0)


@pytest.mark.integration
@pytest.mark.skipif(os.getenv("GEOREF_MONITORING") != "1", reason="Profil de supervision requis")
def test_dashboard():
    with httpx.Client(base_url="http://127.0.0.1:13000/api", timeout=10) as client:
        dashboard = client.get("/dashboards/uid/georef-kafka")
        dashboard.raise_for_status()
        panels = dashboard.json()["dashboard"]["panels"]
        assert len(panels) == 7
        assert all(panel["datasource"]["uid"] == "georef-prom" for panel in panels)
        health = client.get("/datasources/uid/georef-prom/health")
        health.raise_for_status()
        assert health.json()["status"] == "OK"
