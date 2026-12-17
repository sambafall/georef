"""Tests de contrat HTTP et parcours Kafka vers la carte dans un navigateur local."""
import os
import socket
import time
from threading import Thread
from unittest.mock import patch

import psycopg
import pytest
import uvicorn
from fastapi.testclient import TestClient

from georef.api import app, create_app


def test_api():
    client = TestClient(app)
    stamp = "2026-12-17T09:00:00Z"
    with patch("georef.api.connect") as conn:
        result = conn.return_value.__enter__.return_value.execute.return_value
        result.fetchall.return_value = [("S1", "BAN1", "Lyon", 1, stamp, 4.8, 45.7)]
        response = client.get("/api/stations")
        assert response.status_code == 200
        assert response.json()["features"][0]["geometry"]["coordinates"] == [4.8, 45.7]
        assert response.json()["synthetic"] is False
        result.fetchall.return_value = []
        assert client.get("/api/stations/inconnu/history").status_code == 404
        conn.side_effect = psycopg.OperationalError("indisponible")
        assert client.get("/api/stations").status_code == 503


@pytest.mark.browser
@pytest.mark.integration
@pytest.mark.skipif(os.getenv("GEOREF_BROWSER") != "1", reason="Chrome, Playwright et Docker requis")
def test_live_map(tmp_path):
    from playwright.sync_api import expect, sync_playwright
    from test_changes import batch, station

    from georef.changes import connect, consume, ingest, init, publish

    row = station()
    with connect(True) as db, socket.socket() as sock, sync_playwright() as pw:
        init(db, True)
        batch(tmp_path, [row])
        assert ingest(db, tmp_path, True) == 1
        publish(db, True)
        consume(db, True, 5000)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(create_app(True), log_level="error"))
        thread = Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        thread.start()
        try:
            for _ in range(100):
                if server.started:
                    break
                time.sleep(0.05)
            browser = pw.chromium.launch(channel="chrome", headless=True)
            page = browser.new_page(viewport={"width": 1280, "height": 800})
            errors = []
            page.on("pageerror", lambda exc: errors.append(str(exc)))
            page.goto(f"http://127.0.0.1:{port}/")
            page.fill("#search", row["station_id"])
            page.locator("#list button").first.click(timeout=10000)
            expect(page.locator("#address")).to_contain_text("8 rue Exemple")
            page.locator("summary").click()
            expect(page.locator("#timeline li")).to_have_count(1)
            row.update(adresse_id="B", voie_ban="10 rue Exemple")
            batch(tmp_path, [row])
            assert ingest(db, tmp_path, True) == 1
            publish(db, True)
            assert consume(db, True, 5000)["changed"] == 1
            expect(page.locator("#address")).to_contain_text("10 rue Exemple", timeout=12000)
            expect(page.locator("#timeline li")).to_have_count(2)
            expect(page.locator("#revision")).to_have_text("Révision 2")
            assert not errors
            browser.close()
        finally:
            server.should_exit = True
            thread.join(timeout=5)
