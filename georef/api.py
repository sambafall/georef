"""API de lecture de la projection PostGIS et de ses révisions consommées."""
from datetime import datetime
from pathlib import Path
from typing import Literal

import psycopg
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from georef.changes import connect
from georef.map_assets import ASSETS


class Point(BaseModel):
    type: Literal["Point"] = "Point"
    coordinates: tuple[float, float]


class Station(BaseModel):
    station_id: str
    address_id: str
    label: str
    revision: int
    processed_at: datetime


class Feature(BaseModel):
    type: Literal["Feature"] = "Feature"
    geometry: Point
    properties: Station


class Collection(BaseModel):
    type: Literal["FeatureCollection"] = "FeatureCollection"
    features: list[Feature]
    synthetic: bool


class Revision(BaseModel):
    revision: int
    address_id: str
    label: str
    valid_from: datetime
    processed_at: datetime


WEB = Path(__file__).with_name("web")


def create_app(demo=False):
    app = FastAPI(title="GEOREF · Stations de recharge", version="1.0")
    app.mount("/web", StaticFiles(directory=WEB), name="web")
    app.mount("/map", StaticFiles(directory=ASSETS, check_dir=False), name="map")

    def query(statement, params=()):
        try:
            with connect(demo) as db:
                return db.execute(statement, params).fetchall()
        except psycopg.Error as error:
            raise HTTPException(503, "Projection PostGIS indisponible") from error

    @app.get("/", include_in_schema=False)
    def home():
        if not (ASSETS / "leaflet.js").exists():
            raise HTTPException(503, "Préparer la carte avec python -m georef.map_assets")
        return FileResponse(WEB / "index.html")

    @app.get("/api/stations")
    def stations(response: Response) -> Collection:
        """Stations validées, en coordonnées WGS84 (longitude, latitude)."""
        rows = query("""SELECT station_id,address_id,label,revision,processed_at,
                               ST_X(position),ST_Y(position)
                        FROM stations JOIN processed USING(event_id) ORDER BY label,station_id""")
        response.headers["Cache-Control"] = "no-store"
        return Collection(synthetic=demo, features=[
            Feature(geometry=Point(coordinates=(lon, lat)),
                    properties=Station(station_id=key, address_id=ban, label=label,
                                       revision=rev, processed_at=at))
            for key, ban, label, rev, at, lon, lat in rows
        ])

    @app.get("/api/stations/{station_id:path}/history")
    def history(station_id: str, response: Response) -> list[Revision]:
        """Historique des rattachements effectivement reçus, du plus récent au plus ancien."""
        rows = query("""SELECT h.revision,h.payload->'after'->>'address_id',
                               h.payload->'after'->>'label',h.valid_from,p.processed_at
                        FROM history h JOIN processed p ON h.event_id=p.event_id
                        JOIN stations s ON h.station_id=s.station_id AND h.revision<=s.revision
                        WHERE h.station_id=%s ORDER BY h.revision DESC""", (station_id,))
        if not rows:
            raise HTTPException(404, "Station inconnue")
        response.headers["Cache-Control"] = "no-store"
        return [Revision(revision=rev, address_id=ban, label=label, valid_from=start,
                         processed_at=at) for rev, ban, label, start, at in rows]

    return app


app = create_app()
