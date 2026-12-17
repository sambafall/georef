"""Prépare le fond communal et Leaflet dans data/map, sans exécuter le paquet npm."""
import base64
import hashlib
import io
import json
import tarfile
from pathlib import Path
from urllib.request import urlopen

ASSETS = Path(__file__).resolve().parents[1] / "data" / "map"
CONTOURS = ("https://geo.api.gouv.fr/communes?codeDepartement=69"
            "&format=geojson&geometry=contour&fields=nom,code")
HASH = "nxS1ynzJOmOlHp+iL3FyWqK89GtNL8U8rvlMOsQdTTssxZwCXh8N2NB3GDQOL+YR3XnWyZAxwQixURb+FA74PA=="


def download(url):
    with urlopen(url, timeout=60) as response:
        return response.read()


def prepare():
    package = download("https://registry.npmjs.org/leaflet/-/leaflet-1.9.4.tgz")
    if hashlib.sha512(package).digest() != base64.b64decode(HASH):
        raise ValueError("Empreinte Leaflet incorrecte")
    communes = download(CONTOURS)
    features = json.loads(communes)["features"]
    if not features or not all(f["geometry"]["type"] in ("Polygon", "MultiPolygon") for f in features):
        raise ValueError("Contours communaux absents")
    ASSETS.mkdir(parents=True, exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(package), mode="r:gz") as archive:
        for name in ("dist/leaflet.js", "dist/leaflet.css", "LICENSE"):
            data = archive.extractfile("package/" + name).read()
            (ASSETS / Path(name).name).write_bytes(data)
    (ASSETS / "communes.geojson").write_bytes(communes)
    print(f"Leaflet 1.9.4 et {len(features)} communes disponibles")


if __name__ == "__main__":
    prepare()
