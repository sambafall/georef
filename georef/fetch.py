"""Téléchargement de deux livraisons publiques et manifeste vérifiable."""
import argparse
import csv
import gzip
import hashlib
import json
import time
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

SOURCES = {
    "ban.csv.gz": "https://adresse.data.gouv.fr/data/ban/adresses/latest/csv-with-ids/adresses-with-ids-69.csv.gz",
    "irve.csv": "https://www.data.gouv.fr/api/1/datasets/r/eb76d20a-8501-400e-b336-d85724de5435",
}


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def read_header(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8-sig", newline="") as stream:
        header = stream.readline()
    sep = ";" if header.count(";") > header.count(",") else ","
    columns = next(csv.reader([header], delimiter=sep))
    expected = "code_insee" if path.suffix == ".gz" else "id_station_itinerance"
    if expected not in columns:
        raise ValueError(f"{path.name} : en-tête inattendu {columns[:12]}")
    return sep, columns


def download(url, path):
    for attempt in range(3):
        try:
            request = Request(url, headers={"User-Agent": "GEOREF/0.1 (public data study)"})
            with urlopen(request, timeout=120) as response, path.open("wb") as stream:
                while chunk := response.read(1024 * 1024):
                    stream.write(chunk)
                size = stream.tell()
                if not size or size != int(response.headers.get("Content-Length", size)):
                    raise OSError("Téléchargement incomplet")
                return {"url": url, "download_url": response.geturl(), "bytes": size,
                        "last_modified": response.headers.get("Last-Modified")}
        except (URLError, OSError) as exc:
            if isinstance(exc, HTTPError) and 400 <= exc.code < 500 and exc.code != 429:
                raise
            if attempt == 2:
                raise
            time.sleep(2**attempt)


def verify(folder):
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    for name in SOURCES:
        if checksum(folder / name) != manifest["files"][name]["sha256"]:
            raise ValueError(f"Empreinte invalide : {name}")
    return manifest


def fetch(folder):
    if folder.exists():
        return verify(folder)
    folder.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=folder.parent) as temp:
        staging = Path(temp) / "snapshot"
        staging.mkdir()
        files = {}
        for name, url in SOURCES.items():
            path = staging / name
            meta = download(url, path)
            sep, columns = read_header(path)
            files[name] = {**meta, "sha256": checksum(path), "delimiter": sep, "columns": columns}
            print(name, meta["bytes"], columns, flush=True)
        manifest = {"fetched_at": datetime.now(UTC).isoformat(), "files": files}
        (staging / "manifest.json").write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
        staging.rename(folder)
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    result = fetch(parser.parse_args().folder)
    print("Lot vérifié", result["fetched_at"])
