"""Exécute le rapprochement départemental et publie le lot de résultats après validation."""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

from georef.fetch import verify
from georef.matching import RADIUS_M, addresses, match, stations


def read_csv(spark, path, meta):
    return (spark.read.option("header", True).option("sep", meta["delimiter"])
            .option("escape", '"').option("multiLine", True).option("mode", "FAILFAST")
            .csv(str(path.resolve())))


def publish(rows, target, manifest, ban_count, national_count):
    counts = Counter(row.motif for row in rows)
    validated = counts["ACCEPTE"]
    identified = sum(row.station_id is not None for row in rows)
    if not identified or not ban_count or not validated:
        raise ValueError("Lot sans adresses BAN, sans station identifiable ou sans rapprochement validé")
    summary = {
        "source_sha256": {k: v["sha256"] for k, v in manifest["files"].items()},
        "source_fetched_at": manifest["fetched_at"],
        "rayon_metres": RADIUS_M,
        "lignes_irve_nationales": national_count,
        "lignes_irve_69": sum(row.lignes_irve for row in rows),
        "adresses_ban_eligibles": ban_count,
        "stations_identifiables": identified,
        "lignes_sans_id": sum(row.lignes_irve for row in rows if row.station_id is None),
        "stations_validees": validated,
        "stations_a_revoir": identified - validated,
        "taux_rapprochement_pct": round(100 * validated / identified, 2),
        "motifs_par_cle": dict(sorted(counts.items())),
    }
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as temp:
        staging = Path(temp) / "output"
        staging.mkdir()
        for status, filename in (("VALIDE", "stations.csv"), ("REVISION", "revision.csv")):
            with (staging / filename).open("w", newline="", encoding="utf-8") as stream:
                writer = csv.DictWriter(stream, fieldnames=list(rows[0].asDict()), delimiter=";")
                writer.writeheader()
                for row in rows:
                    if row.statut == status:
                        writer.writerow(row.asDict())
        (staging / "bilan.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        staging.rename(target)
    return summary


def run(spark, folder, target):
    if target.exists():
        raise FileExistsError(f"Choisir une nouvelle destination : {target}")
    manifest = verify(folder)
    ban = addresses(read_csv(spark, folder / "ban.csv.gz", manifest["files"]["ban.csv.gz"])).cache()
    irve = read_csv(spark, folder / "irve.csv", manifest["files"]["irve.csv"])
    sites = stations(irve).cache()
    try:
        ban_count = ban.count()
        national_count = irve.count()
        print(f"Adresses BAN éligibles : {ban_count}, lignes IRVE nationales : {national_count}", flush=True)
        print(f"Clés régionales : {sites.count()}", flush=True)
        # Seule la synthèse par station du 69 est rapatriée pour l'export local.
        rows = match(sites, ban).orderBy("cle").collect()
        return publish(rows, target, manifest, ban_count, national_count)
    finally:
        sites.unpersist()
        ban.unpersist()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("target", type=Path)
    args = parser.parse_args()
    session = (SparkSession.builder.appName("GEOREF-69").master("local[2]")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "6")
               .config("spark.ui.showConsoleProgress", "false")
               .getOrCreate())
    try:
        print(json.dumps(run(session, args.folder, args.target), indent=2))
    finally:
        session.stop()
