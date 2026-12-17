import json

import pytest
from pyspark.sql import SparkSession

from georef.fetch import checksum, verify
from georef.matching import addresses, match, stations


def test_checksum_prevents_mutated_input(tmp_path):
    files = {}
    for name in ("irve.csv", "ban.csv.gz"):
        path = tmp_path / name
        path.write_bytes(b"initial")
        files[name] = {"sha256": checksum(path)}
    (tmp_path / "manifest.json").write_text(json.dumps({"files": files}))
    verify(tmp_path)
    (tmp_path / "irve.csv").write_bytes(b"modification")
    with pytest.raises(ValueError, match="Empreinte"):
        verify(tmp_path)


def test_decisions():
    spark = (SparkSession.builder.master("local[2]").appName("georef-tests")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
             .getOrCreate())
    try:
        # Deux points de charge, deux cellules contiguës et une abréviation accentuée.
        irve = spark.sql("""
            select * from values
            ('FRABCP1','p1','8 Av. des Écoles 69007 Lyon','69387','[4.79999,45.75]'),
            ('FRABCP1','p2','8 Av. des Écoles 69007 Lyon','69387','[4.79999,45.75]'),
            ('FRABCP2','p3','8 Avenue des Ecoles','69007','[4.80001,45.75]'),
            ('FRABCP3','p4','8 Avenue des Ecoles','69387','[0,0]'),
            ('FRABCP4','p5','8 Avenue des Ecoles','69387','[4.80,45.755]'),
            ('FRABCP5','p6','10 rue Exemple','69387','[4.80,45.75]'),
            ('FRABCP6','p7','8 bis Avenue des Ecoles','69387','[4.80,45.75]'),
            ('FRABCP7','p8','8 Avenue des Ecoles','69387','[4.80,45.75]'),
            ('FRABCP7','p9','12 Avenue des Ecoles','69387','[4.80,45.75]'),
            ('Non concerné','p10','8 Avenue des Ecoles','69387','[4.80,45.75]'),
            ('Non concerné','p11','8 Avenue des Ecoles','69387','[4.80,45.75]'),
            ('FRABCP8','p12','8 Avenue des Ecoles','75001','[4.80,45.75]'),
            ('FRABCP9','p13','8 Avenue des Ecoles 69002 Lyon','69387','[4.80,45.75]'),
            ('FRABCP10','p14','8 Avenue des Ecoles','69387','[4.80,45.7511]')
            as irve(id_station_itinerance,id_pdc_itinerance,adresse_station,code_insee_commune,coordonneesXY)
        """)
        ban = spark.sql("""
            select * from values
            ('a','69387','69007','8',null,'Avenue des Ecoles','Lyon',4.80001,45.75),
            ('b','69387','69007','10',null,'rue Exemple','Lyon',4.80001,45.75),
            ('c','69387','69007','10',null,'rue Exemple','Lyon',4.80020,45.75)
            as ban(id_ban_adresse,code_insee,code_postal,numero,rep,nom_voie,nom_commune,lon,lat)
        """)
        result = {r.cle: r for r in match(stations(irve), addresses(ban)).collect()}
        first = result["FRABCP1"]
        assert first.adresse_id == "a" and first.identifiants_pdc == 2
        assert 1 < first.distance_m < 2
        assert result["FRABCP2"].motif == "COMMUNE_INCOHERENTE"
        assert result["FRABCP2"].proposition_id == "a"
        assert result["FRABCP3"].motif == "COORDONNEES_INVALIDES"
        assert result["FRABCP4"].motif == "AUCUNE_ADRESSE_COMPATIBLE"
        assert result["FRABCP5"].motif == "PLUSIEURS_ADRESSES"
        assert result["FRABCP6"].motif == "AUCUNE_ADRESSE_COMPATIBLE"
        assert result["FRABCP7"].motif == "STATION_CONTRADICTOIRE"
        assert "FRABCP8" not in result
        assert result["FRABCP9"].motif == "CODE_POSTAL_INCOHERENT"
        assert result["FRABCP10"].motif == "AUCUNE_ADRESSE_COMPATIBLE"
        assert sum(r.station_id is None for r in result.values()) == 2
        assert all(r.adresse_id is None for r in result.values() if r.statut == "REVISION")
    finally:
        spark.stop()
