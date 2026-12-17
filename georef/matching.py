"""Rapprochement conservateur IRVE / BAN du Rhône, sans UDF Python."""
from pyspark.sql import Window
from pyspark.sql import functions as F

RADIUS_M = 100
# 0,0025° de longitude représente plus de 180 m à la latitude du Rhône.
CELLS_PER_DEGREE = 400


def normalise(column):
    value = F.upper(F.coalesce(column, F.lit("")))
    value = F.regexp_replace(value, "Œ", "OE")
    value = F.translate(value, "ÀÂÄÁÇÉÈÊËÎÏÔÖÙÛÜŸ", "AAAACEEEEIIOOUUUY")
    value = F.trim(F.regexp_replace(value, "[^A-Z0-9]+", " "))
    value = F.regexp_replace(value, r"^(\d+)(BIS|TER|QUATER)\b", "$1 $2")
    for short, long in (("AV", "AVENUE"), ("BD", "BOULEVARD"), ("RTE", "ROUTE"),
                        ("CHE", "CHEMIN"), ("PL", "PLACE"), ("IMP", "IMPASSE")):
        value = F.regexp_replace(value, rf"\b{short}\b", long)
    return value


def stations(raw):
    """Une clé par station. Les lignes sans identifiant exploitable restent en révision."""
    code = F.trim("code_insee_commune")
    # Périmètre déclaré, pas d'inférence de la commune à partir du code postal.
    scoped = raw.where(code.rlike("^69[0-9]{3}$"))
    station = F.upper(F.regexp_replace(F.trim("id_station_itinerance"), r"[\s*-]", ""))
    fields = scoped.select(
        F.when(station.rlike("^FR[A-Z0-9]{5,}$"), station).alias("station_id"),
        F.trim("id_pdc_itinerance").alias("pdc"),
        F.trim("adresse_station").alias("adresse_irve"),
        code.alias("insee_irve"),
        F.from_json("coordonneesXY", "array<double>").alias("xy"),
    )
    fields = fields.withColumn(
        "cle", F.coalesce("station_id", F.concat(F.lit("REJET-"), F.sha2(F.to_json(F.struct("*")), 256)))
    ).withColumn("lon", F.get("xy", 0)).withColumn("lat", F.get("xy", 1))
    # Ne jamais composer une station en prenant séparément les minima de plusieurs lignes.
    location = F.struct("insee_irve", "adresse_irve", "lon", "lat")
    grouped = fields.groupBy("cle", "station_id").agg(
        F.count("*").alias("lignes_irve"),
        F.countDistinct("pdc").alias("identifiants_pdc"),
        F.countDistinct(location).alias("variantes"),
        F.min(location).alias("loc"),
    ).select("cle", "station_id", "lignes_irve", "identifiants_pdc", "variantes", "loc.*")
    text = normalise(F.col("adresse_irve"))
    coords_ok = F.col("lon").between(-180, 180) & F.col("lat").between(-90, 90)
    coords_ok = coords_ok & ~((F.col("lon") == 0) & (F.col("lat") == 0))
    return (grouped
            .withColumn("adresse", F.trim(F.regexp_replace(text, r"\s+\d{5}\b.*$", "")))
            .withColumn("postal_irve", F.regexp_extract(text, r"\b(\d{5})\b", 1))
            .withColumn("anomalie",
                        F.when(F.col("station_id").isNull(), "IDENTIFIANT_ABSENT_OU_INVALIDE")
                        .when(F.col("variantes") > 1, "STATION_CONTRADICTOIRE")
                        .when(~F.coalesce(coords_ok, F.lit(False)), "COORDONNEES_INVALIDES")
                        .when(~F.col("adresse").rlike(r"^\d+ "), "NUMERO_ABSENT_OU_INVALIDE")))


def addresses(raw):
    return (raw.select(
        F.trim("id_ban_adresse").alias("id_ban"),
        F.trim("code_insee").alias("insee_ban"),
        F.trim("code_postal").alias("postal_ban"),
        F.concat_ws(" ", "numero", "rep", "nom_voie").alias("voie_ban"),
        F.col("nom_commune").alias("commune_ban"),
        F.expr("try_cast(lon as double)").alias("lon_ban"),
        F.expr("try_cast(lat as double)").alias("lat_ban"),
    ).where("id_ban <> '' AND insee_ban RLIKE '^69[0-9]{3}$' "
            "AND lon_ban BETWEEN -180 AND 180 AND lat_ban BETWEEN -90 AND 90"))


def distance_m():
    lat1, lat2 = F.radians("lat"), F.radians("lat_ban")
    delta_lon = F.radians(F.col("lon_ban") - F.col("lon"))
    a = F.sin((lat2 - lat1) / 2) ** 2 + F.cos(lat1) * F.cos(lat2) * F.sin(delta_lon / 2) ** 2
    return 12742000 * F.asin(F.sqrt(F.least(F.lit(1.0), a)))


def cell(name):
    return F.floor(F.col(name) * CELLS_PER_DEGREE)


def neighbours(name):
    return F.explode(F.sequence(cell(name) - 1, cell(name) + 1))


def match(sites, ban):
    # Seul le petit côté (stations) est étendu aux huit cellules voisines.
    grid = (sites.where("anomalie IS NULL")
            .select("cle", "lon", "lat", "adresse", "insee_irve", "postal_irve")
            .withColumn("gx", neighbours("lon")).withColumn("gy", neighbours("lat")))
    indexed = (ban.withColumn("gx", cell("lon_ban")).withColumn("gy", cell("lat_ban")))
    candidates = (indexed.join(F.broadcast(grid), ["gx", "gy"])
                  .withColumn("distance_m", distance_m())
                  .where(F.col("distance_m") <= RADIUS_M))
    # Le numéro, l'indice de répétition et la voie doivent correspondre intégralement.
    same_text = ((F.col("adresse") == normalise(F.col("voie_ban"))) |
                 (F.col("adresse") == normalise(F.concat_ws(" ", "voie_ban", "commune_ban"))))
    by_site = Window.partitionBy("cle")
    ranked = (candidates.where(same_text)
              .select("cle", "id_ban", "voie_ban", "commune_ban", "insee_ban", "postal_ban", "distance_m")
              .distinct()
              .withColumn("candidats", F.count("*").over(by_site))
              .withColumn("rang", F.row_number().over(by_site.orderBy(
                  "distance_m", "id_ban", "insee_ban", "voie_ban", "postal_ban", "commune_ban")))
              .where("rang = 1").drop("rang"))
    reason = (F.when(F.col("anomalie").isNotNull(), F.col("anomalie"))
              .when(F.col("id_ban").isNull(), "AUCUNE_ADRESSE_COMPATIBLE")
              .when(F.col("candidats") > 1, "PLUSIEURS_ADRESSES")
              .when(F.col("insee_irve") != F.col("insee_ban"), "COMMUNE_INCOHERENTE")
              .when((F.col("postal_irve") != "") &
                    ~F.col("postal_irve").eqNullSafe(F.col("postal_ban")), "CODE_POSTAL_INCOHERENT")
              .otherwise("ACCEPTE"))
    return (sites.join(ranked, "cle", "left")
            .fillna({"candidats": 0})
            .withColumn("motif", reason)
            .withColumn("statut", F.when(F.col("motif") == "ACCEPTE", "VALIDE").otherwise("REVISION"))
            .withColumn("adresse_id", F.when(F.col("statut") == "VALIDE", F.col("id_ban")))
            .withColumnRenamed("id_ban", "proposition_id")
            .withColumn("distance_m", F.round("distance_m", 2))
            .drop("adresse", "anomalie"))
