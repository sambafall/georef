# GEOREF — Qualité des adresses et cartographie des bornes de recharge

Comment diffuser une correction d’adresse aux applications qui utilisent une station de recharge, sans leur imposer le retraitement de tout le référentiel ?

GEOREF rapproche les stations de recharge du Rhône des adresses de la BAN avec PySpark, historise les rattachements validés et diffuse leurs changements via Kafka vers PostGIS. FastAPI expose les stations et leur historique sur une carte Leaflet. Prometheus et Grafana suivent le retard du groupe Kafka qui alimente PostGIS.

### Première exécution du 16 décembre 2026

Sur 171 182 lignes IRVE nationales, 3 052 entrent dans le périmètre déclaré du 69. Le moteur compare 740 stations identifiables à 347 352 adresses BAN éligibles. Il accepte 217 rattachements (29,32 %) et oriente 523 stations vers la révision. En plus de ces stations, 24 lignes sans identifiant exploitable sont isolées.

Les trois principaux motifs de révision sont l’absence de candidat compatible (188 stations), un numéro absent ou non reconnu (154) et des variantes différentes pour un même identifiant (139). Les coordonnées peuvent notamment varier entre les points de charge d’une même station.

### Diffusion du 17 décembre 2026

Les 217 rattachements validés du lot du 16 décembre ont produit 217 événements initiaux et 217 stations géolocalisées distinctes dans PostGIS. Le rejeu du lot a produit zéro événement supplémentaire. La correction est synthétique et isolée du lot réel. Deux livraisons de cette correction après arrêt du consommateur ont entraîné une seule mise à jour.

## Objectif fonctionnel

Sur un extrait du Rhône, comparer deux versions datées des stations de recharge et rapprocher leurs adresses de la Base Adresse Nationale (BAN). Une correction validée doit mettre à jour la carte et l’API, même si un consommateur Kafka était arrêté au moment de la publication.

- [Base Adresse Nationale](https://adresse.data.gouv.fr/outils/telechargements) pour les adresses et coordonnées de référence.
- [Référentiel national IRVE](https://www.data.gouv.fr/datasets/base-nationale-des-irve-data-gouv-infrastructures-de-recharge-pour-vehicules-electriques-donnees-statiques) pour les stations et points de recharge.
- [Schéma des données IRVE](https://schema.data.gouv.fr/etalab/schema-irve-statique/latest/documentation.html) pour les règles d’interprétation des attributs.

Conserver les versions brutes et leurs empreintes. Si une seule version réelle est disponible, préparer une correction fictive dans un jeu de test séparé et la signaler dans la démonstration.

## Exécuter le rapprochement

Environnement testé sous Windows avec Python 3.12, Java 21 et PySpark 4.0.1. Depuis le dépôt, créer un environnement Python avec `python -m venv .venv` puis `.venv\Scripts\python.exe -m pip install -r requirements.txt`.

```powershell
$env:JAVA_HOME = 'C:\Program Files\Java\jdk-21'
$env:SPARK_HOME = "$PWD\.venv\Lib\site-packages\pyspark"
$env:PYSPARK_PYTHON = "$PWD\.venv\Scripts\python.exe"
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:PATH = "$PWD\.venv\Scripts;$env:JAVA_HOME\bin;$env:PATH"
python -m pytest -q
$lot = Get-Date -Format yyyy-MM-dd
python -m georef.fetch "data/raw/$lot"
python -m georef.run "data/raw/$lot" "data/results/$lot"
```

Le nom du lot identifie la collecte locale. Les URL pointent vers les versions courantes publiées par les producteurs. Le manifeste conserve les URL, la date de collecte, les tailles et les empreintes SHA-256. Un lot existant est vérifié puis réutilisé. Pour recalculer les résultats, choisir une destination neuve afin de préserver les sorties précédentes.

### Décision de rapprochement

- Périmètre des lignes IRVE dont le code commune déclaré comporte cinq chiffres et commence par 69. Ce filtre inclut la métropole de Lyon et laisse hors champ les lignes sans code déclaré. Il ne garantit pas la localisation réelle.
- Regroupement des points de charge par identifiant de station normalisé. Les clés non exploitables sont isolées par empreinte de ligne. Un identifiant exploitable n'est pas une certification de conformité au standard d'itinérance.
- Jointure distribuée sur une grille géographique. Chaque station est recherchée dans sa cellule et les huit voisines. La distance de Haversine élimine les adresses à plus de 100 mètres. Ce seuil est une hypothèse de démonstration à calibrer sur un échantillon annoté.
- Concordance stricte après normalisation de la voie et du numéro avec son éventuel indice. Un seul candidat compatible, un code commune identique et un code postal cohérent quand il est présent sont nécessaires pour accepter la proposition.

### Lire les sorties

- `stations.csv` contient les correspondances automatiques acceptées. La colonne `adresse_id` porte l'identifiant BAN.
- `revision.csv` contient les cas à arbitrer. Une éventuelle `proposition_id` sert uniquement à l'investigation. Pour les stations avec plusieurs variantes contradictoires, une seule variante est affichée à titre de diagnostic.
- `bilan.json` donne les volumes et les motifs. Le taux de rapprochement divise les stations acceptées par les stations identifiables. Les lignes sans identifiant sont décomptées séparément. Ce taux mesure la couverture, pas la précision.

Les sorties locales sont exclues de Git. Seule la synthèse départementale est collectée en mémoire sur le pilote Spark. Pour une extension nationale, remplacer cet export par une écriture distribuée partitionnée.

## Architecture cible

```mermaid
flowchart TD
    A[BAN] --> C[PySpark · normalisation et rapprochement spatial]
    B[IRVE] --> C
    C -->|Ambiguïtés| Q[File de révision]
    C -->|Correspondances validées| D[Référentiel historisé]
    D --> E[Détection des changements]
    E --> K[Kafka · georef.stations.changes.v1]
    K --> P[Consommateur de mise à jour]
    P --> S[(PostgreSQL / PostGIS)]
    S --> F[FastAPI]
    F --> G[Carte des stations]
    K --> M[Kafka Exporter]
    M --> N[Prometheus]
    N --> O[Grafana]
```

Le traitement PySpark compare les fichiers par lots. Kafka distribue les changements validés à des consommateurs indépendants. Les données sources ne sont pas un flux temps réel.

## Règles à démontrer

1. Distinguer une station de ses points de charge. Conserver un identifiant stable de station et isoler les identifiants absents ou ambigus.
2. Comparer le code commune, le numéro, la voie normalisée et la distance géographique. Une borne de parking peut être éloignée de l’entrée de son adresse. La proximité seule ne suffit pas pour corriger ses coordonnées.
3. Distinguer un changement de présentation du texte d’un changement réel de rattachement à une adresse. Seul un changement validé alimente le topic.
4. Si une station disparaît d’un extrait, contrôler la complétude de la livraison avant de confirmer sa suppression.
5. Conserver les dates de validité et la provenance de chaque version pour expliquer une correction.

## Contrat Kafka v1

Le producteur publie sur `georef.stations.changes.v1` avec `station_id` comme clé. Voir [un exemple synthétique](examples/station-address-updated.json). La version du schéma décrit le format du message. La révision décrit l’ordre des changements d’une station. Un rejeu réutilise le même identifiant d’événement.

Le consommateur enregistre l’identifiant traité et applique la mise à jour PostGIS dans la même transaction avant de valider sa position Kafka. Une révision antérieure ne doit jamais écraser une révision plus récente.

## Diffusion locale avec Kafka et PostGIS

Le module [changes](georef/changes.py) lit les stations validées et le bilan PySpark. Le premier lot crée un événement `STATION_ADDRESS_REGISTERED` par station. Seul un changement d’identifiant BAN déclenche ensuite `STATION_ADDRESS_UPDATED`. Les changements de casse ou de coordonnées seuls ne créent pas de révision. La position publiée correspond au point IRVE observé lors du rattachement. Une station absente ou en révision conserve sa dernière adresse validée.

PostgreSQL conserve les empreintes des sources et les [versions successives](georef/schema.sql). Chaque période commence à la date de collecte incluse et se termine à la prochaine correction exclue. Les lots sont traités chronologiquement. Un rejeu identique est sans effet. Un lot contradictoire à date égale est rejeté.

La table `history` sert aussi de file de publication transactionnelle (outbox). Le producteur marque chaque message envoyé après l’accusé Kafka. En cas de panne à cet instant, un doublon est possible. Le consommateur inscrit l’identifiant traité et applique la révision la plus récente dans une seule transaction PostgreSQL, puis valide la position Kafka. Les consommateurs s’arrêtent après dix secondes sans message. Le déploiement local utilise trois partitions sur un seul broker, sans réplication.

### Exécution sous PowerShell avec Docker Compose dans WSL

Depuis la racine du dépôt, après installation des dépendances Python et production du lot PySpark, les commandes suivantes initialisent les services locaux. Le fichier `.env` est exclu de Git. Conserver le même mot de passe tant que le volume PostgreSQL existe. Une session Ubuntu ouverte maintient WSL actif.

```powershell
if (!(Test-Path .env)) {
    Set-Content .env ("PGPASSWORD=" + [guid]::NewGuid().ToString("N")) -Encoding ascii
}
$env:PGPASSWORD = (Get-Content .env | Where-Object { $_ -match '^PGPASSWORD=' }) -replace '^PGPASSWORD=', ''
wsl -d Ubuntu -- docker compose up -d --wait
.venv/Scripts/python.exe -m georef.changes init
.venv/Scripts/python.exe -m georef.changes ingest "data/results/$lot"
.venv/Scripts/python.exe -m georef.changes publish
.venv/Scripts/python.exe -m georef.changes consume
wsl -d Ubuntu -- docker compose exec -T postgres psql -U georef -d georef -c "SELECT count(*), max(revision) FROM georef.stations"
```

Le test d’intégration utilise le schéma `georef_demo` et le topic `demo.georef.stations.changes.v1`. Il publie une correction pendant l’arrêt du consommateur et provoque une deuxième livraison avant la reprise. Les messages et les données de test restent dans les volumes de démonstration.

```powershell
$env:GEOREF_INTEGRATION = '1'
.venv/Scripts/python.exe -m pytest tests/test_changes.py -q
$env:GEOREF_INTEGRATION = '0'
```

## API FastAPI et carte interactive

La [carte](georef/web/index.html) montre les stations de la projection PostGIS sur les contours communaux du Rhône. La recherche porte sur le libellé de l’adresse ou l’identifiant IRVE. La sélection d’une station affiche sa position IRVE, sa révision et les adresses successives. La carte interroge l’API toutes les cinq secondes et conserve la sélection lors des mises à jour.

| Route | Données |
| --- | --- |
| `GET /` | Carte Leaflet |
| `GET /api/stations` | Collection GeoJSON de points WGS84 avec station, adresse BAN, révision et date de traitement |
| `GET /api/stations/{station_id}/history` | Historique reçu par le consommateur, de la dernière révision à la première |
| `GET /docs` | Documentation interactive OpenAPI |

Après chargement de PostGIS, dans la même session PowerShell avec `PGPASSWORD` défini, la première commande prépare les ressources locales. Elle télécharge [Leaflet 1.9.4](https://leafletjs.com/download) avec sa licence et les contours de l’[API Découpage administratif](https://geo.api.gouv.fr/). La consultation de la carte fonctionne ensuite sans service de tuiles externe.

```powershell
.venv/Scripts/python.exe -m georef.map_assets
.venv/Scripts/python.exe -m uvicorn georef.api:app --host 127.0.0.1 --port 8010
```

[Carte locale](http://127.0.0.1:8010/) · [Documentation API](http://127.0.0.1:8010/docs)

L’API est en lecture seule et destinée à une utilisation locale. Le serveur lit l’état consommé dans PostGIS. Pour appliquer un nouveau lot, les commandes `ingest`, `publish` et `consume` doivent être exécutées dans cet ordre. Le rafraîchissement du navigateur est indépendant du consommateur Kafka.

### Test de propagation

Le test optionnel utilise Chrome, Playwright et les services Docker. Il ouvre une instance FastAPI temporaire sur le schéma synthétique, sélectionne une station, publie une correction puis vérifie la mise à jour de la fiche et des deux entrées d’historique sans navigation.

```powershell
.venv/Scripts/python.exe -m pip install "playwright>=1.50,<2"
$env:GEOREF_BROWSER = '1'
.venv/Scripts/python.exe -m pytest tests/test_api.py -q
```

## Supervision Kafka

L’[exporteur Kafka](https://github.com/danielqsj/kafka_exporter) lit les offsets auprès du broker sans rejoindre le groupe PostGIS. Prometheus collecte les métriques toutes les cinq secondes et conserve sept jours de données. Le [tableau de bord Grafana](monitoring/dashboards/kafka.json) sépare les flux Rhône et Démonstration. Les trois services sont optionnels.

Depuis la racine du dépôt avec le fichier `.env` initialisé, le second fichier Compose ajoute la supervision aux services Kafka et PostgreSQL.

```powershell
wsl -d Ubuntu -- docker compose -f compose.yaml -f monitoring/compose.yaml up -d --wait
```

[Grafana en lecture seule](http://127.0.0.1:13000/d/georef-kafka/georef) · [Alertes Prometheus](http://127.0.0.1:19090/alerts) · [État de la collecte](http://127.0.0.1:19090/targets)

Le retard est l’écart entre l’offset de fin de chaque partition et la position validée par le groupe PostGIS. Il se mesure en messages, y compris les livraisons répétées. Le total est disponible si toutes les partitions remontent une mesure valide. Une absence de données peut survenir avant la première consommation. Le nombre de consommateurs actifs peut revenir à zéro entre deux lots.

Les [règles Prometheus](monitoring/rules.yml) signalent un retard non nul pendant deux minutes, une collecte indisponible pendant trente secondes ou des offsets incomplets pendant deux minutes. Ces seuils sont des paramètres locaux de démonstration. Aucun service externe de notification n’est configuré.

### Reproduire le test de reprise

Le [test d’intégration](tests/test_monitoring.py) utilise uniquement le topic de démonstration et son schéma PostGIS. Il nécessite les services démarrés et la variable `PGPASSWORD` définie précédemment. Aucun autre consommateur de démonstration ne doit tourner en parallèle.

```powershell
$env:GEOREF_MONITORING = '1'
.venv/Scripts/python.exe -m pytest -q -s tests/test_monitoring.py
$env:GEOREF_MONITORING = '0'
wsl -d Ubuntu -- docker compose -f compose.yaml -f monitoring/compose.yaml run --rm --no-deps -v ./monitoring/rules.test.yml:/tmp/rules.test.yml:ro --entrypoint /bin/promtool prometheus test rules /tmp/rules.test.yml
```

Le 17 décembre 2026, trois corrections synthétiques publiées pendant l’arrêt du consommateur ont fait passer le retard mesuré de 0 à 3, avec un message par partition. Après la reprise, les trois corrections ont été appliquées et le retard est revenu à 0. Les [tests de règles](monitoring/rules.test.yml) utilisent des séries simulées pour vérifier les seuils sans interrompre le broker.

## Intégration continue

Le [workflow GitHub Actions](.github/workflows/ci.yml) s’exécute sur les demandes de fusion, les envois vers `main` et les déclenchements manuels. Les tests utilisent Python 3.12, Java 21 et des données synthétiques. Aucun secret de production ni extrait IRVE ou BAN n’est nécessaire.

- Ruff, les tests de rapprochement PySpark et les contrôles du contrat HTTP s’exécutent en premier.
- Le [scénario d’intégration](ci/integration.sh) crée un projet Compose temporaire, vérifie les règles Prometheus, la livraison Kafka vers PostGIS, la reprise après interruption, le retard et la connexion de Grafana. Les volumes temporaires sont supprimés à la fin de l’essai.
- L’option manuelle `browser` ajoute le test de la carte dans Chrome. Elle nécessite le téléchargement des ressources cartographiques et de Playwright.
- Les rapports JUnit restent disponibles pendant sept jours dans les artefacts du workflow.

### Reproduire les contrôles sous Linux

Après installation des dépendances Python et avec Docker Compose disponible, les commandes suivantes exécutent les contrôles standard. Les ports locaux 15432, 19092, 19090 et 13000 doivent être libres pour l’intégration.

```bash
export SPARK_LOCAL_IP=127.0.0.1
python -m ruff check georef tests
python -m pytest -q -m 'not integration'
bash ci/integration.sh
```

## Critères de réussite

| Scénario | Résultat attendu |
| --- | --- |
| Deux extraits identiques | Aucun changement publié |
| Correction validée | Un changement logique et la nouvelle adresse consultable par API |
| Adresse ambiguë | Mise en révision, dernière adresse valide conservée |
| Livraison incomplète | Aucune suppression automatique |
| Message reçu deux fois | Une seule modification effective |
| Interruption puis redémarrage | Reprise sans perte ni régression de la version courante |

Le temps de propagation entre la validation d’une adresse et son affichage sur la carte reste à mesurer séparément du retard Kafka.
