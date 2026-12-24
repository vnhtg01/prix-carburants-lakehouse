# Prix des carburants en France : lakehouse et temps réel

[![CI](https://github.com/vnhtg01/prix-carburants-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/vnhtg01/prix-carburants-lakehouse/actions/workflows/ci.yml)

**Où faire le plein au meilleur prix, et de combien les prix varient-ils selon le territoire et le type de route ?**

Ce projet répond à ces deux questions à partir de l'open data officiel (environ 9 800 stations). Il combine :

- une **chaîne batch** qui nettoie les données et calcule des agrégats OLAP avec Spark ;
- un **flux Kafka** qui applique les changements de prix en quasi temps réel ;
- une **API REST** qui renvoie les stations les moins chères ou les plus proches.

Il se lance en local avec Docker Compose, ou sur [Onyxia (SSP Cloud)](https://datalab.sspcloud.fr), la plateforme Kubernetes où il a été conçu.

![Architecture : l'API open data alimente les couches Bronze, Silver et Gold, puis MongoDB ; le flux XML passe par Kafka et met à jour MongoDB et Redis ; FastAPI sert les clients](docs/images/architecture.png)

## Sommaire

- [Résultats](#résultats)
- [Démarrage avec Docker Compose](#démarrage-avec-docker-compose)
- [Démarrage sur Onyxia](#démarrage-sur-onyxia)
- [Utiliser l'API](#utiliser-lapi)
- [Comment ça marche](#comment-ça-marche)
- [Structure du dépôt](#structure-du-dépôt)
- [Tests](#tests)
- [Limites et pistes](#limites-et-pistes)

## Résultats

Relevé du 17 décembre 2026. Le gazole coûte en moyenne **19 centimes de plus par litre sur autoroute**, soit environ 10 € pour un plein de 50 litres.

![Prix moyens sur autoroute et sur route : gazole 2,128 contre 1,934 ; E10 2,039 contre 1,880 ; E85 1,016 contre 0,870](docs/images/route-vs-autoroute.png)

Les prix moyens les plus élevés sont tous relevés sur autoroute, avec le Cher en tête. Ces moyennes portent sur peu de stations (3 dans le Cher), donc le classement peut changer d'un jour à l'autre.

![Dix départements où le gazole d'autoroute est le plus cher, de 2,293 dans le Cher à 2,221 dans la Loire](docs/images/top-departements.png)

Le code et les sorties de cette analyse sont dans [le notebook](notebooks/01_ingest_and_spark_olap.ipynb).

## Démarrage avec Docker Compose

**Prérequis :** Docker avec Compose v2, environ 6 Go de mémoire disponible et un accès à Internet.

```bash
git clone https://github.com/vnhtg01/prix-carburants-lakehouse.git
cd prix-carburants-lakehouse
cp .env.example .env        # puis changer les mots de passe
docker compose up -d --build
```

Le service `pipeline` télécharge les données, exécute Spark, charge MongoDB, puis s'arrête. L'API démarre ensuite.

```bash
docker compose logs -f pipeline     # suivre le traitement
curl localhost:8000/health
```

| Service | Adresse | Identifiants |
|---|---|---|
| API et documentation Swagger | http://localhost:8000/docs | aucun |
| Console Silo, stockage S3 (Bronze, Silver, Gold) | http://localhost:9001 | ceux du fichier `.env` |
| Airflow (optionnel) | http://localhost:8080 | utilisateur `admin`, mot de passe dans les logs |

**Rejouer le flux temps réel**

```bash
docker compose run --rm producer     # publie 200 stations dans Kafka
docker compose logs consumer         # montre les mises à jour
```

**Rafraîchir les données :** `docker compose run --rm pipeline`

**Lancer Airflow**

```bash
docker compose --profile airflow up -d --build airflow
docker compose logs airflow | grep -i password
```

Activer ensuite le DAG `fuel_prices_france_olap_pipeline` dans l'interface.

**Tout arrêter :** `docker compose --profile airflow down`, avec `-v` pour supprimer aussi les données.

> Cette configuration est prévue pour un usage local : les ports ne sont ouverts que sur `127.0.0.1`.
>
> L'image officielle `minio/minio` n'étant plus publiée, Docker Compose utilise [Silo](https://github.com/pgsty/silo), un fork communautaire de MinIO compatible avec la même API S3. Sur Onyxia, le stockage S3 est fourni par MinIO.

## Démarrage sur Onyxia

**1. Lancer les services** depuis le catalogue :

- `jupyter-pyspark`, avec le rôle Kubernetes `admin` et le port personnalisé `8000` activé ;
- `mongodb` ;
- `kafka`, seulement pour la partie temps réel.

**2. Déployer Redis** depuis un terminal Jupyter :

```bash
kubectl run redis --image redis
kubectl expose pod/redis --port 6379
```

**3. Installer le projet**

```bash
git clone https://github.com/vnhtg01/prix-carburants-lakehouse.git
cd prix-carburants-lakehouse
pip install -r requirements.txt
```

**4. Configurer la session.** Onyxia injecte déjà les identifiants S3 (`AWS_*`). Il reste à définir :

```bash
export PYTHONPATH=$PWD/src
export S3_BUCKET=<votre-bucket>     # en général votre nom d'utilisateur
export MONGO_URI='<uri affichée dans la notice du service mongodb>'
```

**5. Exécuter**

```bash
python -m carburants.pipeline                                    # chaîne batch
uvicorn carburants.api:app --host 0.0.0.0 --port 8000            # API

python -m carburants.consumer                                    # terminal 2
python -m carburants.producer                                    # terminal 3
```

![Terminal Onyxia : le producer envoie 200 événements et le consumer met à jour les stations](docs/images/kafka-streaming.png)
*Première version des scripts, exécutée sur Onyxia.*

**Quota dépassé ?** Kafka peut être mis en pause sans perdre ses volumes : `kubectl scale statefulset kafka-controller --replicas=0`.

## Utiliser l'API

![Documentation Swagger des trois points d'accès](docs/images/api-swagger.png)

| Point d'accès | Rôle | Paramètres |
|---|---|---|
| `GET /health` | État de l'API, de MongoDB et de Redis | |
| `GET /stations/cheapest` | Stations les moins chères d'un département | `dept`, `fuel`, `limit` |
| `GET /stations/nearby` | Stations les plus proches d'un point GPS | `lat`, `lon`, `radius_km`, `fuel` |

Carburants acceptés : `gazole`, `e10`, `sp95`, `sp98`, `e85`, `gplc`.

```bash
curl "localhost:8000/stations/cheapest?dept=75&fuel=gazole&limit=5"
curl "localhost:8000/stations/nearby?lat=48.8566&lon=2.3522&radius_km=5&fuel=e10"
```

Le champ `source` indique si la réponse vient de MongoDB ou du cache. Lors d'un essai sur Onyxia, le même appel est passé de 35,3 ms (MISS) à 10,7 ms (HIT).

![Réponses de l'API sur Onyxia : un appel servi par MongoDB, puis le même servi par Redis](docs/images/api-reponses.png)

## Comment ça marche

| Étape | Ce qui se passe | Code |
|---|---|---|
| **Bronze** | L'export Parquet officiel est copié tel quel dans le stockage S3, avec un horodatage | [`bronze.py`](src/carburants/bronze.py) |
| **Silver** | Les types et les coordonnées GPS sont corrigés, les prix douteux sont écartés | [`transform.py`](src/carburants/transform.py) |
| **Gold** | Les prix sont agrégés par département et par type de route | [`transform.py`](src/carburants/transform.py) |
| **Service** | Chaque station devient un document MongoDB avec sa position GeoJSON | [`serving.py`](src/carburants/serving.py) |
| **Temps réel** | Kafka transporte les nouveaux prix ; le consumer met à jour MongoDB et vide le cache concerné | [`producer.py`](src/carburants/producer.py), [`consumer.py`](src/carburants/consumer.py) |
| **Exposition** | L'API cherche d'abord dans Redis, puis dans MongoDB | [`api.py`](src/carburants/api.py) |
| **Orchestration** | Airflow enchaîne chaque jour les étapes batch | [`dag_fuel_olap.py`](dags/dag_fuel_olap.py) |

**Règles de qualité**

- Un prix hors de l'intervalle 0,3 à 5 €/L est considéré comme aberrant.
- Un prix qui date de plus de 14 jours est signalé comme périmé. Les agrégats Gold se limitent aux stations dont le prix du gazole est récent.
- Une station sans coordonnées n'est pas chargée dans MongoDB.

**Pourquoi ces outils ?**

- **Le stockage S3 et Parquet** gardent l'historique brut et séparent le stockage du calcul.
- **MongoDB** stocke des stations de structure variable, et son index `2dsphere` répond aux recherches par distance.
- **Redis** absorbe les requêtes répétées, avec une durée de vie de 60 secondes.
- **Kafka** découple la collecte des mises à jour.

## Structure du dépôt

```text
├── src/carburants/       code de la chaîne, du streaming et de l'API
├── dags/                 DAG Airflow
├── notebooks/            exploration exécutée sur Onyxia
├── docker/               images de l'application et d'Airflow
├── tests/                tests sur données synthétiques
├── docs/images/          illustrations
├── docker-compose.yml
└── .env.example          modèle de configuration
```

Aucun identifiant n'est écrit dans le code : tout passe par des variables d'environnement.

## Tests

Avec Python 3.12 et Java 17 :

```bash
pip install -r requirements.txt pytest
pytest
```

La CI lance ces tests, puis démarre l'ensemble avec Docker Compose et vérifie l'API, Kafka et le DAG.

## Limites et pistes

- Spark tourne en mode local, ce qui suffit pour ce volume mais ne démontre pas un calcul sur plusieurs nœuds.
- Le producer envoie un instantané du flux à chaque lancement ; il ne surveille pas la source en continu.
- Le DAG Airflow a été validé avec Airflow 2.10.3 hors d'Onyxia. Sur Onyxia, il faut lancer `carburants.pipeline` directement.
- Pistes : ajouter l'enseigne des stations avec OpenStreetMap, suivre les prix dans le temps, proposer une carte.

## Données et auteur

Données : [Prix des carburants en France, flux instantané](https://data.economie.gouv.fr/explore/dataset/prix-des-carburants-en-france-flux-instantane-v2/), ministère de l'Économie, sous Licence Ouverte 2.0.

Projet réalisé par [@vnhtg01](https://github.com/vnhtg01).
