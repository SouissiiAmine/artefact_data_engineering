# Chicago Taxi Trips — pipeline datalake médaillon

Pipeline de données de bout en bout sur le dataset public **Chicago Taxi Trips** :
ingestion → nettoyage → agrégats BI, orchestré par **Airflow**, traité avec **PySpark**,
stocké sur un **stockage objet** (MinIO) et lancé avec **une seule commande Docker Compose**.

Le sujet d'origine est dans [docs/SUJET.md](docs/SUJET.md).

## 1. Lancement

**Prérequis** : Docker et Docker Compose v2, **8 Go de RAM** alloués à Docker (4 Go ne suffisent pas),
environ 6 Go de disque, ports 8080, 8501, 9000 et 9001 libres. Rien d'autre à installer.

```bash
git clone https://github.com/SouissiiAmine/artefact_data_engineering.git && cd artefact_data_engineering
docker compose up -d --build
```

C'est tout. Le DAG `taxi_trips_medallion` est activé à la création et rattrape automatiquement
les 3 mois de la période (`catchup`), un mois à la fois.

| Interface | URL | Identifiants |
|---|---|---|
| Airflow (DAG, runs, logs) | http://localhost:8080 | `airflow` / `airflow` |
| Dashboard BI (Streamlit) | http://localhost:8501 | — |
| MinIO (buckets `bronze`, `silver`, `gold`) | http://localhost:9001 | `minioadmin` / `minioadmin123` |

Durées mesurées sur un portable 8 cœurs, depuis un clone vide : premier build des images 10 à 25 min
(selon le réseau), démarrage d'Airflow 3 à 4 min, puis **environ 1 h pour le trimestre complet**
(20 min par mois, dont 5 à 10 min de téléchargement depuis l'API de la ville, lente et instable).
Hors téléchargement, l'essentiel du temps est le démarrage des tâches Airflow et de Spark, pas le volume de données.
Le pipeline est terminé quand les 3 runs du DAG sont en `success` (`make status` ou l'interface Airflow) ;
le dashboard affiche les mois au fur et à mesure.

**Démo rapide** (une semaine au lieu d'un trimestre) :

```bash
PIPELINE_END_DATE=2023-01-07 docker compose up -d --build
```

Commandes utiles (`make help`) :

```bash
make status   # état des runs du DAG
make test     # tests unitaires (PySpark) dans l'image du pipeline
make rerun    # rejoue toute la période
make clean    # arrête tout et supprime les volumes
```

Les variables sont documentées dans [.env.example](.env.example) ; aucune n'est obligatoire.

## 2. Données

- **Source** : [Taxi Trips (2013-2023)](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew),
  API SODA, ressource `wrvz-psew`, format CSV.
- **Période choisie** : **T1 2023, du 2023-01-01 au 2023-03-31** — **1 446 439 trajets** sur 90 jours
  (janvier 414 478, février 446 745, mars 585 216), environ 640 Mo de CSV.
- **Téléchargement** : il fait partie du pipeline (tâche `ingest_bronze`). Le même code est disponible
  en script autonome, sans dépendance, pour constituer une copie locale :

```bash
python3 scripts/download_taxi_trips.py --start 2023-01-01 --end 2023-04-01   # fin exclusive
```

  Si ce dossier `data/raw/taxi_trips/` existe, la tâche bronze l'utilise au lieu de rappeler l'API
  (il est ignoré par Git).

**Garantie de complétude.** L'API renvoie souvent des 503 et des timeouts. Le téléchargement se fait
donc jour par jour (`$where` sur `trip_start_timestamp`, pagination `$limit`/`$offset` avec `$order=:id`),
et un jour n'est accepté que si :

- le nombre de lignes reçues est égal au `count(trip_id)` de la source, compté avant et après ;
- tous les `trip_id` sont uniques (pas de dérive de pagination) ;
- chaque ligne a ses 23 colonnes et un `trip_start_timestamp` dans le jour ;
- aucune page n'est tronquée.

Sinon le jour est retéléchargé (backoff exponentiel). Un manifeste (`_manifest.json` : compte source,
lignes, sha256, requête) est écrit en dernier et sert de marqueur « jour vérifié ». Une valeur manquante
vient donc de la source, jamais du téléchargement.

## 3. Architecture

```mermaid
flowchart LR
    API["API SODA<br/>Chicago Taxi Trips"] --> ING
    SNAP["Copie locale vérifiée<br/>(optionnelle)"] -.-> ING
    SEED["seeds/community_areas.csv"] --> REF

    subgraph AF["Airflow 3 — DAG taxi_trips_medallion (@monthly, catchup)"]
        ING["ingest_bronze<br/>Python"] --> CB["check_bronze"]
        CB --> SIL["silver_trips<br/>PySpark"]
        SIL --> CS["check_silver<br/>PySpark"]
        CS --> GOLD["gold_kpis<br/>PySpark"]
        REF["reference_data<br/>PySpark"] --> GOLD
        GOLD --> CG["check_gold<br/>PySpark"]
    end

    subgraph S3["MinIO — stockage objet"]
        B[("bronze<br/>CSV bruts")]
        S[("silver<br/>Delta")]
        G[("gold<br/>Delta")]
    end

    ING --> B
    B --> SIL
    SIL --> S
    REF --> S
    S --> GOLD
    GOLD --> G
    CS --> G
    CG --> G
    G --> DASH["Dashboard Streamlit<br/>SQL DuckDB"]
```

| Couche | Emplacement | Contenu |
|---|---|---|
| **Bronze** | `s3://bronze/taxi_trips/trip_date=YYYY-MM-DD/trips.csv` | Octets tels que servis par l'API, partitionnés par jour, avec leur manifeste |
| **Silver** | `s3://silver/taxi_trips` (Delta, partitionné par `trip_date`) | Trajets typés, normalisés, dédoublonnés, enrichis |
| | `s3://silver/taxi_trips_rejected` | Lignes écartées, avec la liste des règles violées |
| | `s3://silver/community_areas` | Référentiel des 77 zones de Chicago |
| **Gold** | `s3://gold/daily_kpis` | Par jour : trajets, revenus (total, course, pourboires, péages, extras), durée moyenne et médiane, distance |
| | `s3://gold/pickup_zone_kpis` | Par mois et zone de prise en charge : trajets, part, revenus, rang |
| | `s3://gold/hourly_demand` | Par jour de semaine et heure : demande moyenne |
| | `s3://gold/payment_type_kpis` | Par mois et moyen de paiement : trajets, revenus, taux de pourboire |
| | `s3://gold/data_quality_results` | Historique des contrôles qualité |
| **Exposition** | http://localhost:8501 | Dashboard + requêteur SQL sur les tables gold |

### Organisation du code

```
dags/taxi_trips_medallion.py   orchestration uniquement, aucune logique métier
jobs/                          points d'entrée PySpark (spark-submit) : lecture, transformation, écriture
src/taxi_pipeline/
  ingestion/soda.py            extraction vérifiée depuis l'API (bibliothèque standard uniquement)
  ingestion/bronze.py          dépôt des fichiers bruts dans le bucket bronze
  transforms/silver.py         nettoyage : fonctions pures DataFrame -> DataFrame
  transforms/gold.py           agrégats : fonctions pures DataFrame -> DataFrame
  quality.py                   contrôles qualité silver et gold
  lake.py, spark.py, config.py lecture/écriture des couches, session Spark, paramètres
dashboard/app.py               couche d'exposition
tests/                         tests unitaires des transformations et de l'ingestion
docker/                        images (Airflow + Java + PySpark + Delta, dashboard)
```

### Nettoyage (silver)

Les colonnes sont lues en texte puis typées (dates, entiers, montants en `decimal(10,2)`).
Une ligne est **rejetée** (et conservée dans `taxi_trips_rejected`, jamais supprimée en silence) si :
identifiant ou date de début absents, date hors de sa partition, fin avant début, durée absente,
négative ou supérieure à 24 h, distance absente, négative ou supérieure à 500 miles, montant total
absent, montant négatif, total supérieur à 1 000 $, ou doublon de `trip_id`.

Sont **conservés** car fréquents et légitimes dans la source (mesuré sur le T1 2023) :
zone absente (6 à 9 % : trajets hors de Chicago ou masqués), distance nulle (11 %), total différent
de la somme de ses composantes (27 %, frais non détaillés), durée nulle (2 %, exclue des moyennes de durée).

### Contrôles qualité

| Couche | Contrôles bloquants |
|---|---|
| Bronze | Chaque jour présent, taille conforme au manifeste, lignes = compte source |
| Silver | lignes bronze = silver + rejetées ; `trip_id` unique ; clés non nulles ; aucun jour vide ; taux de rejet ≤ 20 % (alerte à 5 %) |
| Gold | trajets et revenus = silver (au centime) ; aucun jour manquant ; aucun revenu négatif |

Un contrôle bloquant en échec fait échouer la tâche et arrête les couches suivantes.

## 4. Choix techniques et arbitrages

- **Airflow 3, LocalExecutor.** Standard du marché, en Python. Sur une seule machine, le LocalExecutor
  évite Celery et Redis. Un run par mois (`@monthly`, `catchup`, `max_active_runs=1`) : 3 lancements de
  Spark au lieu de 90, tout en gardant la possibilité de rejouer un mois.
- **PySpark en mode local via `SparkSubmitOperator`.** Les jobs sont des scripts PySpark autonomes,
  testables hors d'Airflow. Pour 1,4 M de lignes, un cluster n'apporterait rien ; passer à un cluster
  revient à changer la connexion `spark_default` (variable `SPARK_MASTER`).
- **MinIO** comme stockage objet compatible S3 : le même code tournerait sur S3, GCS ou ADLS.
  MinIO ne publie plus d'image officielle sur Docker Hub ; j'utilise le build multi-architecture de
  Chainguard (variable `MINIO_IMAGE` pour en changer).
- **Bronze en CSV brut, silver et gold en Delta Lake.** Le bronze reste la copie fidèle de la source.
  Delta apporte les écritures atomiques et `replaceWhere`, qui remplace uniquement les jours de la
  fenêtre traitée : chaque tâche est **idempotente**, rejouer un mois ne crée aucun doublon.
- **Rejets tracés plutôt que supprimés**, avec un contrôle de réconciliation
  (bronze = silver + rejets) qui prouve qu'aucune ligne n'est perdue.
- **Gold recalculé en entier** à chaque run : les tables sont petites, c'est plus simple et plus sûr
  qu'un calcul incrémental.
- **Exposition légère** : Streamlit lit les tables Delta avec `delta-rs` et les interroge en SQL avec
  DuckDB, sans JVM ni serveur de requêtes à maintenir.
- **Reproductibilité** : versions figées, JARs Spark (hadoop-aws, Delta) intégrés à l'image au build,
  images multi-architecture (amd64 et arm64), valeurs par défaut pour toute la configuration.
- **Limites assumées** : les identifiants sont ceux d'une démo locale ; les horodatages de la source
  sont arrondis à 15 minutes et sans fuseau, ils sont conservés tels quels ; les pourboires en espèces
  ne sont pas dans la source, le taux de pourboire n'est donc calculé que pour les paiements électroniques.

## 5. Avec plus de temps

- Ingestion incrémentale quotidienne et intégration du dataset 2024+ (évolution de schéma).
- Catalogue (Hive Metastore, Unity ou Nessie) et moteur SQL (Trino) pour brancher un outil BI.
- Contrats de données et contrôles plus riches (Great Expectations ou Soda), avec alertes.
- Spark sur Kubernetes, Airflow via le chart Helm, infrastructure en Terraform, CI/CD (lint, tests, build).
- Modèle en étoile en gold (faits trajets, dimensions zone, date, compagnie) et cartes par zone.
- Observabilité : Spark History Server, SLA des tâches, suivi des volumes et de la fraîcheur.
- Gestion des secrets (Vault ou secrets manager) à la place des variables d'environnement.
