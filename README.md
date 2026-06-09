# Projet Yelp — Pipeline ETL avec Apache Spark

## Description

Ce projet implémente un pipeline **ETL (Extract, Transform, Load)** complet pour alimenter un **Data Warehouse** à partir des données publiques du dataset Yelp. Il construit un schéma en étoile composé de dimensions et d'une table de faits, en lisant les données sources depuis **PostgreSQL** et des fichiers JSON/CSV locaux, puis en les chargeant dans une base **Oracle**.

---

## Architecture du Data Warehouse

Le schéma en étoile produit est le suivant :

```
                    ┌─────────────┐
                    │  DIM_TEMPS  │
                    └──────┬──────┘
                           │
┌──────────────┐    ┌──────┴───────┐    ┌─────────────┐
│  DIM_USER    ├────┤ FACT_REVIEWS ├────┤ DIM_BUSINESS│
└──────────────┘    └─────────────┘    └─────────────┘
```

### Tables produites

| Table           | Type      | Description                                              |
|-----------------|-----------|----------------------------------------------------------|
| `DIM_TEMPS`     | Dimension | Calendrier enrichi (année, mois, trimestre, jour, weekend) |
| `DIM_USER`      | Dimension | Utilisateurs Yelp avec segmentation et score d'influence |
| `DIM_BUSINESS`  | Dimension | Commerces avec attributs (parking, WiFi, prix, statut)  |
| `FACT_REVIEWS`  | Faits      | Avis Yelp avec notes, votes et indicateur Elite          |

---

## Structure du projet

```
ProjetYelp/
├── build.sbt                        # Configuration SBT et dépendances
├── business.json                    # Dataset Yelp — commerces (⚠ non versionné, à télécharger)
├── checkin.json                     # Dataset Yelp — check-ins (⚠ non versionné, à télécharger)
├── tip.csv                          # Dataset Yelp — tips (⚠ non versionné, à télécharger)
├── project/
│   └── build.properties             # Version de SBT
└── src/
    └── main/
        └── scala/
            ├── ETLTemps.scala       # ETL → DIM_TEMPS
            ├── ETLUsers.scala       # ETL → DIM_USER (+ définition OracleDialect)
            ├── ETLBusiness.scala    # ETL → DIM_BUSINESS
            └── ETLFactReviews.scala # ETL → FACT_REVIEWS
```

---

## Prérequis

- **Java** 8 ou 11
- **Scala** 2.12.15
- **SBT** 1.x
- **Apache Spark** 3.3.0 (inclus via SBT)
- Accès réseau aux bases de données :
  - PostgreSQL : `stendhal.iem:5432/tpid2020` (source)
  - Oracle : `stendhal.iem:1521/enss2025` (cible)

---

## Dépendances (`build.sbt`)

```scala
"org.apache.spark" %% "spark-core"              % "3.3.0"
"org.apache.spark" %% "spark-sql"               % "3.3.0"
"org.postgresql"    % "postgresql"               % "42.5.0"
"com.oracle.database.jdbc" % "ojdbc8"           % "21.9.0.0"
```

---

## Sources de données

| Source         | Type       | Contenu                                         |
|----------------|------------|-------------------------------------------------|
| `yelp.review`  | PostgreSQL | Avis (note, date, votes useful/funny/cool)      |
| `yelp.user`    | PostgreSQL | Profils utilisateurs (fans, ancienneté, etc.)   |
| `yelp.friend`  | PostgreSQL | Relations d'amitié entre utilisateurs           |
| `yelp.elite`   | PostgreSQL | Années Elite par utilisateur                    |
| `business.json`| JSON local | Commerces (catégorie, ville, attributs, statut) |

### Téléchargement des fichiers de données

Les fichiers `business.json`, `checkin.json` et `tip.csv` ne sont **pas inclus dans ce dépôt** en raison de leur taille (cumul > 700 Mo).

Télécharge le dataset officiel Yelp ici :

👉 **https://www.yelp.com/dataset**

Une fois téléchargé et extrait, place les fichiers suivants à la **racine du projet** (`ProjetYelp/`) :

```
ProjetYelp/
├── business.json     ← yelp_academic_dataset_business.json (renommé)
├── checkin.json      ← yelp_academic_dataset_checkin.json  (renommé)
└── tip.csv           ← yelp_academic_dataset_tip.json      (converti/renommé)
```

---

## Description des ETL

### `ETLTemps.scala` — Dimension Temps
Lit les dates distinctes de `yelp.review` et produit une dimension calendaire avec :
- `ID_TEMPS` (clé entière au format `yyyyMMdd`)
- Année, mois, trimestre, jour de la semaine
- Indicateur `EST_WEEKEND`

### `ETLUsers.scala` — Dimension Utilisateurs
Lit `yelp.user` et agrège `yelp.friend` pour calculer le nombre d'amis. Produit :
- Segmentation de l'utilisateur (`Expert` si > 50 avis, sinon `Occasionnel`)
- Score d'influence calculé : `fans + useful / 10`
- Le fichier contient également la classe **`OracleDialect`**, utilisée par tous les ETL pour mapper les types Spark vers Oracle.

### `ETLBusiness.scala` — Dimension Commerces
Lit le fichier `business.json` local et extrait :
- Catégorie principale (premier élément du champ `categories`)
- Attributs booléens : présence de parking, WiFi
- Niveau de prix et statut ouvert/fermé

### `ETLFactReviews.scala` — Table de Faits
Lit `yelp.review` avec lecture partitionnée (10 partitions) et joint avec `yelp.elite` pour enrichir chaque avis :
- Clés étrangères vers les trois dimensions (`FK_BUSINESS`, `FK_USER`, `FK_TEMPS`)
- Indicateur `EST_AVIS_ELITE` (1 si l'utilisateur était Elite l'année de l'avis)
- Votes : `VOTES_UTILES`, `VOTE_DROLE`, `VOTE_COOL`

---

## Lancer le projet

### 1. Compiler le projet

```bash
sbt compile
```

### 2. Exécuter les ETL (dans cet ordre recommandé)

```bash
# 1. Dimension Temps
sbt "runMain ETLTemps"

# 2. Dimension Utilisateurs
sbt "runMain ETLUsers"

# 3. Dimension Commerces
sbt "runMain ETLBusiness"

# 4. Table de Faits (après les dimensions)
sbt "runMain ETLFactReviews"
```

> **Important :** Lancer `ETLFactReviews` en dernier, après que les trois dimensions soient chargées dans Oracle.

### 3. Générer le JAR

```bash
sbt package
# Produit : target/scala-2.12/projetyelp_2.12-1.0.jar
```

---

## Configuration des connexions

Les paramètres de connexion sont définis directement dans chaque fichier source. Pour adapter le projet à un autre environnement, modifier les variables suivantes :

```scala
val monLogin   = "votre_login"
val urlOracle  = "jdbc:oracle:thin:@//host:port/service"
val urlPG      = "jdbc:postgresql://host:port/database"
```

---

## Notes techniques

- La classe `OracleDialect` (définie dans `ETLUsers.scala`) corrige les incompatibilités de types entre Spark et Oracle (ex. `BooleanType` → `NUMBER(1)`, `StringType` → `VARCHAR2(4000)`).
- La lecture de `yelp.friend` et `yelp.review` utilise la **lecture partitionnée JDBC** (`spark_partition`, 10 partitions) pour améliorer les performances sur les grandes tables.
- L'écriture dans Oracle utilise l'option `batchsize = 5000` pour optimiser les insertions en masse.
