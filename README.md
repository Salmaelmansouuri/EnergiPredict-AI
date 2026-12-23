# EnergiPredict AI

**Projet 5 · Processus décisionnel Big Data · 5IADO G4 · EMSI · 2026–2027**

Plateforme décisionnelle de surveillance de la consommation électrique et de prévision de l'énergie du réseau à H+1. EnergiPredict AI associe un historique batch à un flux CDC, traite les mesures dans un Lakehouse Delta Lake et expose les indicateurs métier, les prévisions et les métriques techniques.

**Trinôme :** Malak MOUKHLISS, Salma EL MANSOURI, Youssef KHALAFTOU  
**Encadrante :** Mme Lamia Karim

## 1. Architecture

```mermaid
flowchart LR
    CSV[CSV historique] --> B[Spark batch]
    PG[PostgreSQL source] --> D[Debezium]
    D --> K[Kafka]
    K --> S[Spark Structured Streaming]
    B --> BB[Bronze batch]
    S --> BS[Bronze stream]
    BB --> QB[Validation / Great Expectations]
    BS --> QS[Validation / Great Expectations]
    QB --> SB[Silver batch]
    QS --> SS[Silver stream]
    QB -. rejets .-> Q[Quarantaine]
    QS -. rejets .-> Q
    SB --> R[Réconciliation et déduplication]
    SS --> R
    R --> G[Gold : agrégats et cube Spark SQL]
    G --> ML[Spark MLlib]
    ML --> MF[MLflow]
    G --> P[PostgreSQL serving]
    ML --> P
    S -->|mesures et métriques CDC| P
    P --> ST[Streamlit]
    P --> GF[Grafana]
    AF[Airflow / FastAPI] -. orchestration .-> B
    AF -. orchestration .-> R
    AF -. orchestration .-> ML
```

L'architecture Lambda sépare l'acquisition historique de l'acquisition temps réel. Les deux chemins convergent après la validation dans les couches Bronze, Silver et Gold de Delta Lake. Le suivi technique du streaming est indépendant de l'actualisation de Gold.

| Composant | Technologie |
|---|---|
| Acquisition historique | CSV, PySpark |
| Capture des changements | PostgreSQL 16, Debezium 2.7, Kafka |
| Traitement | Spark 3.5.3, Structured Streaming |
| Lakehouse | Delta Lake 3.2.1 |
| Qualité | Great Expectations 0.18.21 |
| Analytics | Spark SQL |
| Prévision | Spark MLlib |
| Suivi des expérimentations | MLflow 2.17.2 |
| Orchestration | Airflow 2.10.5, FastAPI |
| Restitution métier | Streamlit, Plotly |
| Monitoring | Grafana 11.3.0 |
| Déploiement | Docker Compose, Windows / WSL 2 |

## 2. Installation et démarrage

### Prérequis

- Docker Desktop avec backend WSL 2 et conteneurs Linux
- Git
- Python 3.11 ou supérieur pour la génération des données sur l'hôte
- Configuration recommandée pour la démonstration : 16 Go de RAM, 4 CPU, 20 Go d'espace disque disponible et 8 à 10 Go alloués à Docker si possible
- Connexion Internet pour le premier téléchargement des images et dépendances

### Cloner le dépôt

```powershell
git clone https://github.com/Salmaelmansouuri/EnergiPredict-AI.git
cd EnergiPredict-AI
Copy-Item .env.example .env
```

Configurer les secrets dans `.env` avant l'initialisation des services. Ce fichier doit rester local et ne doit jamais être versionné.

### Générer les données et démarrer les services

```powershell
python -m src.data --mode synthetic
python -m unittest discover -s tests -v
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

Le générateur reproduit le jeu de démonstration à partir d'une graine fixe. Si Python n'est pas disponible sur l'hôte, la génération peut être exécutée dans le worker après construction :

```powershell
docker compose run --rm worker python -m src.data --mode synthetic
```

Le script `start.ps1` fournit également une procédure de démarrage. Les ports de référence sont ceux du tableau des interfaces ci-dessous.

## 3. Démonstration de bout en bout

Créer le topic CDC avant le démarrage du service de streaming :

```powershell
docker compose exec kafka /kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic energy.public.readings --partitions 1 --replication-factor 1
docker compose --profile live up -d stream
docker compose logs -f stream
```

Quitter l'affichage des journaux avec Ctrl+C : le conteneur continue de fonctionner.

Dans Airflow, déclencher le DAG `energipredict_end_to_end`, ou utiliser :

```powershell
docker compose exec airflow airflow dags unpause energipredict_end_to_end
docker compose exec airflow airflow dags trigger energipredict_end_to_end
docker compose exec airflow airflow dags list-runs -d energipredict_end_to_end -o json
```

Le DAG exécute six tâches successives :

| Tâche | Fonction |
|---|---|
| register | Enregistrer le connecteur Debezium |
| batch | Ingestion de l'historique et contrôles qualité |
| replay | Rejouer huit créneaux de mesures |
| wait_live | Attendre les 96 identifiants CDC attendus |
| gold | Réconcilier et calculer les agrégats métier |
| ml | Entraîner les modèles et publier la prévision |

Le premier chargement Spark et l'entraînement peuvent prendre plusieurs minutes. Le service `stream` doit rester actif.

Pour poursuivre le rejeu :

```powershell
docker compose exec worker python -m src.replay --interval 1
```

Le rejeu ignore les identifiants déjà présents. Grafana expose les nouveaux événements reçus. Le DAG `energipredict_refresh` recalcule Gold et les prévisions. Le DAG `energipredict_lambda` permet également un traitement historique et un entraînement sans le profil live.

## 4. Interfaces

| Service | Adresse locale | Fonction |
|---|---|---|
| Airflow | http://127.0.0.1:18080 | Orchestration, état des DAG, journaux |
| Streamlit | http://127.0.0.1:18501 | KPI, prévisions, CDC, catalogue |
| Grafana | http://127.0.0.1:3000 | Monitoring des événements, rejets et latence |
| MLflow | http://127.0.0.1:5000 | Expériences, paramètres et métriques |
| Kafka Connect | http://127.0.0.1:8083/connectors/energy-cdc/status | État du connecteur |
| FastAPI | http://127.0.0.1:8000/docs | API d'orchestration |

Airflow et Grafana utilisent les identifiants configurés dans `.env`. Les opérations internes de l'API nécessitent un jeton.

## 5. Données et qualité

Le scénario local utilise 12 compteurs synthétiques avec une mesure de puissance toutes les 15 minutes.

| Ensemble | Volumétrie |
|---|---:|
| Historique de 45 jours | 51 840 mesures |
| Réservoir de rejeu d'une journée | 1 152 mesures |
| Rejeu de démonstration | 96 événements |

Le jeu de données contient les champs `event_id`, `meter_id`, `event_ts`, `kw` et `dataset`. L'identifiant est calculé par SHA-256 à partir du dataset, du compteur et de l'horodatage.

- **Bronze :** données brutes, provenance et métadonnées Kafka.
- **Silver :** typage, contrôles de complétude, bornes, alignement temporel et déduplication. Great Expectations contrôle les candidats à la publication. Les lignes non conformes sont isolées en quarantaine.
- **Gold :** union des chemins batch et streaming, déduplication déterministe, agrégats horaires et cube jour/compteur.

Le cube Spark SQL utilise `GROUP BY CUBE(day, meter_id), dataset`. Les valeurs NULL des dimensions indiquent les niveaux de totalisation. L'énergie en kWh est calculée à partir de la puissance mesurée au quart d'heure : `kW × 0,25 h`.

### Extension à un jeu de données réel

Le générateur prend également en charge [ElectricityLoadDiagrams20112014 (UCI)](https://archive.ics.uci.edu/dataset/321/electricityloaddiagrams20112014), sous licence CC BY 4.0.

```powershell
python -m src.data --mode uci --meters 12 --start 2013-11-01 --split 2014-01-01 --end 2014-01-03
```

Utiliser `--meters 0` pour tous les compteurs. La conversion complète peut nécessiter plusieurs Go et une machine plus puissante. Le mode UCI n'a pas été exécuté dans la recette locale documentée. Les données réelles ne sont pas distribuées avec le dépôt.

## 6. Machine Learning

Le modèle estime l'énergie totale du réseau à H+1. Le feature engineering repose sur sept variables : énergie courante, retards de 1 h et de 24 h, moyenne sur six heures, sinus et cosinus de l'heure cible et jour de semaine.

Le découpage chronologique utilise environ 70 % des observations pour l'entraînement, 15 % pour la validation et 15 % pour le test. Le choix du modèle repose sur le RMSE de validation.

### Résultats après réconciliation CDC

Résultats observés sur 159 observations horaires de test du jeu synthétique.

| Modèle | MAE (kWh) | RMSE (kWh) | R² |
|---|---:|---:|---:|
| **Gradient Boosted Trees** | **0,3794** | **0,5065** | **0,9971** |
| Random Forest | 0,5787 | 0,7728 | 0,9932 |
| Régression linéaire | 1,2137 | 1,6517 | 0,9688 |
| Persistance (référence) | 3,5731 | 4,3966 | 0,7791 |

Le GBT obtient le RMSE le plus faible, avec une diminution d'environ 88,48 % par rapport à la persistance. MLflow enregistre les expériences, les paramètres et les métriques des modèles.

Ces résultats portent sur un signal synthétique et ne constituent pas une validation de la généralisation à un réseau électrique réel.

## 7. Validation de la chaîne

Recette locale du 17 décembre 2026 (UTC).

| Indicateur | Résultat |
|---|---:|
| Mesures batch acceptées | 51 840 |
| Mesures batch rejetées | 0 |
| Événements CDC reçus et acceptés | 96 |
| Événements CDC rejetés | 0 |
| Compteurs | 12 |
| Pic individuel de puissance | 7,2 kW |
| Prévision H+1 du réseau (15/02/2026, 02:00) | 32,1 kWh |
| Services Docker actifs au contrôle final | 10 |
| Statut du DAG de bout en bout | SUCCESS |
| Durée observée du DAG | environ 6 min 29 s |

La prévision correspond à l'heure métier du jeu de démonstration. Un micro-lot a nécessité 25,234 s pour un intervalle configuré à 10 s.

## 8. Gouvernance et sécurité

Le catalogue de métadonnées PostgreSQL documente les couches, la granularité, la provenance, les responsables et la sensibilité des tables.

- Interfaces exposées sur l'adresse de boucle locale.
- Fichier `.env` exclu du versionnement.
- Jeton requis pour les opérations internes FastAPI.
- Rôle SQL de lecture limité à SELECT.

La recette a confirmé un refus HTTP 403 pour une demande de job sans jeton et le refus des opérations INSERT et DELETE pour le rôle de lecture sur `gold_hourly`.

Les données synthétiques ne contiennent pas de données personnelles réelles. Dans un déploiement utilisant de vrais compteurs, la minimisation, les durées de conservation, les droits d'accès, les bases légales et la protection contre la réidentification indirecte doivent être étudiés.

## 9. Diagnostic et exploitation

```powershell
docker compose logs --tail 100 stream
docker compose logs --tail 100 worker airflow connect
docker compose exec worker python -m src.connector
docker compose exec worker python -m src.pipeline batch
docker compose exec worker python -m src.pipeline gold
docker compose exec worker python -m src.model
docker compose exec postgres psql -U energy -d energy -c "SELECT count(*) FROM live_readings;"
docker compose exec postgres psql -U energy -d energy -c "SELECT * FROM model_metrics;"
```

Les jobs manuels ne doivent pas être exécutés simultanément avec les DAG.

Pour arrêter les services en conservant les volumes :

```powershell
docker compose --profile live down
```

Une réinitialisation complète supprime les données et résultats locaux et nécessite de régénérer les données. Les checkpoints, offsets Kafka et transactions Delta doivent rester cohérents. Ne pas supprimer uniquement les checkpoints.

## 10. Organisation du dépôt

```text
EnergiPredict-AI/
├── airflow/dags/       # DAG d'orchestration
├── data/               # Données générées localement
├── docs/               # Livrables et protocole de recette
├── infra/              # Configuration des services
├── src/                # Ingestion, qualité, analytics et ML
├── tests/              # Tests unitaires
├── warehouse/          # Tables Delta et checkpoints locaux
├── .env.example        # Modèle de configuration
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── start.ps1
```

### Livrables

- [Rapport technique](docs/Rapport_technique_EnergiPredict.pdf)
- [Support de soutenance](docs/Soutenance_EnergiPredict.pptx)
- [Fiche de proposition](docs/Fiche_proposition.pdf)
- [Fiche de contribution](docs/Fiche_contribution.pdf)
- [Protocole de démonstration](docs/DEMO.md)
- [Recette technique](docs/RECETTE.md)

### Répartition des responsabilités

| Membre | Périmètre |
|---|---|
| Malak MOUKHLISS | Ingestion, Lakehouse et qualité |
| Salma EL MANSOURI | Analytics et Machine Learning |
| Youssef KHALAFTOU | Orchestration, visualisation et gouvernance |

## 11. Limites et perspectives

EnergiPredict AI est un prototype conteneurisé exécuté localement. Le volume observé ne constitue pas un benchmark de passage à l'échelle, et le flux CDC simule l'arrivée de mesures à partir d'un rejeu accéléré. Les données réelles, la montée en charge, la haute disponibilité, la réduction de la latence et le durcissement de la sécurité constituent les principales perspectives.

Le passage en production nécessiterait notamment une architecture distribuée, des comptes de service dédiés, TLS, des contrôles d'accès plus fins, une politique de conservation et des procédures de reprise validées.

## Références

- [Apache Spark](https://spark.apache.org/docs/3.5.3/)
- [Delta Lake](https://docs.delta.io/)
- [Debezium](https://debezium.io/documentation/)
- [Apache Kafka](https://kafka.apache.org/documentation/)
- [Great Expectations](https://docs.greatexpectations.io/)
- [Apache Airflow](https://airflow.apache.org/docs/apache-airflow/2.10.5/)
- [MLflow](https://mlflow.org/docs/)
- [Streamlit](https://docs.streamlit.io/)
- [Grafana](https://grafana.com/docs/)
- Trindade, A. (2015). [ElectricityLoadDiagrams20112014](https://doi.org/10.24432/C58C86). UCI Machine Learning Repository.
