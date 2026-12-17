# ⚡ EnergiPredict AI
**Projet 5 · Processus décisionnel Big Data · 5IADO G4**  
Salma EL MANSOURI · Malak MOUKHLISS · Youssef KHALAFTOU

Plateforme Lambda de surveillance et prévision de l'énergie électrique à H+1. Deux chemins batch et CDC, trois couches Delta, contrôles Great Expectations, cube Spark SQL, modèles MLlib suivis par MLflow, Airflow, dashboard Streamlit et Grafana. Le flux est un rejeu accéléré, pas une connexion à des compteurs physiques.

## Démarrage sur Windows (PowerShell)
Prérequis : Docker Desktop avec backend WSL2 et conteneurs Linux, Git et Python 3.11+ (seul le générateur nécessite Python sur l'hôte). Recommandé : 16 Go RAM ou plus, 4 CPU, 20 Go disque libres pour la démo ; 8–10 Go alloués à Docker si possible. Le profil complet est plus lourd ; les performances n'ont pas été mesurées sur votre machine. Les commandes suivantes sont à exécuter dans le dossier contenant `docker-compose.yml`.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
python -m src.data --mode synthetic
python -m unittest discover -s tests -v
docker compose config --quiet
docker compose up -d --build
docker compose ps
```
Les CSV synthétiques sont déjà inclus dans l’archive ; la commande de génération les reproduit à l’identique. Le script `start.ps1` est également fourni : exécuter `powershell -ExecutionPolicy Bypass -File .\start.ps1`, modifier `.env` s’il vient d’être créé, puis relancer le script pour démarrer le profil complet. Remplacez les mots de passe dans `.env` avant le premier démarrage. Ne publiez jamais `.env`. Sur une installation déjà initialisée, ne changez pas seulement `.env` : la rotation des mots de passe doit également être effectuée dans PostgreSQL, Grafana et Airflow, puis propagée aux services concernés. La construction télécharge les images et les dépendances Python/JVM et requiert Internet. Attendre que les services soient accessibles ; consulter `docker compose logs --tail 100 worker airflow connect` en cas d'échec. Si la commande `python` n'est pas disponible, générer via `docker compose run --rm worker python -m src.data --mode synthetic` après construction.

### Démo de bout en bout (recommandée)
```powershell
docker compose exec kafka /kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic energy.public.readings --partitions 1 --replication-factor 1
docker compose --profile live up -d stream
docker compose logs -f stream
```
Quitter l'affichage des logs avec Ctrl+C (le conteneur continue). Ouvrir Airflow http://127.0.0.1:18080 (admin / `AIRFLOW_PASSWORD` dans `.env`). Déclencher **energipredict_end_to_end**. Il enregistre Debezium, charge le batch, rejoue 8 créneaux, vérifie leur arrivée, réconcilie Gold et entraîne les modèles. Il faut laisser le service stream actif. Les tâches peuvent prendre plusieurs minutes selon le PC ; le premier chargement Spark et la journalisation des modèles sont coûteux.

Pour continuer le flux après le DAG, exécuter dans un autre terminal :
```powershell
docker compose exec worker python -m src.replay --interval 1
```
Le replay ignore les identifiants déjà présents. Grafana reflète les nouveaux événements ; déclencher **energipredict_refresh** pour recalculer Gold et les prévisions. Le DAG **energipredict_lambda** permet un premier entraînement historique sans le profil live.

| Interface | Adresse | Fonction |
|---|---|---|
| Airflow | http://127.0.0.1:18080 | DAG, logs, exécution |
| Dashboard | http://127.0.0.1:18501 | KPI, courbes, prévision, catalogue |
| Grafana | http://localhost:3000 | Monitoring CDC, qualité, latence ; admin + mot de passe `.env` |
| MLflow | http://localhost:5000 | Runs, paramètres, MAE/RMSE/R², modèles |
| Kafka Connect | http://localhost:8083/connectors/energy-cdc/status | État du connecteur |
| API | http://localhost:8000/docs | Orchestration interne ; jeton requis pour les jobs |

### Commandes de diagnostic / exécution manuelle
```powershell
docker compose exec worker python -m src.connector
docker compose exec worker python -m src.pipeline batch
docker compose exec worker python -m src.pipeline gold
docker compose exec worker python -m src.model
docker compose exec postgres psql -U energy -d energy -c "SELECT count(*) FROM live_readings;"
docker compose exec postgres psql -U energy -d energy -c "SELECT * FROM model_metrics;"
docker compose logs --tail 100 stream
```
N'exécuter pas les jobs manuels en même temps que les DAG. Pour arrêter sans perte : `docker compose --profile live down`. Pour une réinitialisation **destructive** (données, résultats, offsets, identifiants Airflow/Grafana), `docker compose --profile live down -v`, puis supprimer le contenu de `warehouse/` et régénérer les données. Ne supprimer jamais uniquement le checkpoint : les versions de transaction Delta et les offsets doivent rester cohérents.

## Données réelles UCI
Trindade, A. (2015). ElectricityLoadDiagrams20112014. UCI ML Repository. DOI: https://doi.org/10.24432/C58C86 — CC BY 4.0. https://archive.ics.uci.edu/dataset/321/electricityloaddiagrams20112014
370 clients × 140 256 mesures potentielles = 51 894 720 observations après passage wide→long ; 678,1 Mo décompressés. Puissance moyenne en kW toutes les 15 minutes ; énergie = kW/4. Heure portugaise conventionnelle : certains zéros historiques correspondent à l'absence de contrat ou au changement d'heure. Ils ne sont pas automatiquement des anomalies. Les heures sont conservées comme labels de la série (sans prétendre les convertir en UTC réel).

Démo réelle limitée (12 compteurs, historique nov.–déc. 2013 et rejeu 1–2 janvier 2014) :
```powershell
python -m src.data --mode uci --meters 12 --start 2013-11-01 --split 2014-01-01 --end 2014-01-03
```
Pour tous les compteurs, `--meters 0`; pour l'historique intégral choisir `--start 2011-01-01 --split 2014-01-01 --end 2015-01-02`. La conversion complète peut générer plusieurs Go et nécessiter une machine plus puissante. Pour une archive téléchargée manuellement, extraire le TXT dans `data/LD2011_2014.txt` ou passer `--file <chemin>`. Faire un reset propre entre démonstrations pour éviter de mélanger les runs. Les CSV synthétiques livrés ne sont pas UCI. Les données réelles ne sont pas incluses dans le ZIP.

## Architecture et décisions
- Lambda : batch CSV → bronze_batch → silver_batch ; PostgreSQL → Debezium → Kafka → bronze_stream → silver_stream ; union et déduplication déterministe dans `silver` puis cube/agrégats Gold. Le live n'attend pas Gold pour Grafana.
- Delta Lake sur disque partagé (prototype local) plutôt que MinIO/Hive supplémentaires ; catalogue PostgreSQL consultable depuis Streamlit, pas un catalogue d'entreprise automatisé.
- `event_id` = SHA-256(dataset, compteur, timestamp). Bronze conserve les enveloppes Kafka originales et leurs offsets. Silver contrôle types, nulls, bornes et alignement temporel ; Great Expectations valide les candidats avant publication ; rejet dans quarantine. Flux append-only pour le scénario (les suppressions CDC ne sont pas répercutées).
- Cube `GROUP BY CUBE(day,meter_id),dataset`. Rollups : `NULL` indique un total. Gold → PostgreSQL de service pour les visualisations. L'actualisation Gold est déclenchée par DAG, pas chaque microbatch.
- MLlib : énergie totale horaire H+1, heures complètes uniquement, 7 variables disponibles à t, 70/15/15 chronologique. Persistance, régression linéaire, Random Forest, GBT. Choix sur RMSE validation, test tenu à l'écart. Pas de scores ML inventés : les résultats réels sont écrits par `src.model` dans MLflow, Delta et PostgreSQL.
- Sécurité : ports liés au loopback, lecteur SQL limité à SELECT, token API, secrets `.env`. PostgreSQL source utilise un compte administrateur local pour simplifier le POC ; production requiert comptes dédiés CDC/ETL, TLS, RBAC et audit. Les identifiants techniques et profils de consommation peuvent être des données personnelles indirectes : minimisation, accès restreint, rétention à définir et agrégats privilégiés. Ne pas exposer publiquement les interfaces non authentifiées.

## Recette locale du 17 décembre 2026 (UTC)

Le DAG `energipredict_lambda` a terminé avec succès à 21:36:37 UTC. Le DAG `energipredict_end_to_end` (`manual__2026-12-17T23:09:33+00:00`) a terminé en `success` à 23:16:04 UTC, après environ 6 min 29 s. Les 10 services Docker étaient actifs lors du contrôle final. Les résultats proviennent d'une exécution locale sur données synthétiques, pas de compteurs physiques.

| Indicateur | Résultat observé |
|---|---:|
| Mesures batch acceptées | 51 840 |
| Mesures batch rejetées | 0 |
| Événements CDC reçus / acceptés (démo 8 créneaux) | 96 / 96 |
| Événements CDC rejetés | 0 |
| Compteurs simulés | 12 |
| Pic de puissance individuel | 7,2 kW |
| Prévision réseau H+1 (cible 15/02/2026, 02:00) | 32,1 kWh |

Résultats affichés après le rejeu, sur 159 observations horaires de test :

| Modèle | MAE (kWh) | RMSE (kWh) | R² |
|---|---:|---:|---:|
| GBT | 0,3794 | 0,5065 | 0,9971 |
| Random Forest | 0,5787 | 0,7728 | 0,9932 |
| Régression linéaire | 1,2137 | 1,6517 | 0,9688 |
| Persistance | 3,5731 | 4,3966 | 0,7791 |

GBT présente le plus faible RMSE (réduction d'environ 88,48 % par rapport à la persistance). Les résultats antérieurs au rejeu diffèrent légèrement. R² mesure la variance expliquée, non un taux de prédictions exactes. Les résultats ne prouvent pas une généralisation à des données réelles.

### Corrections appliquées sur le poste de démonstration

- Ports hôtes Airflow et Streamlit : `18080` et `18501` (ports internes inchangés : `8080`, `8501`).
- Création explicite du topic `energy.public.readings` avant le démarrage du stream.
- MLflow 2.17.2 : SQLAlchemy fixé à `2.0.36` et import `mlflow.store.db.utils` contrôlé pendant la construction.
- Delta Lake 3.2.1 : ajout du JAR `delta-storage-3.2.1.jar` dans `pyspark/jars`.

Vérifier que ces corrections sont présentes dans le `Dockerfile` et `docker-compose.yml` locaux avant publication. Ce README ne modifie pas l'infrastructure. Le script de démarrage original peut encore afficher les anciens ports.

### Limites de la démonstration

Le flux est un rejeu accéléré de données synthétiques. Un micro-lot a nécessité 25,234 s pour un intervalle configuré de 10 s ; la faible latence n'est donc pas garantie. Le volume de démonstration reste modeste et ne constitue pas un benchmark de scalabilité. Airflow utilise SQLite et SequentialExecutor en local. Kafka fonctionne sans TLS et plusieurs services internes utilisent des comptes privilégiés ; aucun déploiement de production ni conformité RGPD juridique complète n'est revendiqué. Les mesures synthétiques ne contiennent pas de personnes réelles ; des données de compteurs réels pourraient toutefois permettre une identification indirecte et exigeraient une politique de conservation et des protections adaptées. La sécurité doit faire l'objet d'une recette avant la remise.

## GitHub
```powershell
git init
git add .
git diff --cached --name-only
# Vérifier que .env, les sauvegardes *.bak, données et fichiers warehouse sont absents.
git commit -m "Initial EnergiPredict AI platform"
git branch -M main
git remote add origin https://github.com/VOTRE_COMPTE/EnergiPredict-AI.git
git push -u origin main
```
Créer d'abord un dépôt GitHub vide (privé conseillé). Ajouter `*.bak` à `.gitignore` avant de préparer le commit ; exclure également les archives et journaux locaux si nécessaire. Ne pas committer les gros fichiers de données, le warehouse ou les secrets. Le générateur reproduit le dataset de démo.

## Livrables et validation
`docs/` contient proposition, rapport, soutenance, contribution et protocole de recette. `docs/local-tests.txt` contient la trace des 4 tests unitaires réellement exécutés ; `docs/demo-stats.json` les statistiques réellement calculées du CSV de démonstration. Syntaxe Python et structures YAML/JSON contrôlées. La recette locale a depuis été effectuée sur le poste de démonstration (voir résultats ci-dessus). Les captures et résultats doivent encore être intégrés dans le rapport final. Aucune validation du sujet par l'enseignant n'est présumée. Les rôles sont proposés, à confirmer et à compléter avec les contributions réelles.
