# Recette d'intégration (à réaliser sur la machine du groupe)

| ID | Vérification | Résultat attendu | Preuve à collecter | Statut |
|---|---|---|---|---|
| T01 | `docker compose config --quiet` et `docker compose ps` | Configuration valide et services démarrés | Capture terminal | À exécuter |
| T02 | `python -m unittest discover -s tests -v` | 4 tests réussis | local-tests.txt | Réussi en environnement de génération |
| T03 | État Connect `/connectors/energy-cdc/status` | Connector et task RUNNING | Capture JSON | À exécuter |
| T04 | DAG end_to_end | register→batch→replay→wait_live→gold→ml en vert | Capture DAG | À exécuter |
| T05 | `SELECT count(*) FROM live_readings;` | 96 après 8 slots x 12 compteurs (base neuve, mode synthétique) | Terminal | À exécuter |
| T06 | Rejouer les mêmes 8 slots | Pas de doublon dans live ni Silver | Comptage avant/après | À exécuter |
| T07 | Injecter une puissance négative avec un nouvel event_id dans `readings` | Bronze conservé, rejet/quarantine, pas de live | Grafana / logs | À exécuter |
| T08 | Gold après refresh | Total batch + flux valides ; pas de double comptage | SQL + Delta | À exécuter |
| T09 | MLflow | 4 runs : baseline + 3 modèles, validation RMSE et test MAE/RMSE/R² | Capture UI, valeurs réelles | À exécuter |
| T10 | Streamlit | KPI, filtres, courbe, forecast et catalogue | Capture UI | À exécuter |
| T11 | Grafana | Microbatch, rejet, lag et actualisation | Capture UI pendant replay | À exécuter |
| T12 | Redémarrer stream sans supprimer checkpoint | Reprise, pas de double comptage | Logs et comptages | À exécuter |
| T13 | Connexion energy_reader puis INSERT | Refus par PostgreSQL | Terminal | À exécuter |

Injection de test (uniquement jeu de démo) :
```powershell
docker compose exec postgres psql -U energy -d energy -c "INSERT INTO readings VALUES ('quality-test-negative','MT001','2026-02-15 23:45:00',-1,'synthetic') ON CONFLICT DO NOTHING;"
```
Ne pas supprimer les offsets ou les tables pendant la recette. Pour rejouer tout à zéro, suivre la procédure destructive du README.

## Captures à intégrer au rapport avant remise
1. Docker ps, 2. Connect RUNNING, 3. DAG vert, 4. Delta Bronze/Silver/Gold et contrôles qualité, 5. MLflow runs et scores réels, 6. dashboard Streamlit, 7. Grafana en cours de rejeu, 8. test lecture seule et absence de doublon.
