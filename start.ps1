$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
if (-not (Test-Path '.env')) { Copy-Item '.env.example' '.env'; Write-Host 'Fichier .env créé. Modifiez les mots de passe avant le premier lancement.'; exit 0 }
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { throw 'Installer Docker Desktop et lancer Docker.' }
docker info --format '{{.ServerVersion}}'
if ($LASTEXITCODE -ne 0) { throw 'Docker Desktop doit être démarré en mode conteneurs Linux.' }
if (-not (Test-Path 'data/historical.csv')) {
    python -m src.data --mode synthetic
    if ($LASTEXITCODE -ne 0) { throw 'Génération des données échouée.' }
}
docker compose config --quiet
if ($LASTEXITCODE -ne 0) { throw 'Configuration Compose invalide.' }
docker compose --profile live up -d --build
if ($LASTEXITCODE -ne 0) { throw 'Démarrage échoué. Consulter docker compose logs.' }
docker compose ps
Write-Host 'Airflow : http://localhost:8080 — déclencher energipredict_end_to_end après démarrage des services.'
Write-Host 'Dashboard : http://localhost:8501 | Grafana : http://localhost:3000 | MLflow : http://localhost:5000'
