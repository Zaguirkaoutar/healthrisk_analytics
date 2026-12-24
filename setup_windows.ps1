# HealthRisk Analytics — Script d'installation Windows (Partie Kawtar)
# Installe Python 3.11 + Eclipse Temurin JDK 17 (requis par PySpark 3.5),
# crée un environnement virtuel .venv et installe toutes les dépendances.

Write-Host "=== HealthRisk Analytics : Préparation de l'environnement Windows ===" -ForegroundColor Cyan

# 1. Vérifier / Installer Python 3.11 et Java JDK 17 via winget
if (-not (Get-Command py -ErrorAction SilentlyContinue)) {
    Write-Host "[1/4] Installation de Python 3.11 via winget..." -ForegroundColor Yellow
    winget install --id Python.Python.3.11 -e --accept-source-agreements --accept-package-agreements
} else {
    Write-Host "[1/4] Python déjà détecté." -ForegroundColor Green
}

if (-not (Get-Command java -ErrorAction SilentlyContinue)) {
    Write-Host "[2/4] Installation d'Eclipse Temurin JDK 17 (requis pour Apache Spark)..." -ForegroundColor Yellow
    winget install --id EclipseAdoptium.Temurin.17.JDK -e --accept-source-agreements --accept-package-agreements
} else {
    Write-Host "[2/4] Java déjà détecté." -ForegroundColor Green
}

Write-Host "`n[INFO] Si Python ou Java viennent d'être installés, FERMEZ puis ROUVREZ PowerShell" -ForegroundColor Yellow
Write-Host "       afin que le PATH et JAVA_HOME soient pris en compte, puis exécutez :" -ForegroundColor Yellow
Write-Host "         py -3.11 -m venv .venv"
Write-Host "         .\.venv\Scripts\Activate.ps1"
Write-Host "         python -m pip install --upgrade pip"
Write-Host "         pip install -r requirements.txt"
Write-Host "         python run_pipeline.py --with-codebook"
Write-Host "         streamlit run dashboard/app.py"
