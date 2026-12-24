# HealthRisk Analytics — Lanceur automatique sur ton PC (Python + Java déjà installés)
# Utilise les fichiers CDC BRFSS 2023 déjà présents dans data/raw/ (--skip-download).

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "  HEALTHRISK ANALYTICS — LANCEMENT SUR TON PC (KAWTAR)" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

# 1. Détection de Python
$pythonCmd = $null
if (Get-Command py -ErrorAction SilentlyContinue) {
    $pythonCmd = "py"
    Write-Host "[OK] Lanceur py détecté : $(py --version)" -ForegroundColor Green
} elseif (Get-Command python -ErrorAction SilentlyContinue) {
    $pythonCmd = "python"
    Write-Host "[OK] Python détecté : $(python --version)" -ForegroundColor Green
} else {
    Write-Host "[ERREUR] Python introuvable dans le PATH." -ForegroundColor Red
    exit 1
}

# 2. Vérification de Java
if (Get-Command java -ErrorAction SilentlyContinue) {
    Write-Host "[OK] Java détecté." -ForegroundColor Green
} else {
    Write-Host "[WARN] Java non trouvé dans le PATH. Vérifie JAVA_HOME pour PySpark." -ForegroundColor Yellow
}

# 3. Environnement virtuel .venv
if (-not (Test-Path ".\.venv\Scripts\python.exe")) {
    Write-Host "`n[1/4] Création de l'environnement virtuel .venv..." -ForegroundColor Yellow
    if ($pythonCmd -eq "py") {
        & py -m venv .venv
    } else {
        & python -m venv .venv
    }
}

$venvPython = ".\.venv\Scripts\python.exe"
$venvStreamlit = ".\.venv\Scripts\streamlit.exe"
$venvPytest = ".\.venv\Scripts\pytest.exe"

# 4. Installation des dépendances
Write-Host "`n[2/4] Installation des dépendances (requirements.txt)..." -ForegroundColor Yellow
& $venvPython -m pip install --upgrade pip
& $venvPython -m pip install -r requirements.txt

# 5. Tests unitaires
Write-Host "`n[3/4] Exécution des tests unitaires (pytest)..." -ForegroundColor Yellow
& $venvPytest -v

# 6. Pipeline complet Spark (données locales déjà téléchargées !)
Write-Host "`n[4/4] Exécution du pipeline Spark complet (BRFSS 2023 local)..." -ForegroundColor Yellow
& $venvPython run_pipeline.py --skip-download

Write-Host "`n============================================================" -ForegroundColor Green
Write-Host "  SUCCÈS ! Lancement du tableau de bord Streamlit..." -ForegroundColor Green
Write-Host "============================================================" -ForegroundColor Green
& $venvStreamlit run dashboard/app.py
