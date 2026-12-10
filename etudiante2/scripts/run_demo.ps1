# Demo complete en local (PowerShell), depuis la racine du projet :
#   .\scripts\run_demo.ps1
# Prerequis : venv actif (Python 3.11 ou 3.12), Java, C:\hadoop\bin\winutils.exe, data\ml-latest-small\*.csv
$env:STORAGE_MODE = "local"

$steps = @(
  "spark/01_silver_movies.py",
  "spark/02_silver_ratings.py",
  "spark/03_upsert_demo.py",
  "spark/04_incremental_timetravel.py",
  "spark/06_compaction.py",
  "spark/07_als_reco_gold.py",
  "spark/05_gold_tables.py",
  "spark/08_quality_checks.py"
)
foreach ($s in $steps) {
  Write-Host "=== $s" -ForegroundColor Cyan
  python $s
  if ($LASTEXITCODE -ne 0) {
    Write-Host "ECHEC a l'etape $s (code $LASTEXITCODE)" -ForegroundColor Red
    exit 1
  }
}
Write-Host "Demo terminee. Tables Hudi dans .\lakehouse" -ForegroundColor Green
