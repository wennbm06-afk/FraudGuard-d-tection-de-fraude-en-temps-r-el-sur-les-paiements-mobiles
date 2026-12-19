<#
.SYNOPSIS
  FraudGuard : équivalent Windows (PowerShell) du Makefile.
.EXAMPLE
  .\tasks.ps1 setup
  .\tasks.ps1 test
  .\tasks.ps1 up-core
#>
param(
    [Parameter(Position = 0)]
    [ValidateSet('help', 'setup', 'env', 'up-core', 'up-ui', 'check', 'up-ml', 'up-orch', 'up-viz', 'up-gov',
                 'up-app', 'api', 'mlflow-local', 'speed', 'expo', 'vapid-key', 'down', 'ps', 'test', 'lint', 'format', 'clean')]
    [string]$Task = 'help'
)

$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot

$Venv = Join-Path $PSScriptRoot '.venv'
$Bin = Join-Path $Venv 'Scripts'
$Py = Join-Path $Bin 'python.exe'
$Compose = @('compose', '--env-file', '.env')
$AllProfiles = @('--profile', 'core', '--profile', 'ui', '--profile', 'ml', '--profile', 'orchestration',
                 '--profile', 'viz', '--profile', 'gov', '--profile', 'app')

function Initialize-JavaHome {
    # Spark 3.5 exige Java 17 : on cherche un JDK 17 si JAVA_HOME ne pointe pas déjà dessus.
    if ($env:JAVA_HOME -and (Test-Path (Join-Path $env:JAVA_HOME 'bin\java.exe')) -and $env:JAVA_HOME -match '17') { return }
    # Ordre : JDK local au projet (tools\jdk-17, sans droits admin), puis JDK installés.
    $roots = @((Join-Path $PSScriptRoot 'tools'), 'C:\Program Files\Eclipse Adoptium', 'C:\Program Files\Java')
    $jdk = Get-ChildItem $roots -Directory -ErrorAction SilentlyContinue |
        Where-Object Name -like 'jdk-17*' | Sort-Object Name -Descending | Select-Object -First 1
    if (-not $jdk) { throw 'JDK 17 introuvable : winget install EclipseAdoptium.Temurin.17.JDK' }
    $env:JAVA_HOME = $jdk.FullName
    $env:PATH = "$($jdk.FullName)\bin;$env:PATH"
}

function Initialize-Hadoop {
    # Spark sous Windows a besoin de winutils.exe / hadoop.dll (HADOOP_HOME) pour écrire sur disque.
    $hadoop = Join-Path $PSScriptRoot 'tools\hadoop'
    if (Test-Path (Join-Path $hadoop 'bin\winutils.exe')) {
        $env:HADOOP_HOME = $hadoop
        $env:PATH = "$hadoop\bin;$env:PATH"
    }
}

function Initialize-SparkEnv {
    Initialize-JavaHome
    Initialize-Hadoop
    # Java utilise le magasin de certificats Windows (téléchargement des jars Maven derrière un proxy/antivirus)
    $env:JDK_JAVA_OPTIONS = '-Djavax.net.ssl.trustStoreType=Windows-ROOT'
    $env:PYSPARK_PYTHON = $Py
    $env:PYSPARK_DRIVER_PYTHON = $Py
}

function Invoke-Native {
    param([string]$Exe, [string[]]$Arguments)
    & $Exe @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Échec : $Exe $($Arguments -join ' ')" }
}

function New-EnvFile {
    if (-not (Test-Path '.env')) {
        Copy-Item '.env.example' '.env'
        Write-Host '.env créé : pensez à changer PII_SALT'
    }
}

switch ($Task) {
    'help' {
        Get-Help $PSCommandPath -Examples
        Write-Host 'Tâches : setup env up-core up-ui check up-ml up-orch up-viz up-gov up-app api mlflow-local speed expo vapid-key down ps test lint format clean'
    }
    'setup' {
        New-EnvFile
        Invoke-Native 'py' @('-3.11', '-m', 'venv', $Venv)
        # truststore : utilise le magasin de certificats Windows (antivirus/proxy qui inspecte le HTTPS)
        $pipOpts = @('--use-feature=truststore', '--timeout', '120', '--retries', '10')
        Invoke-Native $Py (@('-m', 'pip', 'install', '--upgrade', 'pip') + $pipOpts)
        Invoke-Native $Py (@('-m', 'pip', 'install', '-e', '.[dev]') + $pipOpts)
    }
    'env' { New-EnvFile }
    'up-core' { New-EnvFile; Invoke-Native 'docker' ($Compose + @('--profile', 'core', 'up', '-d')) }
    'up-ui' { New-EnvFile; Invoke-Native 'docker' ($Compose + @('--profile', 'core', '--profile', 'ui', 'up', '-d')) }
    'check' {
        # Git Bash (et non le bash de WSL) pour exécuter le script de vérification
        $gitBash = Join-Path (Split-Path (Split-Path (Get-Command git).Source)) 'bin\bash.exe'
        Invoke-Native $gitBash @('scripts/check_infra.sh')
    }
    'up-ml' { New-EnvFile; Invoke-Native 'docker' ($Compose + @('--profile', 'core', '--profile', 'ml', 'up', '-d')) }
    'up-orch' { New-EnvFile; Invoke-Native 'docker' ($Compose + @('--profile', 'core', '--profile', 'orchestration', 'up', '-d')) }
    'up-viz' { New-EnvFile; Invoke-Native 'docker' ($Compose + @('--profile', 'core', '--profile', 'viz', 'up', '-d')) }
    'up-gov' { New-EnvFile; Invoke-Native 'docker' ($Compose + @('--profile', 'gov', 'up', '-d')) }
    'up-app' { New-EnvFile; Invoke-Native 'docker' ($Compose + @('--profile', 'core', '--profile', 'app', 'up', '-d')) }
    'api' { Invoke-Native $Py @('-m', 'fraudguard.api', '--host', '0.0.0.0') }  # http://localhost:8070
    'mlflow-local' { Invoke-Native $Py @('scripts/mlflow_local.py') }  # MLflow sur l'hôte (repli du conteneur)
    'speed' { Initialize-SparkEnv; Invoke-Native $Py @('-m', 'fraudguard.speed.score_stream') }  # scoring temps réel
    'expo' { Push-Location mobile; try { Invoke-Native 'npx' @('expo', 'start', '--lan') } finally { Pop-Location } }
    'vapid-key' { Invoke-Native $Py @('-m', 'fraudguard.api.services.push') }  # clé des notifications push
    'down' { Invoke-Native 'docker' ($Compose + $AllProfiles + @('down')) }
    'ps' { Invoke-Native 'docker' ($Compose + @('ps')) }
    'test' { Initialize-SparkEnv; Invoke-Native $Py @('-m', 'pytest') }
    'lint' {
        Invoke-Native $Py @('-m', 'ruff', 'check', 'src', 'tests', 'dags')
        Invoke-Native $Py @('-m', 'ruff', 'format', '--check', 'src', 'tests', 'dags')
    }
    'format' {
        Invoke-Native $Py @('-m', 'ruff', 'check', '--fix', 'src', 'tests', 'dags')
        Invoke-Native $Py @('-m', 'ruff', 'format', 'src', 'tests', 'dags')
    }
    'clean' {
        Remove-Item -Recurse -Force -ErrorAction SilentlyContinue .pytest_cache, .ruff_cache, spark-warehouse, metastore_db, derby.log
        Get-ChildItem -Recurse -Directory -Filter __pycache__ | Remove-Item -Recurse -Force
    }
}
