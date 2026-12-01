$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    docker compose config --quiet
    if ($LASTEXITCODE -ne 0) { throw 'Configuration Docker Compose invalide.' }

    $images = docker compose config --images | Sort-Object -Unique
    if ($LASTEXITCODE -ne 0) { throw 'Impossible de lire la liste des images.' }
    foreach ($image in $images) {
        docker image inspect $image --format '{{.Id}}' | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Image locale manquante: $image" }
    }

    $config = Get-Content -Raw infrastructure/config/spark-defaults.conf
    foreach ($jar in [regex]::Matches($config, 'local:/opt/spark/extra-jars/([^,\s]+)')) {
        $file = Join-Path 'tmp/spark-jars' $jar.Groups[1].Value
        if (-not (Test-Path -LiteralPath $file -PathType Leaf)) { throw "JAR local manquant: $file" }
    }
    foreach ($file in 'data/raw/hcp/i_i4166_data.xlsx', 'data/raw/hcp/i_i4166_metadata.xlsx') {
        if (-not (Test-Path -LiteralPath $file -PathType Leaf)) { throw "Classeur manquant: $file" }
    }
    Write-Output 'Compose, images en cache, JAR Spark et classeurs HCP disponibles.'
} finally {
    Pop-Location
}
