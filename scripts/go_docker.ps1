# Usage: .\start.ps1 [-Service <compose-service>]
[CmdletBinding()]
param([string]$Service = '')

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
function Show-FlightLakeDiagnostics {
    docker compose ps -a $Service
    docker compose logs --tail 60 $Service
}

Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    if (!(Test-Path .env.docker) -and (Test-Path .env.example)) {
        Write-Warning 'If Compose requires .env.docker, copy .env.example and configure it first.'
    }
    docker info | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Start the Docker engine first.' }
    docker compose config --quiet
    if ($LASTEXITCODE -ne 0) { throw 'Compose configuration validation failed.' }
    $services = @(docker compose config --services)
    if ($LASTEXITCODE -ne 0) { throw 'Could not list Compose services.' }
    if (!$Service -and $services.Count -eq 1) { $Service = $services[0] }
    if ($Service -notmatch '^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$' -or $services -cnotcontains $Service) {
        throw "Specify -Service with one of these names: $($services -join ', ')"
    }

    Write-Host "[1/3] Building $Service (builder and runtime)"
    docker compose build $Service
    if ($LASTEXITCODE -ne 0) { throw 'Build failed. Startup skipped.' }

    Write-Host "[2/3] Starting $Service"
    docker compose up -d --no-build $Service
    if ($LASTEXITCODE -ne 0) {
        Show-FlightLakeDiagnostics
        throw 'Compose startup failed.'
    }

    Write-Host '[3/3] Checking Flight SQL and catalog discovery'
    foreach ($attempt in 1..3) {
        docker compose exec -T $Service python check_flight.py
        if ($LASTEXITCODE -eq 0) {
            Write-Host "Ready. Follow logs with: docker compose logs -f $Service"
            return
        }
        if ($attempt -lt 3) { Start-Sleep -Seconds 3 }
    }
    Show-FlightLakeDiagnostics
    throw 'Flight check failed after three attempts.'
}
finally {
    Pop-Location
}
