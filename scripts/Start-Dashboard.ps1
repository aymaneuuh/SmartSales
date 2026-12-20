#Requires -Version 5.1
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$envFile = Join-Path $projectRoot 'data/dashboard.env'

function Invoke-ProjectCompose {
    param([string[]]$ComposeArguments)

    & docker compose --env-file $envFile @ComposeArguments
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose a retourne une erreur pour $($ComposeArguments -join ' ')."
    }
}

Push-Location -LiteralPath $projectRoot
try {
    if (!(Test-Path -LiteralPath $envFile)) {
        $keys = @('DB_PASSWORD', 'READER_PASSWORD', 'SECRET_KEY', 'ADMIN_PASSWORD')
        $random = [Security.Cryptography.RandomNumberGenerator]::Create()
        try {
            $bytes = [byte[]]::new(24)
            $configuration = foreach ($key in $keys) {
                $random.GetBytes($bytes)
                $secret = [BitConverter]::ToString($bytes).Replace('-', '').ToLowerInvariant()
                "SMARTSALES_BI_${key}=$secret"
            }
        } finally {
            $random.Dispose()
        }
        Set-Content -LiteralPath $envFile -Value $configuration -Encoding Ascii
    }

    Invoke-ProjectCompose @('up', '-d', '--wait', 'bi-postgres')
    Invoke-ProjectCompose @('run', '--rm', '--no-deps', 'bi-publish')
    Invoke-ProjectCompose @('run', '--build', '--rm', '--no-deps', 'superset-init')
    Invoke-ProjectCompose @('up', '-d', '--no-build', '--no-deps', '--wait', 'superset')

    Write-Host 'Ventes     http://localhost:8088/superset/dashboard/smartsales-ventes/'
    Write-Host 'Previsions http://localhost:8088/superset/dashboard/smartsales-previsions/'
    Write-Host 'Utilisateur admin. Mot de passe SMARTSALES_BI_ADMIN_PASSWORD dans data/dashboard.env.'
} finally {
    Pop-Location
}
