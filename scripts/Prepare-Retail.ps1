[CmdletBinding()]
param(
    [string]$ArchivePath,
    [datetime]$StreamFrom = [datetime]::new(2011, 12, 1)
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$dataDirectory = Join-Path $projectRoot 'data'
New-Item -ItemType Directory -Path $dataDirectory -Force | Out-Null

if (-not $ArchivePath) {
    $downloadedArchive = Join-Path $env:USERPROFILE 'Downloads/online+retail.zip'
    if (Test-Path -LiteralPath $downloadedArchive -PathType Leaf) {
        $ArchivePath = $downloadedArchive
    } else {
        $ArchivePath = Join-Path $dataDirectory 'online+retail.zip'
        if (-not (Test-Path -LiteralPath $ArchivePath -PathType Leaf)) {
            $temporaryDownload = "$ArchivePath.$([guid]::NewGuid()).tmp"
            try {
                Invoke-WebRequest -Uri 'https://archive.ics.uci.edu/static/public/352/online+retail.zip' -OutFile $temporaryDownload
                [IO.File]::Move($temporaryDownload, $ArchivePath)
            } finally {
                if ([IO.File]::Exists($temporaryDownload)) {
                    [IO.File]::Delete($temporaryDownload)
                }
            }
        }
    }
}
$ArchivePath = (Resolve-Path -LiteralPath $ArchivePath).Path

$staging = Join-Path $dataDirectory ([guid]::NewGuid().ToString())
New-Item -ItemType Directory -Path $staging | Out-Null
$cleanup = @('retail.xlsx', 'history.jsonl', 'stream-source.jsonl')
try {
    if (-not ('SmartSalesRetail' -as [type])) {
        Add-Type -Path (Join-Path $PSScriptRoot 'SmartSalesRetail.cs')
    }

    $workbookPath = Join-Path $staging 'retail.xlsx'
    $counts = [SmartSalesRetail]::Export($ArchivePath, $workbookPath, $staging, $StreamFrom)
    if ($counts[0] -eq 0 -or $counts[1] -eq 0) {
        throw 'La date de séparation doit laisser des transactions dans les deux fichiers.'
    }

    foreach ($name in @('history.jsonl', 'stream-source.jsonl')) {
        [IO.File]::Move((Join-Path $staging $name), (Join-Path $dataDirectory $name), $true)
    }
    $inbox = [IO.File]::Open((Join-Path $dataDirectory 'sales-inbox.jsonl'), [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::Read, [IO.FileShare]::ReadWrite)
    $inbox.Dispose()

    [pscustomobject]@{ Historique = $counts[0]; Rejeu = $counts[1]; Total = $counts[0] + $counts[1] }
} finally {
    foreach ($name in $cleanup) {
        [IO.File]::Delete((Join-Path $staging $name))
    }
    [IO.Directory]::Delete($staging)
}
