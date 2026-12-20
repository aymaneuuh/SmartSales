[CmdletBinding()]
param(
    [ValidateRange(1, 1000000)][int]$MaxEvents = 50,
    [ValidateRange(0, 60000)][int]$IntervalMilliseconds = 100
)

$ErrorActionPreference = 'Stop'
$dataDirectory = Join-Path (Split-Path -Parent $PSScriptRoot) 'data'
$sourcePath = Join-Path $dataDirectory 'stream-source.jsonl'
$inboxPath = Join-Path $dataDirectory 'sales-inbox.jsonl'
$encoding = [Text.UTF8Encoding]::new($false, $true)
$source = [IO.StreamReader]::new($sourcePath, $encoding)
$published = 0
$previous = 0

try {
    $inbox = [IO.File]::Open($inboxPath, [IO.FileMode]::Open, [IO.FileAccess]::ReadWrite, [IO.FileShare]::Read)
    try {
        if ($inbox.Length -gt 0) {
            $inbox.Position = $inbox.Length - 1
            if ($inbox.ReadByte() -ne 10) {
                throw 'Le fichier de rejeu se termine par une ligne incomplète.'
            }
            $inbox.Position = 0
        }

        $existing = [IO.StreamReader]::new($inbox, $encoding, $false, 65536, $true)
        try {
            while ($null -ne ($previousLine = $existing.ReadLine())) {
                if (-not [string]::Equals($previousLine, $source.ReadLine(), [StringComparison]::Ordinal)) {
                    throw 'Le fichier déjà publié ne correspond pas aux données préparées.'
                }
                $previous++
            }
        } finally {
            $existing.Dispose()
        }

        $inbox.Position = $inbox.Length
        $writer = [IO.StreamWriter]::new($inbox, $encoding, 65536, $true)
        $writer.NewLine = "`n"
        try {
            while ($published -lt $MaxEvents -and $null -ne ($line = $source.ReadLine())) {
                $writer.WriteLine($line)
                $writer.Flush()
                $published++
                if ($IntervalMilliseconds -gt 0) {
                    Start-Sleep -Milliseconds $IntervalMilliseconds
                }
            }
        } finally {
            $writer.Dispose()
        }
    } finally {
        $inbox.Dispose()
    }
} finally {
    $source.Dispose()
}

[pscustomobject]@{ Ajoutes = $published; TotalDansLeFichier = $previous + $published }
