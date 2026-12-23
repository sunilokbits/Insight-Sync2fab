param(
    [int]$Port = 8013
)

# Resolve paths relative to this script so it works wherever the repo lives.
$backend = $PSScriptRoot

# Prefer .venv (self-contained). .venv312 is only a fallback: it loads
# packages from other projects' environments via _borrowed.pth.
$python = $null
foreach ($venv in '.venv', '.venv312') {
    $candidate = Join-Path $backend "$venv\Scripts\python.exe"
    if (Test-Path $candidate) {
        & $candidate -c "import uvicorn" 2>$null
        if ($LASTEXITCODE -eq 0) { $python = $candidate; break }
    }
}
if (-not $python) {
    Write-Error "No working virtualenv with uvicorn found in $backend (.venv312 or .venv)."
    exit 1
}

$proc = Start-Process -FilePath $python `
    -ArgumentList '-u', '-m', 'uvicorn', 'app.main:app', '--host', '127.0.0.1', '--port', "$Port" `
    -WorkingDirectory $backend `
    -WindowStyle Hidden `
    -RedirectStandardOutput (Join-Path $backend 'uvicorn_local.log') `
    -RedirectStandardError (Join-Path $backend 'uvicorn_local.err.log') `
    -PassThru

Write-Output "Started backend (PID $($proc.Id)) at http://127.0.0.1:$Port using $python"
