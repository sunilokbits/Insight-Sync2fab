param(
    [int]$Port = 8013
)

# Stops the backend started by _start_backend.ps1 on the given port.
# The venv's python.exe is a launcher that runs the real interpreter as a
# child process, so both are matched by their uvicorn command line and
# stopped together; stopping only the launcher can leave the server running.
$pattern = "uvicorn\s+app\.main:app\b.*--port\s+$Port(?!\d)"
$procs = @(Get-CimInstance Win32_Process -Filter "Name = 'python.exe'" |
    Where-Object { $_.CommandLine -match $pattern })

if ($procs.Count -eq 0) {
    Write-Output "No backend running on port $Port."
    exit 0
}

foreach ($p in $procs) {
    Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
    Write-Output "Stopped PID $($p.ProcessId)"
}

# Confirm the port was released.
for ($i = 0; $i -lt 10; $i++) {
    if (-not (Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue)) {
        Write-Output "Backend on port $Port stopped."
        exit 0
    }
    Start-Sleep -Milliseconds 500
}
Write-Error "Port $Port is still in use by another process."
exit 1
