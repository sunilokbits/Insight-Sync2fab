<#
Sets the app's admin sign-in (ADMIN_EMAIL / ADMIN_DISPLAY_NAME / ADMIN_PASSWORD_HASH)
on the Azure web app. The password is typed here, hashed locally (PBKDF2), and only
the hash is sent to Azure. Requires Az.Accounts and Connect-AzAccount.

  .\deploy\set_azure_admin.ps1
#>
param(
    [string]$WebApp         = 'Insight-Sync2fab',
    [string]$SubscriptionId = '',   # default: the current Az context's subscription
    [string]$ResourceGroup  = ''    # default: found by looking the web app up by name
)
$ErrorActionPreference = 'Stop'
if (-not $SubscriptionId) { $SubscriptionId = (Get-AzContext).Subscription.Id }
if (-not $SubscriptionId) { throw 'Run Connect-AzAccount first.' }
if (-not $ResourceGroup) {
    $sites = ((Invoke-AzRestMethod -Path "/subscriptions/$SubscriptionId/providers/Microsoft.Web/sites?api-version=2023-12-01").Content | ConvertFrom-Json).value
    $site  = $sites | Where-Object { $_.name -eq $WebApp } | Select-Object -First 1
    if (-not $site) { throw "Web app '$WebApp' not found in subscription $SubscriptionId." }
    $ResourceGroup = ($site.id -split '/')[4]
}
$root   = Split-Path $PSScriptRoot -Parent
$python = Join-Path $root 'backend\.venv\Scripts\python.exe'
if (-not (Test-Path $python)) { $python = Join-Path $root 'backend\.venv312\Scripts\python.exe' }

$email = (Read-Host 'Admin email').Trim().ToLower()
$name  = Read-Host 'Display name (Enter for "Administrator")'
if (-not $name) { $name = 'Administrator' }
$p1 = Read-Host 'Admin password (min 8 chars)' -AsSecureString
$p2 = Read-Host 'Repeat password' -AsSecureString
$toPlain = { param($s) [Runtime.InteropServices.Marshal]::PtrToStringBSTR([Runtime.InteropServices.Marshal]::SecureStringToBSTR($s)) }
$plain = & $toPlain $p1
if ($plain -ne (& $toPlain $p2)) { throw 'Passwords do not match.' }
if ($plain.Length -lt 8) { throw 'Password must be at least 8 characters.' }

Push-Location (Join-Path $root 'backend')
try {
    $hash = $plain | & $python -c "import sys; from app.services.user_service import hash_admin_password; print(hash_admin_password(sys.stdin.readline().rstrip('\r\n')))"
} finally { Pop-Location; $plain = $null }
if (-not $hash -or -not $hash.StartsWith('pbkdf2_sha256$')) { throw 'Hashing failed.' }

$base = "/subscriptions/$SubscriptionId/resourceGroups/$ResourceGroup/providers/Microsoft.Web/sites/$WebApp/config/appsettings"
$cur  = (Invoke-AzRestMethod -Method POST -Path "$base/list?api-version=2023-12-01").Content | ConvertFrom-Json
$props = @{}
$cur.properties.PSObject.Properties | ForEach-Object { $props[$_.Name] = $_.Value }
$props['ADMIN_EMAIL'] = $email
$props['ADMIN_DISPLAY_NAME'] = $name
$props['ADMIN_PASSWORD_HASH'] = $hash
$r = Invoke-AzRestMethod -Method PUT -Path "${base}?api-version=2023-12-01" -Payload (@{ properties = $props } | ConvertTo-Json -Depth 4)
if ($r.StatusCode -ge 300) { throw "Azure returned $($r.StatusCode): $($r.Content)" }
Write-Host "Admin login set for $email. The web app restarts automatically (about a minute)."
