#Requires -RunAsAdministrator
<#
Rend ActivityWatch (Windows) joignable depuis WSL2 en mode réseau NAT,
sans l'ouvrir au reste du réseau local.

  1. détecte le serveur qui écoute sur le port 5600 (aw-server-rust ou aw-server Python) ;
  2. le configure pour écouter sur 0.0.0.0 (sauvegarde de la config en .bak) ;
  3. crée une règle de pare-feu qui n'autorise le port 5600 QUE sur l'interface vEthernet (WSL).

Prérequis : ActivityWatch lancé, WSL démarré en mode NAT (l'interface vEthernet (WSL) doit exister).
Usage : PowerShell en administrateur
  powershell -ExecutionPolicy Bypass -File .\ouvrir-activitywatch-a-wsl.ps1
#>
$ErrorActionPreference = "Stop"
$Port = 5600
$Utf8 = New-Object System.Text.UTF8Encoding $false

# --- 1. Quel serveur ? ------------------------------------------------------
$conn = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
if (-not $conn) { throw "Rien n'écoute sur le port $Port : lance ActivityWatch puis relance ce script." }
$proc = Get-Process -Id $conn.OwningProcess
Write-Host "Serveur détecté : $($proc.ProcessName)  (écoute actuelle : $($conn.LocalAddress):$Port)"

function Save-Lines($path, $lines) {
    New-Item -ItemType Directory -Force -Path (Split-Path $path) | Out-Null
    if (Test-Path $path) { Copy-Item $path "$path.bak" -Force; Write-Host "Sauvegarde : $path.bak" }
    [System.IO.File]::WriteAllLines($path, [string[]]$lines, $Utf8)
    Write-Host "Config écrite : $path"
}

# --- 2. Configuration d'écoute ---------------------------------------------
if ($proc.ProcessName -like "aw-server-rust*") {
    # Clé de premier niveau `address` (pas de section) dans aw-server-rust/config.toml.
    $dir = Join-Path $env:LOCALAPPDATA "activitywatch\aw-server-rust"
    $roaming = Join-Path $env:APPDATA "activitywatch\aw-server-rust"   # bug de la v0.14.0
    if (-not (Test-Path $dir) -and (Test-Path $roaming)) { $dir = $roaming }
    $file = Join-Path $dir "config.toml"
    $old = if (Test-Path $file) { Get-Content $file } else { @() }
    $kept = $old | Where-Object { $_ -notmatch '^\s*address\s*=' }
    # Les clés de premier niveau doivent précéder toute [section] : on l'insère en tête.
    Save-Lines $file (@('address = "0.0.0.0"') + $kept)
}
elseif ($proc.ProcessName -like "aw-server*") {
    # Section [server], clé `host` dans activitywatch\aw-server\aw-server.toml.
    $file = Join-Path $env:LOCALAPPDATA "activitywatch\activitywatch\aw-server\aw-server.toml"
    $old = if (Test-Path $file) { Get-Content $file } else { @() }
    $out = New-Object System.Collections.Generic.List[string]
    $inServer = $false; $done = $false
    foreach ($l in $old) {
        if ($l -match '^\s*\[') {
            $inServer = ($l -match '^\s*\[server\]\s*$')
            $out.Add($l)
            if ($inServer) { $out.Add('host = "0.0.0.0"'); $done = $true }
            continue
        }
        if ($inServer -and $l -match '^\s*host\s*=') { continue }  # ancienne valeur
        $out.Add($l)
    }
    if (-not $done) { $out.Add(""); $out.Add("[server]"); $out.Add('host = "0.0.0.0"') }
    Save-Lines $file $out
    Write-Warning "Serveur Python : si après redémarrage il écoute encore sur 127.0.0.1, passe à aw-server-rust (dis-le à Claude)."
}
else { throw "Processus inattendu sur le port ${Port} : $($proc.ProcessName)" }

# --- 3. Pare-feu : port 5600 autorisé uniquement depuis WSL -----------------
$wsl = Get-NetAdapter -IncludeHidden | Where-Object { $_.Name -like "vEthernet (WSL*" } | Select-Object -First 1
if (-not $wsl) { throw "Interface vEthernet (WSL) introuvable : WSL est-il démarré en mode NAT ? (ouvre un terminal WSL puis relance)" }
$RuleName = "suivi-perso - ActivityWatch depuis WSL"
Get-NetFirewallRule -DisplayName $RuleName -ErrorAction SilentlyContinue | Remove-NetFirewallRule
New-NetFirewallRule -DisplayName $RuleName -Direction Inbound -Action Allow -Protocol TCP `
    -LocalPort $Port -InterfaceAlias $wsl.Name -Profile Any | Out-Null
Write-Host "Règle de pare-feu créée sur l'interface '$($wsl.Name)' uniquement."

# Une autorisation plus large donnée par le passé ouvrirait le port au réseau local.
$larges = Get-NetFirewallApplicationFilter | Where-Object { $_.Program -match 'aw-server' } |
    Get-NetFirewallRule | Where-Object { $_.Enabled -eq 'True' -and $_.Direction -eq 'Inbound' -and $_.Action -eq 'Allow' }
if ($larges) {
    Write-Warning "Règles existantes qui autorisent aw-server en entrée (réseau local inclus) :"
    $larges | ForEach-Object { Write-Warning "  - $($_.DisplayName)" }
    Write-Warning "Désactive-les si tu ne veux pas exposer ActivityWatch : Disable-NetFirewallRule -DisplayName '<nom>'"
}

Write-Host ""
Write-Host "Reste à faire : quitter ActivityWatch (icône de la barre des tâches > Quit) et le relancer normalement (PAS en admin)."
Write-Host "Si Windows demande d'autoriser l'accès au réseau : clique sur Annuler, la règle WSL suffit."
Write-Host "Vérification : netstat -ano | findstr :$Port  doit afficher 0.0.0.0:$Port"
