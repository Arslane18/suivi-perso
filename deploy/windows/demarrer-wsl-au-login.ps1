# Crée une tâche planifiée Windows qui démarre WSL (et donc les services Dagster)
# à l'ouverture de session, sans fenêtre visible.
# Usage (PowerShell, pas besoin d'admin) :
#   powershell -ExecutionPolicy Bypass -File .\demarrer-wsl-au-login.ps1 -Distro Ubuntu

param([string]$Distro = "Ubuntu")

$TaskName = "suivi-perso - demarrer WSL"
# conhost --headless : lance wsl.exe sans ouvrir de console.
# `sleep infinity` garde la distribution en vie tant que la session Windows est ouverte.
$Action  = New-ScheduledTaskAction -Execute "conhost.exe" `
           -Argument "--headless wsl.exe -d $Distro --exec /bin/sleep infinity"
$Trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$Settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
            -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 5)

Register-ScheduledTask -TaskName $TaskName -Action $Action -Trigger $Trigger `
    -Settings $Settings -Description "Garde WSL allumé pour l'orchestration Dagster locale" -Force | Out-Null

Write-Host "Tâche '$TaskName' créée. Test immédiat : Start-ScheduledTask -TaskName '$TaskName'"
