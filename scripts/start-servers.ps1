<#
.SYNOPSIS
    Start N Ludo servers, each in its own window.
.EXAMPLE
    .\scripts\start-servers.ps1 -Count 3
    .\scripts\start-servers.ps1 -Count 2 -Broadcast 192.168.137.255
    .\scripts\start-servers.ps1 -Count 1 -Extra "--hb-timeout","2.0"
.NOTES
    Close a window (or press Ctrl-C in it) to crash that server for the demo.
    -Fast uses the short test timings (failures are detected in about one second).
#>
param(
    [int]$Count = 3,
    [string]$Cluster = "ludo",
    [int]$DiscoveryPort = 50555,
    [string[]]$Broadcast = @(),
    [int]$GameSize = 2,
    [switch]$Fast,
    [string[]]$Extra = @()
)
. (Join-Path $PSScriptRoot "common.ps1")

for ($i = 1; $i -le $Count; $i++) {
    $arguments = @("-m", "ludo.server", "--game-size", $GameSize) +
        (Get-NetworkArgs $Cluster $DiscoveryPort $Broadcast) + $Extra
    if ($Fast) { $arguments += "--fast" }
    $process = Start-InWindow "Ludo server $i" $arguments
    Write-Host "server $i started (window pid $($process.Id))"
    Start-Sleep -Milliseconds 700  # different start times make the join order easy to follow
}
