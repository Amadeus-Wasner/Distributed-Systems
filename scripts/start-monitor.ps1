<#
.SYNOPSIS
    Show the ring live (debug monitor, spec section 11): leader, left/right of every server.
.EXAMPLE
    .\scripts\start-monitor.ps1
    .\scripts\start-monitor.ps1 -Broadcast 192.168.137.255 -Interval 0.5
#>
param(
    [string]$Cluster = "ludo",
    [int]$DiscoveryPort = 50555,
    [string[]]$Broadcast = @(),
    [double]$Interval = 1.0
)
. (Join-Path $PSScriptRoot "common.ps1")

$arguments = @("-m", "ludo.monitor", "--interval", $Interval) + (Get-NetworkArgs $Cluster $DiscoveryPort $Broadcast)
$process = Start-InWindow "Ludo monitor" $arguments
Write-Host "monitor started (window pid $($process.Id))"
