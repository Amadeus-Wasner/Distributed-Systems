<#
.SYNOPSIS
    Start a terminal client in its own window.
.EXAMPLE
    .\scripts\start-client.ps1 -Name Alice                    # human: Enter rolls, 1-4 moves, q quits
    .\scripts\start-client.ps1 -Name Bob -Bot                 # plays by itself
    .\scripts\start-client.ps1 -Name Alice -TokenFile alice.json
    .\scripts\start-client.ps1 -Name Alice -TokenFile alice.json -Rejoin   # after a client crash
#>
param(
    [Parameter(Mandatory = $true)][string]$Name,
    [switch]$Bot,
    [string]$TokenFile = "",
    [switch]$Rejoin,
    [double]$BotDelay = 1.0,
    [string]$Cluster = "ludo",
    [int]$DiscoveryPort = 50555,
    [string[]]$Broadcast = @(),
    [double]$ClientTimeout = 10
)
. (Join-Path $PSScriptRoot "common.ps1")

$arguments = @("-m", "ludo.client", "--name", $Name, "--client-timeout", $ClientTimeout) +
    (Get-NetworkArgs $Cluster $DiscoveryPort $Broadcast)
if ($Bot) { $arguments += @("--bot", "--bot-delay", $BotDelay) }
if ($TokenFile) { $arguments += @("--token-file", $TokenFile) }
if ($Rejoin) {
    if (-not $TokenFile) { throw "-Rejoin needs -TokenFile" }
    $arguments += "--rejoin"
}
$process = Start-InWindow "Ludo client $Name" $arguments
Write-Host "client $Name started (window pid $($process.Id))"
