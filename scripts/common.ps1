# Shared settings of the demo scripts (dot-sourced by the other scripts).
#
# The Python interpreter is taken from $env:LUDO_PYTHON if it is set, otherwise
# "python" from the PATH. Every process is started in the repository root, so
# "python -m ludo.server" finds the package without installing it.

$script:RepoRoot = Split-Path -Parent $PSScriptRoot
$script:Python = if ($env:LUDO_PYTHON) { $env:LUDO_PYTHON } else { "python" }

function Get-NetworkArgs {
    param([string]$Cluster, [int]$DiscoveryPort, [string[]]$Broadcast)
    $result = @("--cluster", $Cluster, "--discovery-port", $DiscoveryPort)
    foreach ($address in $Broadcast) { $result += @("--broadcast", $address) }
    return $result
}

function Start-InWindow {
    # Opens a new PowerShell window that runs one command line and stays open afterwards,
    # so a crash message remains readable. Returns the process of the window.
    param([string]$Title, [string[]]$Arguments)
    $quoted = ($Arguments | ForEach-Object { "'" + ($_ -replace "'", "''") + "'" }) -join " "
    $command = "`$Host.UI.RawUI.WindowTitle = '$Title'; Set-Location '$RepoRoot'; & '$Python' $quoted"
    Start-Process powershell -ArgumentList @("-NoExit", "-NoProfile", "-Command", $command) -PassThru
}
