<#
.SYNOPSIS
    Print the IPv4 addresses of this machine with the matching directed broadcast address,
    and the network profile (Private/Public) of each connection.
.NOTES
    Use the broadcast address of the Wi-Fi/hotspot adapter for --broadcast (-Broadcast).
    The servers assume /24 networks by default; a phone hotspot often uses a smaller one
    (an iPhone hotspot: 172.20.10.0/28, broadcast 172.20.10.15).
#>
Get-NetIPAddress -AddressFamily IPv4 |
    Where-Object { $_.IPAddress -notlike "127.*" -and $_.IPAddress -notlike "169.254.*" } |
    ForEach-Object {
        $ip = [System.Net.IPAddress]::Parse($_.IPAddress).GetAddressBytes()
        $bits = [uint32]0
        if ($_.PrefixLength -gt 0) { $bits = [uint32]::MaxValue -shl (32 - $_.PrefixLength) }
        $mask = [System.BitConverter]::GetBytes($bits); [Array]::Reverse($mask)
        $broadcast = for ($i = 0; $i -lt 4; $i++) { $ip[$i] -bor (255 -bxor $mask[$i]) }
        [PSCustomObject]@{
            Interface = $_.InterfaceAlias
            Address   = "$($_.IPAddress)/$($_.PrefixLength)"
            Broadcast = ($broadcast -join ".")
        }
    } | Format-Table -AutoSize
Get-NetConnectionProfile | Select-Object InterfaceAlias, Name, NetworkCategory | Format-Table -AutoSize
