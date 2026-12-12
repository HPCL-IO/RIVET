[CmdletBinding()]
param([Parameter(Mandatory)][string]$Server)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$name = 'RivetTest' + [guid]::NewGuid().ToString('N')
$data = Join-Path $env:ProgramData $name
function New-TestPort {
    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
    $listener.Start()
    try { return $listener.LocalEndpoint.Port } finally { $listener.Stop() }
}
function Send-RivetCommand([string]$Line, [int]$Port) {
    $client = [Net.Sockets.TcpClient]::new('127.0.0.1', $Port)
    try {
        $client.ReceiveTimeout = 4000
        $stream = $client.GetStream()
        $bytes = [Text.Encoding]::ASCII.GetBytes($Line + [char]13 + [char]10)
        $stream.Write($bytes, 0, $bytes.Length)
        $reader = [IO.StreamReader]::new($stream)
        $first = $reader.ReadLine()
        if ($first.StartsWith('$') -and $first -ne '$-1') { return $reader.ReadLine() }
        return $first
    } finally { $client.Dispose() }
}
$resp = New-TestPort
do { $native = New-TestPort } while ($native -eq $resp)
try {
    & (Join-Path $root 'deploy/windows/Install-RivetService.ps1') -Binary $Server -Name $name -DataDirectory $data -Environment @{
        RIVET_REDIS_BIND = "127.0.0.1:$resp"
        RIVET_NATIVE_BIND = "127.0.0.1:$native"
        RIVET_FSYNC = 'always'
    }
    if ((Get-Service -Name $name).Status -ne 'Running') { throw 'SCM did not observe Running' }
    $client = [Net.Sockets.TcpClient]::new('127.0.0.1', $native)
    try {
        $client.ReceiveTimeout = 4000
        $stream = $client.GetStream()
        $frame = [byte[]](82, 86, 84, 1, 1, 0, 0)
        $stream.Write($frame, 0, $frame.Length)
        foreach ($expected in [byte[]](1, 0, 0, 0, 4, 80, 79, 78, 71)) {
            if ($stream.ReadByte() -ne $expected) { throw 'Native PING failed' }
        }
    } finally { $client.Dispose() }
    if ((Send-RivetCommand 'SET test persisted' $resp) -ne '+OK') { throw 'SET failed' }
    Restart-Service -Name $name
    if ((Send-RivetCommand 'GET test' $resp) -ne 'persisted') { throw 'Restart lost data' }
    Stop-Service -Name $name
    if ((Get-Service -Name $name).Status -ne 'Stopped') { throw 'SCM did not observe Stopped' }
} finally {
    & (Join-Path $root 'deploy/windows/Remove-RivetService.ps1') -Name $name
    $target = [IO.Path]::GetFullPath($data)
    if ($target -eq [IO.Path]::Combine([IO.Path]::GetFullPath($env:ProgramData), $name) -and
        $name -match '^RivetTest[0-9a-f]{32}$' -and (Test-Path -LiteralPath $target)) {
        Remove-Item -LiteralPath $target -Recurse -Force
    }
}
Write-Output 'Windows SCM start, both listeners, restart, persistence and stop passed'
