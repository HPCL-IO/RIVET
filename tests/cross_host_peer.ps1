param(
    [Parameter(Mandatory=$true)][ValidateSet('Ports','Run','Stop','Status')][string]$Action,
    [Parameter(Mandatory=$true)][ValidatePattern('^[a-f0-9]{32}$')][string]$RunId,
    [int]$RedisPort,
    [int]$NativePort,
    [int]$PrimaryPort
)
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$root = [IO.Path]::GetFullPath((Join-Path ([IO.Path]::GetTempPath()) "rivet-link-$RunId"))
if ($root -ne [IO.Path]::GetFullPath($PSScriptRoot)) { throw 'Unexpected peer directory' }
if ([IO.File]::ReadAllText((Join-Path $root 'run-id.txt')) -ne $RunId) { throw 'Run marker mismatch' }
$exe = Join-Path $root 'rivet-server.exe'
$pidFile = Join-Path $root 'node.pid'
if ($Action -eq 'Ports') {
    $listeners = @()
    try {
        foreach ($i in 1..3) {
            $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
            $listener.Start()
            $listeners += $listener
        }
        $ports = @($listeners | ForEach-Object { $_.LocalEndpoint.Port })
        [pscustomobject]@{ports=$ports; sha256=(Get-FileHash -Algorithm SHA256 -LiteralPath $exe).Hash.ToLowerInvariant()} | ConvertTo-Json -Compress
    } finally {
        foreach ($listener in $listeners) { $listener.Stop() }
    }
    exit 0
}
if ($Action -eq 'Run') {
    if ($RedisPort -lt 1 -or $RedisPort -gt 65535 -or $NativePort -lt 1 -or $NativePort -gt 65535) { throw 'Invalid listener port' }
    foreach ($item in @(Get-ChildItem Env: | Where-Object { $_.Name.StartsWith('RIVET_') })) {
        [Environment]::SetEnvironmentVariable($item.Name, $null, 'Process')
    }
    $env:RIVET_REDIS_BIND = "127.0.0.1:$RedisPort"
    $env:RIVET_NATIVE_BIND = "127.0.0.1:$NativePort"
    $env:RIVET_JOURNAL = Join-Path $root 'node.journal'
    $env:RIVET_FSYNC = 'always'
    if ($PrimaryPort -gt 0) { $env:RIVET_REPLICAOF = "127.0.0.1:$PrimaryPort" }
    $log = 'node-' + [guid]::NewGuid().ToString('N')
    $process = Start-Process -FilePath $exe -WorkingDirectory $root -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $root "$log.out") -RedirectStandardError (Join-Path $root "$log.err")
    [IO.File]::WriteAllText($pidFile, [string]$process.Id)
    try {
        $process.WaitForExit()
    } finally {
        if (-not $process.HasExited) { $process.Kill(); $process.WaitForExit() }
    }
    exit 0
}
$owned = $null
if (Test-Path -LiteralPath $pidFile) {
    $processId = [int]([IO.File]::ReadAllText($pidFile))
    $found = Get-Process -Id $processId -ErrorAction SilentlyContinue
    if ($found -and $found.Path -eq $exe) { $owned = $found }
}
if ($Action -eq 'Stop' -and $owned) {
    $owned.Kill()
    $owned.WaitForExit()
}
if ($Action -eq 'Status') {
    [pscustomobject]@{running=[bool]$owned; journal=(Test-Path -LiteralPath (Join-Path $root 'node.journal'))} | ConvertTo-Json -Compress
}
