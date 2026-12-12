[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Binary,
    [ValidatePattern('^[A-Za-z0-9_.-]{1,64}$')][string]$Name = 'Rivet',
    [string]$DataDirectory = "$env:ProgramData\Rivet",
    [hashtable]$Environment = @{}
)
$ErrorActionPreference = 'Stop'
$exe = (Resolve-Path -LiteralPath $Binary).ProviderPath
if (-not (Test-Path -LiteralPath $exe -PathType Leaf)) { throw "Service binary must be a file" }
if (Get-Service -Name $Name -ErrorAction SilentlyContinue) { throw "Service $Name already exists" }
$dir = [IO.Path]::GetFullPath($DataDirectory)
$settings = @{ RIVET_JOURNAL = (Join-Path $dir 'changes.log'); RIVET_SNAPSHOT = (Join-Path $dir 'store.rvt') }
foreach ($entry in $Environment.GetEnumerator()) {
    if ($entry.Key -cnotmatch '^RIVET_[A-Z0-9_]+$' -or [string]$entry.Value -match '[\x00\r\n]') {
        throw "Invalid RIVET service environment entry"
    }
    $settings[$entry.Key] = [string]$entry.Value
}
if (-not (Test-Path -LiteralPath $dir)) { [void][IO.Directory]::CreateDirectory($dir) }
$grant = '*S-1-5-19:(OI)(CI)M'
& icacls.exe $dir /grant $grant | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Cannot grant LocalService access to $dir" }
$command = '"' + $exe + '" --windows-service ' + $Name
$servicePath = "HKLM:\SYSTEM\CurrentControlSet\Services\$Name"
$serviceSid = [System.Security.Principal.SecurityIdentifier]::new('S-1-5-19')
$account = $serviceSid.Translate([System.Security.Principal.NTAccount]).Value
$credential = [PSCredential]::new($account, [Security.SecureString]::new())
New-Service -Name $Name -BinaryPathName $command -DisplayName $Name -StartupType Automatic -Credential $credential | Out-Null
try {
    $lines = @($settings.GetEnumerator() | Sort-Object Key | ForEach-Object { "$($_.Key)=$($_.Value)" })
    New-ItemProperty -LiteralPath $servicePath -Name Environment -PropertyType MultiString -Value $lines -Force | Out-Null
    Start-Service -Name $Name
} catch {
    & sc.exe delete $Name | Out-Null
    throw
}
