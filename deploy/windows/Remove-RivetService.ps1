[CmdletBinding()]
param([ValidatePattern('^[A-Za-z0-9_.-]{1,64}$')][string]$Name = 'Rivet')
$ErrorActionPreference = 'Stop'
$entry = Get-CimInstance Win32_Service -Filter "Name='$Name'"
if (-not $entry) { return }
if (-not $entry.PathName.EndsWith(" --windows-service $Name", [StringComparison]::OrdinalIgnoreCase)) {
    throw "Service $Name uses a different executable command"
}
Stop-Service -Name $Name
& sc.exe delete $Name
if ($LASTEXITCODE -ne 0) { throw "Cannot remove service $Name" }
