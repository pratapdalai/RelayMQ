<#
.SYNOPSIS
Installs this RelayMQ as a Windows service called RelayMQ.

.DESCRIPTION
Run it as an administrator, from where the release is to stay. That should be somewhere only
administrators can write, such as C:\Program Files\RelayMQ, since what is there is what the service runs:

    powershell -ExecutionPolicy Bypass -File service\windows\install.ps1

Makes C:\ProgramData\RelayMQ with the settings, the messages and the logs, and the service, which runs
as an account of its own that can use those and little else. Settings and messages that are already there
are left as they are. It does not start the service.

Run from a newer release, it moves the service that is installed to that release, with the directory, the
Java and the options it has now unless others are named here. A restart of the service then uses it.

.PARAMETER Root
Where the settings, the messages and the logs go.

.PARAMETER Java
The java.exe to use. Otherwise it is taken from JAVA_HOME, or found on the PATH.

.PARAMETER Options
Options for Java. "-Xmx2g -XX:+ExitOnOutOfMemoryError" gives the broker 2 GB of memory.
#>
param(
    [string] $Root = (Join-Path $env:ProgramData 'RelayMQ'),
    [string] $Java,
    [string] $Options = '-XX:+ExitOnOutOfMemoryError'
)
$ErrorActionPreference = 'Stop'
$name = 'RelayMQ'
$account = "NT SERVICE\$name"

function Stop-Install([string] $why) { [Console]::Error.WriteLine("install.ps1: $why"); exit 1 }

# Runs a program, and stops if it fails. Its output is shown only then.
function Invoke-Tool([string] $program, [string[]] $arguments) {
    $said = & $program @arguments
    if ($LASTEXITCODE -ne 0) { Stop-Install "$program $arguments`n$($said -join "`n")" }
}

$me = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
if (-not $me.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    Stop-Install 'run this as an administrator'
}
$release = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$program = Join-Path $PSScriptRoot 'RelayMqService.exe'

$installed = Get-CimInstance Win32_Service -Filter "Name='$name'"
$closed = $null   # a directory that has been closed to other users already
if ($installed) {
    # What it was installed with is in the command line it is started by, and nowhere else.
    . (Join-Path $PSScriptRoot 'installed.ps1')
    $was = Read-Installed $installed.PathName
    if (-not $was) { Stop-Install "there is a service called $name that this did not install: $($installed.PathName)" }
    if (-not $PSBoundParameters.ContainsKey('Root')) { $Root = $was.Root }
    $closed = $was.Root
    if (-not $PSBoundParameters.ContainsKey('Java') -and (Test-Path $was.Java)) { $Java = $was.Java }
    if (-not $PSBoundParameters.ContainsKey('Options')) { $Options = $was.Options }
    if ($was.Program -eq $program -and $installed.State -ne 'Stopped') {
        Stop-Install 'the service is running from this release already. To install it again, stop it first'
    }
}
if ($Options.Contains('"')) { Stop-Install 'write -Options without quotation marks' }

$Root = [IO.Path]::GetFullPath($Root).TrimEnd('\')
$config = Join-Path $Root 'relaymq.conf'
# Anybody may make a directory in C:\ProgramData, and whoever made this one could have settings of
# their own in it, or go on having it to themselves.
$trusted = @('S-1-5-32-544', 'S-1-5-18', [Security.Principal.WindowsIdentity]::GetCurrent().User.Value)
foreach ($path in $Root, $config) {
    if ($Root -eq $closed -or -not (Test-Path -LiteralPath $path)) { continue }
    $owner = (Get-Acl -LiteralPath $path).GetOwner([Security.Principal.SecurityIdentifier]).Value
    if ($trusted -notcontains $owner) {
        Stop-Install "$path belongs to another user ($owner). Look at what is there; if it is yours to use, make Administrators its owner first"
    }
    if ((Get-Item -LiteralPath $path -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) {
        Stop-Install "$path is a link to somewhere else. Name the directory itself with -Root"
    }
}
if ((Test-Path $Root) -and (Get-ChildItem $Root -Force | Select-Object -First 1) -and -not (Test-Path $config)) {
    Stop-Install "$Root has something else in it, and what is in there is about to be closed to other users. Name a directory of its own with -Root"
}

if (-not $Java) {
    if ($env:JAVA_HOME) { $Java = Join-Path $env:JAVA_HOME 'bin\java.exe' }
    else {
        $found = Get-Command java.exe -ErrorAction SilentlyContinue
        if ($found) { $Java = $found.Source }
    }
}
if (-not $Java -or -not (Test-Path $Java)) { Stop-Install 'Java 21 is needed; set JAVA_HOME, or name java.exe with -Java' }
# -version prints to the error stream, which Windows PowerShell would take for a failure.
$version = @(& { $ErrorActionPreference = 'Continue'; & $Java -version 2>&1 })[0]
if ("$version" -notmatch 'version "(\d+)' -or [int] $Matches[1] -lt 21) {
    Stop-Install "Java 21 or newer is needed, and $Java says: $version"
}

$compiler = Join-Path $env:WINDIR 'Microsoft.NET\Framework64\v4.0.30319\csc.exe'
if (-not (Test-Path $compiler)) { Stop-Install "the .NET Framework 4 of Windows is needed, and $compiler is not there" }
Invoke-Tool $compiler @('/nologo', '/optimize', '/target:exe', "/out:$program", '/reference:System.ServiceProcess.dll', (Join-Path $PSScriptRoot 'RelayMqService.cs'))

foreach ($directory in $Root, "$Root\data", "$Root\logs") {
    New-Item -ItemType Directory -Force $directory | Out-Null
}
if (-not (Test-Path $config)) {
    $settings = Get-Content (Join-Path $PSScriptRoot '..\relaymq.conf') | ForEach-Object { $_ -replace '^data = .*', 'data = data' }
    [IO.File]::WriteAllLines($config, [string[]] $settings)
}

$run = "`"$program`" --java `"$Java`" --home `"$release`" --config `"$config`" --logs `"$Root\logs`" --options `"$Options`""
if ($installed) {
    # Not sc.exe, to which Windows PowerShell cannot pass a value with quotation marks in it.
    $changed = Invoke-CimMethod -InputObject $installed -MethodName Change -Arguments @{ PathName = $run }
    if ($changed.ReturnValue -ne 0) { Stop-Install "Windows did not change the service: $($changed.ReturnValue)" }
} else {
    New-Service -Name $name -BinaryPathName $run -DisplayName 'RelayMQ message broker' -Description 'Keeps and delivers messages between applications.' -StartupType Automatic | Out-Null
    Invoke-Tool sc.exe @('config', $name, 'obj=', $account)
}
# For the program that runs the broker, which starts the broker again itself.
Invoke-Tool sc.exe @('failure', $name, 'reset=', '86400', 'actions=', 'restart/5000/restart/5000/restart/60000')
if (-not [Diagnostics.EventLog]::SourceExists($name)) { [Diagnostics.EventLog]::CreateEventSource($name, 'Application') }

# The user file holds password hashes, and a key file a key: administrators and the service, by the
# numbers Windows knows them by, since their names are translated. Whatever was allowed before is taken
# away, and an owner could give it back, so they are made the owner too. Not done again to the directory
# of a service that may be running, which for a moment would not be allowed to write its log.
if ($Root -ne $closed) {
    Invoke-Tool icacls.exe @($Root, '/setowner', '*S-1-5-32-544', '/T', '/Q')
    Invoke-Tool icacls.exe @($Root, '/reset', '/Q')
    Invoke-Tool icacls.exe @($Root, '/inheritance:r', '/grant:r', '*S-1-5-32-544:(OI)(CI)F', '*S-1-5-18:(OI)(CI)F', "${account}:(OI)(CI)RX", '/Q')
    Invoke-Tool icacls.exe @("$Root\*", '/reset', '/T', '/Q')
    foreach ($directory in "$Root\data", "$Root\logs") {
        Invoke-Tool icacls.exe @($directory, '/grant:r', "${account}:(OI)(CI)M", '/Q')
    }
}
Invoke-Tool icacls.exe @($release, '/grant:r', "${account}:(OI)(CI)RX", '/Q')

Write-Output @"
installed: $release as the service $name
settings:  $config
messages:  $Root\data
logs:      $Root\logs

  Start-Service RelayMQ       start it; it also starts with the machine
  Restart-Service RelayMQ     after a change to the settings, or after installing a newer release
"@
