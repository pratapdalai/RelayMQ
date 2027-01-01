<#
.SYNOPSIS
Stops and removes the RelayMQ service.

.DESCRIPTION
Run it as an administrator. The settings, the messages and the logs stay where they are, for the next
install.ps1 to find. This is not needed to move to a newer release: run that one's install.ps1.
#>
$ErrorActionPreference = 'Stop'
$name = 'RelayMQ'

function Stop-Uninstall([string] $why) { [Console]::Error.WriteLine("uninstall.ps1: $why"); exit 1 }

$me = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
if (-not $me.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    Stop-Uninstall 'run this as an administrator'
}
$service = Get-Service -Name $name -ErrorAction SilentlyContinue
if (-not $service) { Stop-Uninstall 'the service is not installed' }
if ($service.Status -ne 'Stopped') {
    Stop-Service $name
    $service.WaitForStatus('Stopped', [TimeSpan]::FromMinutes(2))
}
. (Join-Path $PSScriptRoot 'installed.ps1')
$was = Read-Installed (Get-CimInstance Win32_Service -Filter "Name='$name'").PathName
$said = & sc.exe delete $name
if ($LASTEXITCODE -ne 0) { Stop-Uninstall "sc.exe delete $name`n$($said -join "`n")" }
Write-Output "the service $name is removed; its settings, messages and logs are where they were"
if ($was) {
    # Installing it without these would make a new and empty broker beside the one there was.
    Write-Output "to have it back as it was:  install.ps1 -Root `"$($was.Root)`" -Java `"$($was.Java)`" -Options `"$($was.Options)`""
}
