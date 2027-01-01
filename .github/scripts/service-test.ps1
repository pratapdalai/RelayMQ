# Installs a built distribution as a Windows service, as its install.ps1 does it, kills the broker,
# stops the service and removes it. For a machine that is thrown away afterwards: it has to be run as
# an administrator.
#
#   service-test.ps1 <relaymq-VERSION.zip>
param([Parameter(Mandatory)] [string] $Archive)
$ErrorActionPreference = 'Stop'
# Not the directory it has by itself, so that whatever forgets which one it was is found out.
$root = 'C:\RelayMQ of ours'
$log = "$root\logs\relaymq.log"

function Step([string] $what) { Write-Host "`n== $what" }
function Fail([string] $why) {
    $said = if (Test-Path $log) { (Get-Content $log -Tail 5) -join ' | ' } else { 'no log' }
    if (Test-Path $log) { Get-Content $log -Tail 40 | Write-Host }
    Get-EventLog -LogName Application -Source RelayMQ -Newest 5 -ErrorAction SilentlyContinue | Format-List TimeGenerated, Message | Out-Host
    Write-Host "::error title=Service test::$why / $said"
    exit 1
}
function Test-Eventually([scriptblock] $so) {
    foreach ($i in 1..60) { if (& $so) { return $true }; Start-Sleep -Milliseconds 500 }
    return $false
}

Expand-Archive $Archive 'C:\Program Files\RelayMQ'
$release = (Get-ChildItem 'C:\Program Files\RelayMQ' -Directory -Filter 'relaymq-*')[0].FullName
function Invoke-Admin {
    # What it prints to the error stream would otherwise be taken for a failure of this script.
    $ErrorActionPreference = 'Continue'
    $script:said = & "$release\bin\relaymq-admin.cmd" @args 2>&1
    return $LASTEXITCODE -eq 0
}
function Get-Broker {
    $service = Get-CimInstance Win32_Service -Filter "Name='RelayMQ'"
    if ($service.ProcessId) { Get-CimInstance Win32_Process -Filter "Name='java.exe' and ParentProcessId=$($service.ProcessId)" }
}
# Windows PowerShell, since that is what a customer's machine has.
function Invoke-Script([string] $name, [string[]] $with) {
    powershell -NoProfile -ExecutionPolicy Bypass -File "$release\service\windows\$name" @with | Out-Host
    if ($LASTEXITCODE -ne 0) { Fail "$name failed" }
}

Step 'a directory that somebody else made: it is not used'
New-Item -ItemType Directory $root | Out-Null
icacls.exe $root /setowner '*S-1-5-32-546' | Out-Null
$ErrorActionPreference = 'Continue'
$refused = powershell -NoProfile -ExecutionPolicy Bypass -File "$release\service\windows\install.ps1" -Root $root 2>&1
$ErrorActionPreference = 'Stop'
if ($LASTEXITCODE -ne 1 -or "$refused" -notmatch 'belongs to another user') { Fail "install.ps1 took it: $refused" }
Remove-Item $root

Step 'install'
Invoke-Script 'install.ps1' '-Root', $root, '-Options', '-Xmx300m -XX:+ExitOnOutOfMemoryError'
$others = (Get-Acl "$root\relaymq.conf").Access | Where-Object { $_.IdentityReference -match 'Users|Everyone' }
if ($others) { Fail 'other users can read the settings' }

Step 'start, and keep a message'
Start-Service RelayMQ
if (-not (Test-Eventually { Invoke-Admin info })) { Fail 'the broker does not answer' }
if (-not (Invoke-Admin define ORDERS) -or -not (Invoke-Admin put ORDERS order-1)) { Fail "the broker takes no message: $said" }
$owner = (Invoke-CimMethod -InputObject (Get-Broker) -MethodName GetOwner)
if ("$($owner.Domain)\$($owner.User)" -ne 'NT SERVICE\RelayMQ') { Fail "the broker runs as $($owner.Domain)\$($owner.User)" }

Step 'kill it: it comes back by itself, with the message'
$before = (Get-Broker).ProcessId
Stop-Process -Id $before -Force
if (-not (Test-Eventually { $now = Get-Broker; $now -and $now.ProcessId -ne $before -and (Invoke-Admin info) })) { Fail 'the broker was not started again' }
if (-not (Invoke-Admin get ORDERS --ack) -or "$said" -notmatch 'order-1') { Fail "the message is gone: $said" }

Step 'stop it: the broker is asked, and closes its log'
Stop-Service RelayMQ
if ((Get-Content $log -Tail 3) -notcontains 'shutting down') { Fail 'the broker was not asked to stop' }

Step 'settings it refuses: the service stops, and the reason is in the event log'
$good = [IO.File]::ReadAllText("$root\relaymq.conf")
[IO.File]::WriteAllText("$root\relaymq.conf", 'port = abc')
Start-Service RelayMQ -ErrorAction SilentlyContinue
if (-not (Test-Eventually { (Get-Service RelayMQ).Status -eq 'Stopped' })) { Fail 'the service runs with settings the broker refused' }
$event = Get-EventLog -LogName Application -Source RelayMQ -EntryType Error -Newest 1
if ($event.Message -notmatch 'line 1: --port takes a port') { Fail "the event log says: $($event.Message)" }
[IO.File]::WriteAllText("$root\relaymq.conf", $good)

Step 'a newer release, while this one runs: the same directory and options, and the queue is there'
Start-Service RelayMQ
if (-not (Test-Eventually { Invoke-Admin info })) { Fail 'the broker does not answer' }
Copy-Item $release "$release-next" -Recurse
Remove-Item "$release-next\service\windows\RelayMqService.exe"
$release = "$release-next"
Invoke-Script 'install.ps1'
Restart-Service RelayMQ
if (-not (Test-Eventually { Invoke-Admin queue ORDERS })) { Fail 'the queue is not there after moving to another release' }
$command = (Get-Broker).CommandLine
if ($command -notmatch [regex]::Escape("$release\lib") -or $command -notmatch '-Xmx300m') { Fail "the broker runs as: $command" }
if (Test-Path "$env:ProgramData\RelayMQ") { Fail 'it made itself another directory' }

Step 'remove it, and install it again: the messages stay'
Invoke-Script 'uninstall.ps1'
if (Get-Service RelayMQ -ErrorAction SilentlyContinue) { Fail 'the service is still there' }
Invoke-Script 'install.ps1' '-Root', $root
Start-Service RelayMQ
if (-not (Test-Eventually { Invoke-Admin queue ORDERS })) { Fail 'the queue did not outlive the service' }
Invoke-Script 'uninstall.ps1'

Write-Host "`nPASS: $(Split-Path -Leaf $Archive) as a Windows service"
