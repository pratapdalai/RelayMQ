# For install.ps1 and uninstall.ps1: what a RelayMQ service was installed with, out of the command line it
# is started by. Nothing if that is not one install.ps1 wrote.
function Read-Installed([string] $commandLine) {
    if ($commandLine -notmatch '^"([^"]+\\RelayMqService\.exe)" --java "([^"]+)" --home "[^"]+" --config "([^"]+)\\relaymq\.conf" --logs "[^"]+" --options "([^"]*)"$') { return }
    [pscustomobject] @{ Program = $Matches[1]; Java = $Matches[2]; Root = $Matches[3]; Options = $Matches[4] }
}
