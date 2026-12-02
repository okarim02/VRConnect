#Requires -Version 5.1
# soak-logger.ps1 -- runs ON the target (scheduled task), samples VRConnect state every N s.
# ASCII-only, PowerShell 5.1. Read by tools\soak-check.ps1 (see Alison-docs
# docs/vrconnect/tests/SOAK-PROTOCOL.md).
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File soak-logger.ps1 -KitPath "<kit>" -Out "<log>"
#
# One line per sample, full timestamp:
#   2026-12-02 09:32 pid=9876 vital=1 last_proc=09:32:23 | ts=... ok=1 gate=1 sio=1 ble=1 ...

param(
    [Parameter(Mandatory = $true)][string]$KitPath,
    [string]$Out = (Join-Path (Split-Path $KitPath -Parent) "soak.log"),
    [int]$IntervalSec = 900
)

"--- start $(Get-Date -Format 'yyyy-MM-dd HH:mm') kit=$KitPath interval=$IntervalSec" | Add-Content $Out
while ($true) {
    try {
        $log  = Join-Path $KitPath ("logs\vrconnect-{0}.log" -f (Get-Date -Format yyyy-MM-dd))
        $tail = Get-Content $log -Tail 5000 -ErrorAction SilentlyContinue
        $h    = ($tail | Select-String 'Health payload sent' | Select-Object -Last 1).Line
        $hs   = if ($h -match '\((.*)\)') { $Matches[1] } else { 'none' }
        $p    = (Get-Process vrconnect -ErrorAction SilentlyContinue | Select-Object -First 1).Id
        $lp   = ($tail | Select-String 'Processing data for device' | Select-Object -Last 1).Line
        $lpt  = if ($lp) { $lp.Substring(12, 8) } else { 'none' }
        $v    = @(Get-Process Vital -ErrorAction SilentlyContinue).Count
        "$(Get-Date -Format 'yyyy-MM-dd HH:mm') pid=$p vital=$v last_proc=$lpt | $hs" | Add-Content $Out
    } catch {
        "$(Get-Date -Format 'yyyy-MM-dd HH:mm') ERROR $($_.Exception.Message)" | Add-Content $Out
    }
    Start-Sleep -Seconds $IntervalSec
}
