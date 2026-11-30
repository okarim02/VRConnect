# tools/deploy-exe.ps1 -- Hot-swap vrconnect.exe in an already-installed kit on a remote PC (WinRM).
#
# Usage:
#   .\tools\deploy-exe.ps1 -KitPath "C:\Users\alison\Desktop\test\VRConnect-Deploy-..."
#   .\tools\deploy-exe.ps1 -KitPath "<kit>" -ComputerName OTHER-PC
#   .\tools\deploy-exe.ps1 -KitPath "<kit>" -Exe "D:\build\vrconnect.exe"
#   .\tools\deploy-exe.ps1 -KitPath "<kit>" -DryRun   -- local checks + plan, remote not contacted
#
# Sequence (2026-11-30 incident: a copy failed "file in use", the old script carried on,
# swapped in a truncated 4 MB exe, watchdog crash-looped 1 min with VRConnect down):
#   1. local: exe exists, SHA256, short git SHA
#   2. copy to a FRESH side name in the kit (a failed copy can leave its target locked)
#   3. remote hash == local hash, else delete side file and abort. Nothing stopped before this.
#   4. stop VRConnect-Watchdog task + kit vrconnect processes (wait <= 15 s)
#   5. vrconnect.exe -> vrconnect.<ts>.bak.exe, side file -> vrconnect.exe (rollback on failure)
#   6. start watchdog, wait <= 60 s for 2 consecutive "actif (PID: X)" with same PID;
#      on "n'est pas une application valide" / "Crash-loop" / timeout: restore .bak, exit 1
#   7. summary

param(
    [string]$ComputerName = "MINI-PC-ALISON",
    [Parameter(Mandatory = $true)][string]$KitPath,
    [string]$Exe = (Join-Path $PSScriptRoot "..\target\release\vrconnect.exe"),
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"
$TaskName = "VRConnect-Watchdog"

# --- 1. Local checks ---------------------------------------------------------
if (-not (Test-Path -LiteralPath $Exe -PathType Leaf)) { throw "Exe not found: $Exe" }
$Exe       = (Resolve-Path -LiteralPath $Exe).Path
$LocalHash = (Get-FileHash -LiteralPath $Exe -Algorithm SHA256).Hash
$GitSha    = (git -C $PSScriptRoot log --format=%h -1 2>$null)
if (-not $GitSha) { $GitSha = "nogit" }
$Stamp     = Get-Date -Format "yyyyMMddHHmmss"
$SideName  = "vrconnect.$GitSha.$Stamp.new.exe"
$RemoteSide = Join-Path $KitPath $SideName
$SizeMB    = [math]::Round((Get-Item -LiteralPath $Exe).Length / 1MB, 2)

Write-Host "Exe    : $Exe ($SizeMB MB)"
Write-Host "SHA256 : $LocalHash"
Write-Host "Git    : $GitSha"
Write-Host "Target : $ComputerName : $KitPath"

if ($DryRun) {
    Write-Host ""
    Write-Host "[DRY-RUN] remote not contacted. Would:" -ForegroundColor Yellow
    Write-Host "  copy $Exe -> $RemoteSide"
    Write-Host "  verify remote SHA256 == $LocalHash (else delete side file, abort)"
    Write-Host "  stop task $TaskName + vrconnect processes under $KitPath (<= 15 s)"
    Write-Host "  rename vrconnect.exe -> vrconnect.<timestamp>.bak.exe, $SideName -> vrconnect.exe"
    Write-Host "  start $TaskName, wait <= 60 s for 2x 'actif (PID: X)', auto-rollback on failure"
    exit 0
}

# --- Remote helpers (run via Invoke-Command) ---------------------------------
# Stop watchdog + kit processes, wait until gone. Throws on timeout.
$StopBlock = {
    param($Kit, $Task)
    $ErrorActionPreference = "Stop"
    Stop-ScheduledTask -TaskName $Task
    $deadline = (Get-Date).AddSeconds(15)
    do {
        $procs = @(Get-Process -Name vrconnect -ErrorAction SilentlyContinue |
            Where-Object { $_.Path -and $_.Path.StartsWith($Kit, [StringComparison]::OrdinalIgnoreCase) })
        if ($procs.Count -eq 0) { return }
        $procs | Stop-Process -Force -ErrorAction SilentlyContinue
        Start-Sleep -Milliseconds 500
    } while ((Get-Date) -lt $deadline)
    throw "vrconnect still running after 15 s: PID $($procs.Id -join ',')"
}

# Start watchdog, poll its log. Returns @{Ok; Pid; Reason}.
$WaitHealthyBlock = {
    param($Kit, $Task, $Since)
    $ErrorActionPreference = "Stop"
    $log = Join-Path $Kit "logs\watchdog_vrconnect.log"
    Start-ScheduledTask -TaskName $Task
    $deadline = (Get-Date).AddSeconds(60)
    while ((Get-Date) -lt $deadline) {
        Start-Sleep -Seconds 2
        if (-not (Test-Path -LiteralPath $log)) { continue }
        $prevPid = $null
        foreach ($line in (Get-Content -LiteralPath $log -Tail 200)) {
            if ($line -notmatch '^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) - (.*)$') { continue }
            $ts = [datetime]::ParseExact($Matches[1], "yyyy-MM-dd HH:mm:ss", $null)
            if ($ts -lt $Since) { continue }
            $msg = $Matches[2]
            if ($msg -match "n'est pas une application valide|Crash-loop") {
                return @{ Ok = $false; Pid = $null; Reason = $msg }
            }
            if ($msg -match 'actif \(PID: (\d+)\)') {
                if ($prevPid -eq $Matches[1]) { return @{ Ok = $true; Pid = $prevPid; Reason = "" } }
                $prevPid = $Matches[1]
            } else {
                $prevPid = $null
            }
        }
    }
    return @{ Ok = $false; Pid = $null; Reason = "timeout 60 s without 2x 'actif (PID: X)'" }
}

$session = $null
try {
    # --- 2. Copy to fresh side name -------------------------------------------
    $session = New-PSSession -ComputerName $ComputerName
    Write-Host "[..] copy -> $RemoteSide"
    Copy-Item -LiteralPath $Exe -Destination $RemoteSide -ToSession $session -ErrorAction Stop

    # --- 3. Verify remote hash ------------------------------------------------
    Invoke-Command -Session $session -ErrorAction Stop -ArgumentList $RemoteSide, $LocalHash -ScriptBlock {
        param($Side, $Expected)
        $ErrorActionPreference = "Stop"
        $h = (Get-FileHash -LiteralPath $Side -Algorithm SHA256).Hash
        if ($h -ne $Expected) {
            Remove-Item -LiteralPath $Side -Force -ErrorAction SilentlyContinue
            throw "Remote hash mismatch ($h != $Expected); side file deleted, nothing stopped."
        }
    }
    Write-Host "[OK] remote hash verified"

    # --- 4. Stop watchdog + processes -----------------------------------------
    Write-Host "[..] stopping $TaskName + vrconnect"
    try {
        Invoke-Command -Session $session -ErrorAction Stop -ScriptBlock $StopBlock -ArgumentList $KitPath, $TaskName
    } catch {
        Write-Host "[FAIL] $_ -- restarting watchdog on old exe" -ForegroundColor Red
        Invoke-Command -Session $session -ScriptBlock { param($t) Start-ScheduledTask -TaskName $t } -ArgumentList $TaskName
        exit 1
    }

    # --- 5. Swap --------------------------------------------------------------
    $swap = Invoke-Command -Session $session -ErrorAction Stop -ArgumentList $KitPath, $SideName -ScriptBlock {
        param($Kit, $Side)
        $ErrorActionPreference = "Stop"
        $bak = "vrconnect.$(Get-Date -Format yyyyMMddHHmmss).bak.exe"
        $cur = Join-Path $Kit "vrconnect.exe"
        Rename-Item -LiteralPath $cur -NewName $bak
        try {
            Rename-Item -LiteralPath (Join-Path $Kit $Side) -NewName "vrconnect.exe"
        } catch {
            Rename-Item -LiteralPath (Join-Path $Kit $bak) -NewName "vrconnect.exe"
            throw "Swap failed, old exe restored: $_"
        }
        @{ Bak = $bak; Since = (Get-Date).AddSeconds(-1) }
    }
    Write-Host "[OK] swapped (backup: $($swap.Bak))"

    # --- 6. Restart + health check -------------------------------------------
    Write-Host "[..] starting $TaskName, waiting for 2x 'actif (PID: X)' (<= 60 s)"
    $health = Invoke-Command -Session $session -ErrorAction Stop -ScriptBlock $WaitHealthyBlock -ArgumentList $KitPath, $TaskName, $swap.Since
    if (-not $health.Ok) {
        Write-Host "[FAIL] $($health.Reason) -- rolling back to $($swap.Bak)" -ForegroundColor Red
        Invoke-Command -Session $session -ErrorAction Stop -ScriptBlock $StopBlock -ArgumentList $KitPath, $TaskName
        $since = Invoke-Command -Session $session -ErrorAction Stop -ArgumentList $KitPath, $swap.Bak, $SideName -ScriptBlock {
            param($Kit, $Bak, $Side)
            $ErrorActionPreference = "Stop"
            Rename-Item -LiteralPath (Join-Path $Kit "vrconnect.exe") -NewName ($Side -replace '\.new\.exe$', '.failed.exe')
            Rename-Item -LiteralPath (Join-Path $Kit $Bak) -NewName "vrconnect.exe"
            (Get-Date).AddSeconds(-1)
        }
        $rb = Invoke-Command -Session $session -ErrorAction Stop -ScriptBlock $WaitHealthyBlock -ArgumentList $KitPath, $TaskName, $since
        if ($rb.Ok) {
            Write-Host "[OK] rollback done, old exe running (PID $($rb.Pid))" -ForegroundColor Yellow
        } else {
            Write-Host "[FAIL] rollback ALSO unhealthy: $($rb.Reason) -- check $ComputerName manually" -ForegroundColor Red
        }
        exit 1
    }

    # --- 7. Summary -----------------------------------------------------------
    Write-Host ""
    Write-Host "[OK] VRConnect hot-swapped on $ComputerName" -ForegroundColor Green
    Write-Host "  old exe : $($swap.Bak)"
    Write-Host "  new exe : vrconnect.exe (from $SideName)"
    Write-Host "  PID     : $($health.Pid)"
    Write-Host "  SHA256  : $LocalHash"
} finally {
    if ($session) { Remove-PSSession $session }
}
