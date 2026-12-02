#Requires -Version 5.1
# soak-check.ps1 -- PASS/FAIL report for a running or finished soak, from the dev PC over WinRM.
# ASCII-only, PowerShell 5.1. Rules and protocol: Alison-docs docs/vrconnect/tests/SOAK-PROTOCOL.md
#
#   .\tools\soak-check.ps1 -KitPath "<kit on target>" [-SoakLog "<log>"] [-Since "2026-11-30 15:53"]
#                          [-NoTablet] [-BleGapMin 30] [-ComputerName MINI-PC-ALISON]
#
# Exit code 0 = PASS, 1 = FAIL. Every FAIL must become a row in the soak's incident table.

param(
    [string]$ComputerName = "MINI-PC-ALISON",
    [Parameter(Mandatory = $true)][string]$KitPath,
    [string]$SoakLog = "",
    [string]$Since = "",          # default: last '--- start' line of the soak log
    [int]$BleGapMin = 30,         # ble=0 longer than this = FAIL (tablet expected connected)
    [switch]$NoTablet,            # soak without tablet: skip the BLE gap rule
    [int]$IntervalSec = 900,      # logger sampling interval
    [int]$MinFreeDiskPct = 10
)

if (-not $SoakLog) { $SoakLog = Join-Path (Split-Path $KitPath -Parent) "soak.log" }

# ---- 1. Collect raw data on the target (read-only) ------------------------------------------
$raw = Invoke-Command -ComputerName $ComputerName -ArgumentList $KitPath, $SoakLog -ScriptBlock {
    param($Kit, $Soak)
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $pattern = 'processing stalled|Background archive failed|Archive created: archive_|\[ERROR'
    $hits = New-Object System.Collections.Generic.List[string]
    $logDir = Join-Path $Kit "logs"
    foreach ($f in Get-ChildItem $logDir -Filter 'vrconnect-*.log' -ErrorAction SilentlyContinue) {
        Select-String -Path $f.FullName -Pattern $pattern | ForEach-Object { $hits.Add($_.Line) }
    }
    foreach ($z in Get-ChildItem (Join-Path $logDir "archive") -Filter 'vrconnect-*.zip' -ErrorAction SilentlyContinue) {
        $zip = [System.IO.Compression.ZipFile]::OpenRead($z.FullName)
        try {
            foreach ($e in $zip.Entries) {
                $r = New-Object System.IO.StreamReader($e.Open())
                try { while ($null -ne ($l = $r.ReadLine())) { if ($l -match $pattern) { $hits.Add($l) } } }
                finally { $r.Dispose() }
            }
        } finally { $zip.Dispose() }
    }
    $crashes = @(Get-WinEvent -FilterHashtable @{ LogName = 'Application'; Id = 1000; StartTime = (Get-Date).AddDays(-30) } -ErrorAction SilentlyContinue |
        Where-Object { $_.Message -match 'Vital\.exe|vrconnect\.exe' } |
        ForEach-Object { "{0:yyyy-MM-dd HH:mm:ss}|{1}" -f $_.TimeCreated, $(if ($_.Message -match 'Vital\.exe') { 'Vital.exe' } else { 'vrconnect.exe' }) })
    $drive = Get-PSDrive ($Kit.Substring(0, 1))
    [pscustomobject]@{
        Now      = (Get-Date).ToString('yyyy-MM-dd HH:mm:ss')
        Soak     = @(Get-Content $Soak -ErrorAction SilentlyContinue)
        Hits     = $hits.ToArray()
        Crashes  = $crashes
        DataDirs = @(Get-ChildItem (Join-Path $Kit "data\vrconnect\recording\data") -Directory -ErrorAction SilentlyContinue | ForEach-Object { $_.Name })
        FreePct  = [math]::Round(100 * $drive.Free / ($drive.Free + $drive.Used), 1)
    }
}

# ---- 2. Parse soak samples (accepts 'yyyy-MM-dd HH:mm' and legacy 'HH:mm' lines) ----------
$now = [datetime]$raw.Now
$samples = New-Object System.Collections.Generic.List[object]
$base = $null; $prev = $null; $starts = @()
foreach ($line in $raw.Soak) {
    if ($line -match '^--- start (\d{4}-\d\d-\d\d \d\d:\d\d)') {
        $base = [datetime]$Matches[1]; $prev = $base; $starts += $base; continue
    }
    if ($line -notmatch '^(?:(\d{4}-\d\d-\d\d) )?(\d\d:\d\d) pid=(\S*) vital=(\d+) last_proc=(\S+).*?\|\s*(.*)$') { continue }
    if ($Matches[1]) { $t = [datetime]"$($Matches[1]) $($Matches[2])" }
    elseif ($prev) {
        $t = [datetime]"$($prev.ToString('yyyy-MM-dd')) $($Matches[2])"
        if ($t -lt $prev) { $t = $t.AddDays(1) }
    } else { continue }
    $prev = $t
    $s = [ordered]@{ T = $t; Pid = $Matches[3]; Vital = [int]$Matches[4]; LastProc = $Matches[5] }
    foreach ($kv in [regex]::Matches($Matches[6], '(\w+)=(\d+)')) { $s[$kv.Groups[1].Value] = [int]$kv.Groups[2].Value }
    $samples.Add([pscustomobject]$s)
}
$from = if ($Since) { [datetime]$Since } elseif ($starts.Count) { $starts[-1] } else { $now.AddDays(-1) }
$win = @($samples | Where-Object { $_.T -ge $from })

# ---- 3. Rules -----------------------------------------------------------------------------
$results = New-Object System.Collections.Generic.List[object]
function Add-Result($Id, $Name, $Fails) {
    $f = @($Fails | Where-Object { $_ })
    $results.Add([pscustomobject]@{ Id = $Id; Rule = $Name; Status = $(if ($f.Count) { 'FAIL' } else { 'PASS' }); Evidence = $f })
}
function Fmt($t) { $t.ToString('MM-dd HH:mm') }

# R1 logger alive and data present
$r1 = @()
if (-not $win.Count) { $r1 += "no sample since $(Fmt $from) (wrong -SoakLog or logger not started)" }
elseif (($now - $win[-1].T).TotalSeconds -gt (2 * $IntervalSec + 120)) { $r1 += "last sample $(Fmt $win[-1].T), logger stale" }
Add-Result 'R1' 'Soak logger alive' $r1

# R2 build frozen: VRConnect PID never changes
$r2 = @(); for ($i = 1; $i -lt $win.Count; $i++) {
    if ($win[$i].Pid -ne $win[$i - 1].Pid) { $r2 += "$(Fmt $win[$i].T) vrconnect pid $($win[$i-1].Pid) -> $($win[$i].Pid)" } }
Add-Result 'R2' 'VRConnect not restarted (freeze rule)' $r2

# R3 exactly one VitalRecorder
function Get-Runs($Bad) {   # consecutive bad samples -> "from X to Y (n samples)"
    $out = @(); $runStart = $null; $runLast = $null; $n = 0
    foreach ($s in ($win + @($null))) {
        if ($s -and (& $Bad $s)) { if (-not $runStart) { $runStart = $s; $n = 0 }; $runLast = $s; $n++ }
        elseif ($runStart) { $out += "$(Fmt $runStart.T) -> $(Fmt $runLast.T) ($n sample(s), e.g. $(& $Bad $runStart))"; $runStart = $null }
    }
    $out
}
$r3 = Get-Runs { param($s) if ($s.Vital -ne 1) { "vital=$($s.Vital)" } }
Add-Result 'R3' 'Exactly one Vital.exe' $r3

# R4 BLE gaps (consecutive ble=0 samples)
$r4 = @()
if (-not $NoTablet) {
    $gapStart = $null
    foreach ($s in ($win + @([pscustomobject]@{ T = $now; ble = 1 }))) {
        if ($s.ble -eq 0) { if (-not $gapStart) { $gapStart = $s.T } }
        elseif ($gapStart) {
            $min = [int]($s.T - $gapStart).TotalMinutes
            if ($min -ge $BleGapMin) { $r4 += "ble=0 from $(Fmt $gapStart) to $(Fmt $s.T) (~{0:N1} h)" -f ($min / 60) }
            $gapStart = $null
        }
    }
}
Add-Result 'R4' $(if ($NoTablet) { 'BLE gaps (skipped: -NoTablet)' } else { "No ble=0 gap >= $BleGapMin min" }) $r4

# R5 health flags (OS + pipeline)
$r5 = Get-Runs { param($s) if ($s.sio -eq 0 -or $s.flow -eq 0 -or $s.vr -eq 0 -or $s.disk -eq 0 -or $s.wd_vr -eq 0 -or $s.wd_gate -eq 0 -or $null -eq $s.sio) {
    "sio=$($s.sio) flow=$($s.flow) vr=$($s.vr) disk=$($s.disk) wd_vr=$($s.wd_vr) wd_gate=$($s.wd_gate)" } }
Add-Result 'R5' 'Health flags sio/flow/vr/disk/wd all 1' $r5

# R6 processing fresh (last_proc within 5 min of the sample)
$r6 = @(foreach ($s in $win) {
    if ($s.LastProc -notmatch '^\d\d:\d\d:\d\d$') { "$(Fmt $s.T) last_proc=$($s.LastProc)"; continue }
    $lp = [datetime]"$($s.T.ToString('yyyy-MM-dd')) $($s.LastProc)"; if ($lp -gt $s.T.AddMinutes(1)) { $lp = $lp.AddDays(-1) }
    if (($s.T - $lp).TotalMinutes -gt 5) { "$(Fmt $s.T) last_proc=$($s.LastProc) (stale)" } })
Add-Result 'R6' 'Processing fresh (< 5 min)' $r6

# R7/R8 log lines in the window
$hitsWin = @($raw.Hits | Where-Object { $_ -match '^\[(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)' -and [datetime]$Matches[1] -ge $from })
Add-Result 'R7' 'No processing stalled / archive failed' @($hitsWin | Where-Object { $_ -match 'processing stalled|Background archive failed' } | Select-Object -First 5)
Add-Result 'R8' 'No other [ERROR] in VRConnect log' @($hitsWin | Where-Object { $_ -match '\[ERROR' -and $_ -notmatch 'processing stalled' } | Select-Object -First 5)

# R9 one archive per midnight crossed
$r9 = @(); $d = $from.Date.AddDays(1)
while ($d -le $now) {
    $prevDay = $d.AddDays(-1).ToString('yyyyMMdd')
    if (-not ($hitsWin | Where-Object { $_ -match "Archive created: archive_$prevDay" })) {
        if (($now - $d).TotalMinutes -gt 15) { $r9 += "no 'Archive created: archive_$prevDay' after midnight $($d.ToString('MM-dd'))" } }
    $d = $d.AddDays(1)
}
Add-Result 'R9' 'Previous day archived after each midnight' $r9

# R10 data folder holds only today (skip 00:00-00:15 while the zip runs)
$r10 = @()
if ($now.TimeOfDay.TotalMinutes -gt 15) {
    $extra = @($raw.DataDirs | Where-Object { $_ -ne $now.ToString('yyyyMMdd') })
    if ($extra.Count) { $r10 += "data\ also holds: $($extra -join ', ')" } }
Add-Result 'R10' 'data\ holds only today' $r10

# R11 app crashes (Windows Application Error 1000)
$r11 = @($raw.Crashes | Where-Object { [datetime]($_.Split('|')[0]) -ge $from } | ForEach-Object { "$($_.Split('|')[0]) APPCRASH $($_.Split('|')[1])" })
Add-Result 'R11' 'No Vital.exe / vrconnect.exe crash' $r11

# R12 disk
Add-Result 'R12' "Free disk >= $MinFreeDiskPct %" @($(if ($raw.FreePct -lt $MinFreeDiskPct) { "free $($raw.FreePct) %" }))

# ---- 4. Report ----------------------------------------------------------------------------
$dur = if ($win.Count) { $win[-1].T - $win[0].T } else { New-TimeSpan }
$midnights = [math]::Max(0, ($now.Date - $from.Date).Days)
Write-Host ("Soak {0}  window {1} -> {2}  ({3:N1} h, {4} samples, {5} midnight(s))" -f $ComputerName, (Fmt $from), (Fmt $now), $dur.TotalHours, $win.Count, $midnights)
if ($win.Count) { Write-Host ("Last : {0}  pid={1} vital={2} ble={3} ok={4}" -f (Fmt $win[-1].T), $win[-1].Pid, $win[-1].Vital, $win[-1].ble, $win[-1].ok) }
foreach ($r in $results) {
    $c = if ($r.Status -eq 'PASS') { 'Green' } else { 'Red' }
    Write-Host ("[{0}] {1,-4} {2}" -f $r.Status, $r.Id, $r.Rule) -ForegroundColor $c
    $r.Evidence | Select-Object -First 6 | ForEach-Object { Write-Host "         $_" }
    if ($r.Evidence.Count -gt 6) { Write-Host "         ... +$($r.Evidence.Count - 6) more" }
}
$failed = @($results | Where-Object Status -eq 'FAIL').Count
if ($failed) { Write-Host "VERDICT: FAIL ($failed rule(s)) -- one incident row per FAIL (SOAK-PROTOCOL.md)" -ForegroundColor Red; exit 1 }
Write-Host "VERDICT: PASS" -ForegroundColor Green; exit 0
