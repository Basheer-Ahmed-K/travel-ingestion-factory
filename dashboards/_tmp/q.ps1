param(
    [Parameter(Mandatory = $true)][string]$SqlFile,
    [int]$MaxRows = 40,
    [int]$MaxCell = 60
)
# Runs every statement in $SqlFile (statements separated by a line containing only ';;')
# in parallel via `databricks experimental aitools tools query` and prints compact results.
$ErrorActionPreference = 'Continue'
$env:DATABRICKS_WAREHOUSE_ID = '0da58d1493a4ab98'
$utf8 = New-Object System.Text.UTF8Encoding($false)
$dir = Split-Path -Parent $SqlFile
$work = Join-Path $dir 'qwork'
New-Item -ItemType Directory -Force -Path $work | Out-Null
Get-ChildItem -LiteralPath $work -Filter '*.sql' | Remove-Item -Force
$text = [IO.File]::ReadAllText($SqlFile)
$stmts = @($text -split '(?m)^;;\s*$' | ForEach-Object { $_.Trim() } | Where-Object { $_ -ne '' })
$cli = @()
for ($i = 0; $i -lt $stmts.Count; $i++) {
    $f = Join-Path $work ('{0:D2}.sql' -f ($i + 1))
    [IO.File]::WriteAllText($f, $stmts[$i], $utf8)
    $cli += @('--file', $f)
}
if ($stmts.Count -eq 1) { $cli += @('SELECT 1 AS _pad') }
$outFile = Join-Path $work 'out.json'
$errFile = Join-Path $work 'err.txt'
& databricks experimental aitools tools query @cli --output json -p hackathon 2> $errFile | Out-File -FilePath $outFile -Encoding utf8
$raw = [IO.File]::ReadAllText($outFile)
try { $res = $raw | ConvertFrom-Json } catch { Write-Output "JSON parse failed"; Get-Content $errFile; Write-Output $raw; exit 1 }
$n = 0
foreach ($r in $res) {
    $n++
    if ($n -gt $stmts.Count) { break }
    $rowCount = 0
    if ($r.rows) { $rowCount = @($r.rows).Count }
    Write-Output ("### [{0}] state={1} rows={2} ms={3}" -f $n, $r.state, $rowCount, $r.elapsed_ms)
    $firstLine = ($stmts[$n - 1] -split "`n")[0]
    Write-Output ("    sql: " + $firstLine.Substring(0, [Math]::Min(150, $firstLine.Length)))
    if ($r.state -ne 'SUCCEEDED') { Write-Output ("    ERROR: " + ($r.error | Out-String).Trim()); continue }
    Write-Output ("    " + ($r.columns -join ' | '))
    $k = 0
    foreach ($row in @($r.rows)) {
        $k++
        if ($k -gt $MaxRows) { Write-Output "    ..."; break }
        $cells = @()
        foreach ($c in @($row)) {
            $s = [string]$c
            if ($s.Length -gt $MaxCell) { $s = $s.Substring(0, $MaxCell) + '~' }
            $cells += $s
        }
        Write-Output ("    " + ($cells -join ' | '))
    }
}
