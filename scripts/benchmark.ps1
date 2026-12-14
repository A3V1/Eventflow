# Run directly for a disposable Compose project, or via run.cmd -Benchmark on Windows.
param([scriptblock]$Crash, [scriptblock]$Restart, [switch]$Compare)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
$k6 = (Get-Command k6 -CommandType Application -ErrorAction Stop).Source
$run = [guid]::NewGuid().ToString('N')
$outputDir = Join-Path $repo "results/$run"
$checker = Join-Path $outputDir 'benchcheck.exe'
$compose = !$Crash
$project = "efbench$run"
$previous = @{}
foreach ($key in 'RATE_LIMIT','API_KEY','ADMIN_KEY','BENCH_DATABASE_URL','BUYERS','SALE_SKU','PACED','SUMMARY_FILE') {
    $previous[$key] = [Environment]::GetEnvironmentVariable($key)
}

function Invoke-Stack {
    & docker compose -p $project -f compose.yaml -f benchmarks/compose.yaml @args
    if ($LASTEXITCODE) { throw "Compose failed: $args" }
}

function Get-SaleSnapshot {
    Invoke-RestMethod 'http://127.0.0.1:8080/dashboard' -Headers @{'X-API-Key'=$env:API_KEY} -TimeoutSec 5
}

function Invoke-Outage($role, $load, $baseline) {
    # Wait for actual work in this sale before killing a process.
    $deadline = [datetime]::UtcNow.AddSeconds(20)
    do {
        Start-Sleep -Milliseconds 100
        if ($load.HasExited -or [datetime]::UtcNow -gt $deadline) { throw "Missed $role fault window" }
        $snap = Get-SaleSnapshot
    } until ($snap.confirmed -ge $baseline.confirmed + 10)
    Write-Host "Crashing $role after $($snap.total - $baseline.total) orders"
    & $Crash $role
    try {
        $before = Get-SaleSnapshot
        Start-Sleep -Seconds 4
        $after = Get-SaleSnapshot
    } finally {
        & $Restart $role
    }
    if ($after.total -le $before.total -or ($role -eq 'kafka' -and $after.queued -eq 0)) {
        throw "No evidence of submissions during $role outage"
    }
    return [ordered]@{
        role = $role
        ordersBeforeCrash = $snap.total - $baseline.total
        confirmedBeforeCrash = $snap.confirmed - $baseline.confirmed
        admittedDuringPause = $after.total - $before.total
        queuedBeforeRestart = $after.queued
        confirmedBeforeRestart = $after.confirmed - $baseline.confirmed
    }
}

function Invoke-Sale([string]$name, [int]$buyers, [string]$fault = '', [string]$layout = 'single') {
    Write-Host "Running $name ($buyers buyers)"
    $sku = 'bench-' + [guid]::NewGuid().ToString('N')
    $keys = & $checker -prepare -sku $sku -buyers $buyers -layout $layout
    if ($LASTEXITCODE) { throw 'Failed to provision sale' }
    $env:BUYERS = "$buyers"
    $env:SALE_SKU = $keys
    $env:PACED = if ($fault) { '1' } else { '0' }
    $env:SUMMARY_FILE = "$outputDir/$name-k6.json"
    $baseline = Get-SaleSnapshot
    $outage = $null
    $window = @{}
    if ($env:OS -eq 'Windows_NT') { $window.WindowStyle = 'Hidden' }
    $load = Start-Process -FilePath $k6 -ArgumentList 'run --quiet --no-usage-report benchmarks/orders.js' -WorkingDirectory $repo -PassThru @window -RedirectStandardError "$outputDir/$name.log"
    try {
        # Windows PowerShell needs the handle retained to read ExitCode after exit.
        $null = $load.Handle
        if ($fault) { $outage = Invoke-Outage $fault $load $baseline }
        $load.WaitForExit()
        if ($load.ExitCode -ne 0) {
            Get-Content "$outputDir/$name.log" -Tail 10 | Out-Host
            throw "k6 failed for $name"
        }
    } finally {
        if (!$load.HasExited) { $load.Kill() }
    }
    $http = Get-Content $env:SUMMARY_FILE -Raw | ConvertFrom-Json
    if ($http.requests -ne $buyers -or $http.accepted -ne $buyers) { throw "Missing checkouts in $name" }
    $audit = & $checker -sku $sku -buyers $buyers -layout $layout
    if ($LASTEXITCODE) { throw "Audit failed for $name" }
    $report = [ordered]@{ name=$name; layout=$layout; k6=$http; audit=($audit | ConvertFrom-Json); outage=$outage }
    $report | ConvertTo-Json -Depth 6 | Set-Content "$outputDir/$name.json" -Encoding utf8
    Write-Host "PASS $name, $($report.audit.Confirmed) confirmed, $($report.audit.SoldOut) sold out, $([math]::Round($report.audit.TerminalPerSecond,1)) outcomes/s"
}

Push-Location $repo
try {
    New-Item -ItemType Directory -Path $outputDir | Out-Null
    Write-Host "Benchmark reports: $outputDir"
    & go build -buildvcs=false -o $checker ./cmd/benchcheck
    if ($LASTEXITCODE) { throw 'Cannot build database checker' }
    if ($compose) {
        $env:RATE_LIMIT = '20000'
        $env:API_KEY = [guid]::NewGuid().ToString('N')
        $env:ADMIN_KEY = [guid]::NewGuid().ToString('N')
        $env:BENCH_DATABASE_URL = 'postgres://eventflow:local@127.0.0.1:55440/eventflow?sslmode=disable'
        Invoke-Stack up -d --build gateway publisher inventory payment order notification ingestion
        $Crash = { param($role) Invoke-Stack kill $role | Out-Host }
        $Restart = { param($role) Invoke-Stack start $role | Out-Host }
    }
    $deadline = [datetime]::UtcNow.AddMinutes(2)
    while ($true) {
        try { Get-SaleSnapshot | Out-Null; break }
        catch { if ([datetime]::UtcNow -gt $deadline) { throw }; Start-Sleep -Seconds 1 }
    }
    Invoke-Sale warmup 20
    if ($Compare) {
        # Reverse the sequence to reduce bias from cache warm-up and database growth.
        $trial = 0
        foreach ($layout in 'single','shared','spread','spread','shared','single') {
            $trial++
            Invoke-Sale "trial-$trial-$layout" 10000 -layout $layout
        }
    } else {
        foreach ($size in 100,1000,10000) { Invoke-Sale "sale-$size" $size }
        foreach ($role in 'payment','kafka') { Invoke-Sale "crash-$role" 1000 $role }
    }
} finally {
    try {
        if ($compose) { Invoke-Stack down -v --rmi local }
    } finally {
        foreach ($key in $previous.Keys) { [Environment]::SetEnvironmentVariable($key,$previous[$key]) }
        Pop-Location
    }
}
