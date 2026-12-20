# Run directly for a disposable Compose project, or via run.cmd -Benchmark on Windows.
param([scriptblock]$Crash, [scriptblock]$Restart, [switch]$Compare, [switch]$Stress, [switch]$Recovery)
$ErrorActionPreference = 'Stop'
if ($Compare -and ($Stress -or $Recovery)) { throw 'Run -Compare separately' }
if ([bool]$Crash -ne [bool]$Restart) { throw 'Supply both process controls or neither' }
$repo = Split-Path -Parent $PSScriptRoot
$k6 = (Get-Command k6 -CommandType Application -ErrorAction Stop).Source
$run = [guid]::NewGuid().ToString('N')
$outputDir = Join-Path $repo "results/$run"
$checker = Join-Path $outputDir 'benchcheck.exe'
$compose = !$Crash
$project = "efbench$run"
$previous = @{}
foreach ($key in 'RATE_LIMIT','API_KEY','ADMIN_KEY','BENCH_DATABASE_URL','BUYERS','SALE_SKU','PACED','PARALLEL_CHECKOUTS','SUMMARY_FILE') {
    $previous[$key] = [Environment]::GetEnvironmentVariable($key)
}

function Invoke-Stack {
    & docker compose -p $project -f compose.yaml -f benchmarks/compose.yaml @args
    if ($LASTEXITCODE) { throw "Compose failed: $args" }
}

function Get-SaleSnapshot($sku, $buyers) {
    $json = & $checker -snapshot -sku $sku -buyers $buyers
    if ($LASTEXITCODE) { throw 'Failed to read pending work' }
    $json | ConvertFrom-Json
}

function Get-CacheCounter($result) {
    $metrics = Invoke-RestMethod 'http://127.0.0.1:8080/metrics' -TimeoutSec 5
    if ($metrics -match ('(?m)^eventflow_cache_total\{result="' + $result + '"\} (\S+)')) {
        return [double]$Matches[1]
    }
    # Counters only appear after their first increment.
    return 0
}

function Test-ProductRead {
    # The benchmark sells other SKUs, so this product should never change.
    $product = Invoke-RestMethod 'http://127.0.0.1:8080/products/flash' -Headers @{'X-API-Key'=$env:API_KEY} -TimeoutSec 5
    if ($product.sku -ne 'flash' -or $product.stock -ne 100) { throw 'Unexpected product during Redis check' }
}

function Send-ProductViews($sku) {
    $headers = @{'X-API-Key'=$env:API_KEY}
    foreach ($batch in 1..10) {
        $events = @(1..100 | ForEach-Object {
            @{id=[guid]::NewGuid().ToString(); entity_id=$sku; type='product.viewed'; data=@{batch=$batch; item=$_}}
        })
        $body = ConvertTo-Json -InputObject $events -Compress -Depth 5
        # Resend the final batch unchanged to exercise ID-based deduplication.
        $copies = if ($batch -eq 10) { 2 } else { 1 }
        for ($i=0; $i -lt $copies; $i++) {
            $reply = Invoke-RestMethod 'http://127.0.0.1:8080/events' -Headers $headers -Method Post -ContentType 'application/json' -Body $body -TimeoutSec 10
            if ($reply.accepted -ne 100) { throw 'Incomplete ingestion batch' }
        }
    }
}

function Invoke-Outage($role, $load, $sku, $buyers, $restartTimer) {
    # Wait for actual work in this sale before killing a process.
    $deadline = [datetime]::UtcNow.AddSeconds(20)
    do {
        Start-Sleep -Milliseconds 100
        if ($load.HasExited -or [datetime]::UtcNow -gt $deadline) { throw "Missed $role fault window" }
        $snap = Get-SaleSnapshot $sku $buyers
    } until ($snap.confirmed -ge 10)
    Write-Host "Crashing $role after $($snap.total) orders"
    if ($role -eq 'redis') { $localBefore = Get-CacheCounter local_limit }
    & $Crash $role
    try {
        $before = Get-SaleSnapshot $sku $buyers
        $pause = [Diagnostics.Stopwatch]::StartNew()
        if ($role -eq 'ingestion') { Send-ProductViews $sku }
        if ($pause.ElapsedMilliseconds -lt 4000) { Start-Sleep -Milliseconds (4000 - $pause.ElapsedMilliseconds) }
        $after = Get-SaleSnapshot $sku $buyers
        if ($role -eq 'redis') {
            $fallbacks = (Get-CacheCounter local_limit) - $localBefore
            $hits = Get-CacheCounter hit
            Test-ProductRead
            Test-ProductRead
            if ($fallbacks -le 0 -or (Get-CacheCounter hit) -ne $hits) {
                throw 'Redis fallback was not observed'
            }
        }
    } finally {
        $restartTimer.Start()
        & $Restart $role
    }
    if ($after.total -le $before.total) {
        throw "No evidence of submissions during $role outage"
    }
    if ($role -eq 'redis') {
        do {
            Test-ProductRead
            Start-Sleep -Milliseconds 150
            $newHits = (Get-CacheCounter hit) - $hits
            if ($restartTimer.Elapsed.TotalSeconds -gt 30) { throw 'No cache hit after Redis restart' }
        } until ($newHits -gt 0)
    } elseif ($role -eq 'ingestion') {
        if ($after.ingestion -ne 1000 -or $after.ingested -ne 0) { throw 'Expected 1,000 distinct pending product views' }
        do {
            Start-Sleep -Milliseconds 500
            $receipts = Get-SaleSnapshot $sku $buyers
            if ($restartTimer.Elapsed.TotalSeconds -gt 120) { throw 'Missing ingestion receipts after restart' }
        } until ($receipts.ingested -eq 1000 -and $receipts.ingestion -eq 0)
    } else {
        $stage = if ($role -in 'kafka','publisher') { 'queued' } else { $role }
        if ($after.$stage -le $before.$stage) { throw "No backlog growth at $stage during $role outage" }
    }
    return [ordered]@{
        role = $role
        ordersBeforeCrash = $snap.total
        confirmedBeforeCrash = $snap.confirmed
        admittedDuringPause = $after.total - $before.total
        queuedBeforeRestart = $after.queued
        confirmedBeforeRestart = $after.confirmed
        afterStop = $before
        beforeRestart = $after
        localLimitFallbacks = $fallbacks
        cacheHitsAfterRestart = $newHits
        productViewsProcessed = $receipts.ingested
    }
}

function Invoke-Sale([string]$name, [int]$buyers, [string]$fault = '', [string]$layout = 'single',
                     [int]$parallel = 0, [switch]$paced) {
    Write-Host "Running $name ($buyers buyers)"
    $sku = 'bench-' + [guid]::NewGuid().ToString('N')
    $keys = & $checker -prepare -sku $sku -buyers $buyers -layout $layout
    if ($LASTEXITCODE) { throw 'Failed to provision sale' }
    $env:BUYERS = "$buyers"
    $env:SALE_SKU = $keys
    $env:PACED = if ($fault -or $paced) { '1' } else { '0' }
    $env:PARALLEL_CHECKOUTS = "$parallel"
    $env:SUMMARY_FILE = "$outputDir/$name-k6.json"
    $outage = $null
    $restartTimer = [Diagnostics.Stopwatch]::new()
    $window = @{}
    if ($env:OS -eq 'Windows_NT') { $window.WindowStyle = 'Hidden' }
    $load = Start-Process -FilePath $k6 -ArgumentList 'run --quiet --no-usage-report benchmarks/orders.js' -WorkingDirectory $repo -PassThru @window -RedirectStandardError "$outputDir/$name.log"
    try {
        # Windows PowerShell needs the handle retained to read ExitCode after exit.
        $null = $load.Handle
        if ($fault) { $outage = Invoke-Outage $fault $load $sku $buyers $restartTimer }
        $load.WaitForExit()
        if ($load.ExitCode -ne 0) {
            Get-Content "$outputDir/$name.log" -Tail 10 | Out-Host
            throw "k6 failed for $name"
        }
    } finally {
        if (!$load.HasExited) { $load.Kill() }
    }
    # Waiting for a broker or worker to restart can outlast k6 itself.
    $loadFinished = $load.ExitTime.ToUniversalTime()
    $http = Get-Content $env:SUMMARY_FILE -Raw | ConvertFrom-Json
    $retries = if ($parallel) { $http.busyRetries + $http.connectionRetries } else { 0 }
    if ($http.requests -ne ($buyers + $retries) -or $http.failedRequests -ne $retries -or
        $http.accepted -ne $buyers -or ($parallel -and $http.concurrency -ne 32 * $parallel)) {
        throw "Unexpected HTTP results in $name. See $env:SUMMARY_FILE"
    }
    $audit = & $checker -sku $sku -buyers $buyers -layout $layout
    if ($LASTEXITCODE) { throw "Audit failed for $name" }
    $postLoadMs = [long]([datetime]::UtcNow - $loadFinished).TotalMilliseconds
    if ($outage) { $outage.restartToAuditMs = $restartTimer.ElapsedMilliseconds }
    $report = [ordered]@{ name=$name; layout=$layout; k6=$http; audit=($audit | ConvertFrom-Json); outage=$outage; postLoadAuditMs=$postLoadMs }
    $report | ConvertTo-Json -Depth 6 | Set-Content "$outputDir/$name.json" -Encoding utf8
    $latency = if ($parallel) { $http.checkoutMs } else { $http.httpMs }
    [pscustomobject]@{
        name = $name
        buyers = $buyers
        maxConcurrent = $http.vus * [math]::Max(1,$parallel)
        accepted = $http.accepted
        busyRetries = [int]$http.busyRetries
        connectionRetries = [int]$http.connectionRetries
        buyersRetried = [int]$http.buyersRetried
        acceptedPerSecond = if ($parallel) { $http.acceptedPerSecond } else { $http.requestsPerSecond }
        checkoutP95Ms = $latency.'p(95)'
        checkoutP99Ms = $latency.'p(99)'
        decisionsPerSecond = $report.audit.TerminalPerSecond
        decisionP95Ms = $report.audit.TerminalMs[1]
        decisionP99Ms = $report.audit.TerminalMs[2]
        postLoadAuditMs = $postLoadMs
        restartToAuditMs = $outage.restartToAuditMs
        admittedDuringPause = $outage.admittedDuringPause
    } | Export-Csv "$outputDir/summary.csv" -Append -NoTypeInformation -Encoding utf8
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
        try {
            Invoke-RestMethod 'http://127.0.0.1:8080/dashboard' -Headers @{'X-API-Key'=$env:API_KEY} -TimeoutSec 5 | Out-Null
            break
        }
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
    } elseif ($Stress -or $Recovery) {
        if ($Stress) {
            foreach ($width in 1,8,32,64) {
                Invoke-Sale "stress-$(32 * $width)" 8192 -parallel $width
            }
        }
        if ($Recovery) {
            Invoke-Sale 'paced-control' 1000 -paced
            foreach ($role in 'redis','publisher','inventory','payment','order','notification','ingestion','kafka') {
                Invoke-Sale "crash-$role" 1000 $role
            }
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
