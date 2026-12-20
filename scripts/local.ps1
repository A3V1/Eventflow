# Runs the workspace-local portable Windows distribution. No system services.
param([switch]$Benchmark, [switch]$Compare, [switch]$Stress, [switch]$Recovery,
      [switch]$Smoke, [switch]$NoBrowser, [switch]$Stop)
$ErrorActionPreference = 'Stop'
if ($Compare -and ($Stress -or $Recovery)) { throw 'Run -Compare separately' }
if ($Compare -or $Stress -or $Recovery) { $Benchmark = $true }
$root = Split-Path -Parent $PSScriptRoot
$tools = Join-Path $root '.tools'
$data = 'native'
if ($Benchmark) {
    if ($Smoke -or $Stop) { throw 'Use -Benchmark on its own' }
    $data = 'bench-' + [guid]::NewGuid().ToString('N')
    $env:RATE_LIMIT = '20000'
    $env:TRACE_URL = ''
    $env:PATH = "$tools\go\bin;$tools\k6-v1.3.0-windows-amd64;$env:PATH"
}
$signal = Join-Path $tools "$data\workers.signal"
if ($Stop) {
    if (Test-Path -LiteralPath $signal) {
        [System.IO.File]::WriteAllText($signal, 'stop')
    }
    Write-Host 'Stop requested. The launcher will shut down the local stack.'
    return
}
Push-Location $tools
$children = [System.Collections.Generic.List[System.Diagnostics.Process]]::new()
$postgres = $null
$running = $false
$byRole = @{}
function Start-FlowProcess([string]$Name,[string]$File,[string]$Arguments) {
    $child = Start-Process -WindowStyle Hidden -FilePath $File -ArgumentList $Arguments -PassThru -WorkingDirectory $tools -RedirectStandardOutput "$tools/$data/$Name.log" -RedirectStandardError "$tools/$data/$Name.err"
    if ($byRole.ContainsKey($Name)) {
        $children[$children.IndexOf($byRole[$Name])] = $child
    } else {
        $children.Add($child)
    }
    $byRole[$Name] = $child
}
function Assert-FlowRunning {
    foreach ($child in $children) {
        if ($child.HasExited) { throw "Process $($child.Id) exited. Check $tools\$data logs." }
    }
}
function Wait-FlowPort([int]$Port) {
    for ($i = 0; $i -lt 120; $i++) {
        Assert-FlowRunning
        $client = [System.Net.Sockets.TcpClient]::new()
        try { $client.Connect('127.0.0.1',$Port); return } catch { Start-Sleep -Milliseconds 500 } finally { $client.Dispose() }
    }
    throw "Timed out on port $Port"
}
try {
    $env:TEMP = $tools
    $env:TMP = $tools
    $env:GOCACHE = "$tools\cache"
    $env:GOMODCACHE = "$tools\mod"
    $java = (Get-ChildItem -Path 'jdk-17*-jre/bin/java.exe' | Select-Object -First 1).FullName
    $redis = Join-Path $tools 'redis-server-5.0.14.1-windows-amd64.exe'
    $kafka = 'kafka_2.13-3.9.1'
    if (!$java -or !(Test-Path $redis) -or !(Test-Path $kafka) -or !(Test-Path 'pg/bin/postgres.exe')) {
        throw 'Missing workspace-local dependencies. Use docker compose up --build in a fresh checkout.'
    }
    if (!(Test-Path $data)) { New-Item -ItemType Directory $data | Out-Null }
    foreach ($port in (55440,56379,59092,59093) + (8080..8086)) {
        $probe = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback,$port)
        try { $probe.Start() } catch { throw "Port $port is busy. Stop the other instance first." } finally { $probe.Stop() }
    }
    Write-Host 'Building EventFlow...'
    Push-Location $root
    try {
        & .tools/go/bin/go.exe build -buildvcs=false -o .tools/service.exe ./cmd/eventflow
        if ($LASTEXITCODE) { throw 'Go build failed' }
    } finally { Pop-Location }

    if (!(Test-Path "$data/password")) { [guid]::NewGuid().ToString('N') | Set-Content -Encoding ascii $data/password }
    $secret = (Get-Content -Raw $data/password).Trim()
    $env:DATABASE_URL = "postgres://postgres:$secret@127.0.0.1:55440/postgres?sslmode=disable&pool_max_conns=10"
    $env:REDIS_ADDR = '127.0.0.1:56379'
    $env:KAFKA_BROKERS = '127.0.0.1:59092'
    if (!$env:API_KEY) { $env:API_KEY = 'local-demo' }
    if (!$env:ADMIN_KEY) { $env:ADMIN_KEY = 'local-admin' }
    if (!(Test-Path "$data/postgres/PG_VERSION")) {
        & .\pg\bin\initdb.exe -D $data/postgres -U postgres -A scram-sha-256 --pwfile=$data/password -E UTF8 --locale=C
        if ($LASTEXITCODE) { throw 'Database initialization failed' }
    }
    $postgres = Start-Process -WindowStyle Hidden -FilePath .\pg\bin\postgres.exe -WorkingDirectory $tools -ArgumentList "-D $data/postgres -h 127.0.0.1 -p 55440" -PassThru -RedirectStandardError $data/postgres.log
    Wait-FlowPort 55440
    & .\service.exe migrate
    if ($LASTEXITCODE) { throw 'Database migration failed' }
    $redisArgs = "--bind 127.0.0.1 --port 56379 --dir $data --save `"`""
    Start-FlowProcess redis $redis $redisArgs
    Wait-FlowPort 56379
    @"
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:59093
listeners=PLAINTEXT://127.0.0.1:59092,CONTROLLER://127.0.0.1:59093
advertised.listeners=PLAINTEXT://127.0.0.1:59092
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$data/kafka
offsets.topic.replication.factor=1
broker.heartbeat.interval.ms=1000
broker.session.timeout.ms=5000
group.initial.rebalance.delay.ms=0
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
auto.create.topics.enable=false
"@ | Set-Content -Encoding ascii $data/server.properties
    $javaArgs = @('-Xms128m','-Xmx512m',"-Djava.io.tmpdir=$data","-Dkafka.logs.dir=$data","-Dlog4j.configuration=file:$kafka/config/log4j.properties",'-cp',"$kafka/libs/*")
    if (!(Test-Path "$data/kafka/meta.properties")) {
        & $java @javaArgs kafka.tools.StorageTool format -t MkU3OEVBNTcwNTJENDM2Qk -c $data/server.properties > $data/format.log
        if ($LASTEXITCODE) { throw 'Kafka initialization failed' }
    }
    Write-Host 'Starting Apache Kafka and preparing topics...'
    Start-FlowProcess kafka $java (($javaArgs -join ' ') + " kafka.Kafka $data/server.properties")
    Wait-FlowPort 59092
    & .\service.exe topics
    if ($LASTEXITCODE) { throw 'Topic creation failed' }
    $port = 8080
    $ports = @{}
    $env:EVENTFLOW_STOP_FILE = $signal
    'run' | Set-Content -Encoding ascii -LiteralPath $env:EVENTFLOW_STOP_FILE
    $running = $true
    foreach ($role in 'gateway','publisher','inventory','payment','order','notification','ingestion') {
        $ports[$role] = $port
        $env:ADDR = "127.0.0.1:$port"
        Start-FlowProcess $role "$tools\service.exe" $role
        $port++
    }
    Wait-FlowPort 8080
    Write-Host 'EventFlow is running. Dashboard: http://127.0.0.1:8080/  Press Ctrl+C to stop.'
    if ($Benchmark) {
        $env:BENCH_DATABASE_URL = $env:DATABASE_URL
        & "$PSScriptRoot\benchmark.ps1" -Compare:$Compare -Stress:$Stress -Recovery:$Recovery -Crash {
            param($role)
            $child = $byRole[$role]
            $child.Kill()
            if (!$child.WaitForExit(5000)) { throw "Failed to stop $role" }
        } -Restart {
            param($role)
            if ($role -eq 'kafka') {
                Start-FlowProcess kafka $java (($javaArgs -join ' ') + " kafka.Kafka $data/server.properties")
                Wait-FlowPort 59092
            } elseif ($role -eq 'redis') {
                Start-FlowProcess redis $redis $redisArgs
                Wait-FlowPort 56379
            } else {
                $env:ADDR = "127.0.0.1:$($ports[$role])"
                Start-FlowProcess $role "$tools\service.exe" $role
                Wait-FlowPort $ports[$role]
            }
        }
        Assert-FlowRunning
    } elseif ($Smoke) {
        & "$PSScriptRoot\smoke.ps1"
        Assert-FlowRunning
    } else {
        if (!$NoBrowser) {
            try { Start-Process 'http://127.0.0.1:8080/' }
            catch { Write-Warning 'Open http://127.0.0.1:8080/ in your browser.' }
        }
        while ($true) {
            if ([System.IO.File]::ReadAllText($signal).Trim() -eq 'stop') { break }
            Assert-FlowRunning
            if ($postgres.HasExited) { throw 'PostgreSQL stopped' }
            Start-Sleep -Seconds 2
        }
    }
} finally {
    if ($running) {
        [System.IO.File]::WriteAllText($env:EVENTFLOW_STOP_FILE, 'stop')
        $deadline = [datetime]::UtcNow.AddSeconds(8)
        for ($i=2; $i -lt $children.Count; $i++) {
            $remaining = [int]($deadline - [datetime]::UtcNow).TotalMilliseconds
            if ($remaining -gt 0) { [void]$children[$i].WaitForExit($remaining) }
        }
    }
    for ($i=$children.Count-1; $i -ge 0; $i--) {
        if (!$children[$i].HasExited) { Stop-Process -InputObject $children[$i] -ErrorAction SilentlyContinue }
    }
    if ($postgres -and !$postgres.HasExited) {
        & .\pg\bin\pg_ctl.exe -D $data/postgres -m fast -t 10 stop
    }
    Pop-Location
}
