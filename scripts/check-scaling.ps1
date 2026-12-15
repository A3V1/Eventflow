# Invoked by kubernetes.ps1 -Action CheckScaling on the isolated demo.
$ErrorActionPreference = 'Stop'
if (!(Get-Command Invoke-EventFlowKubectl -ErrorAction SilentlyContinue) -or
    (Invoke-EventFlowKubectl config current-context) -notmatch '^k3d-eventflow-') {
    throw 'Use scripts/kubernetes.ps1 -Action CheckScaling.'
}
$headers = @{ 'X-API-Key' = 'local-demo'; 'Cache-Control' = 'no-cache' }
if ($env:API_KEY) { $headers['X-API-Key'] = $env:API_KEY }
$url = 'http://127.0.0.1:8080/events'

function Get-IngestionDeployment {
    Invoke-EventFlowKubectl get deployment ingestion -o json | ConvertFrom-Json
}

function Wait-IngestionReplicas([int]$Count) {
    $deadline = [datetime]::UtcNow.AddSeconds(180)
    do {
        $deployment = Get-IngestionDeployment
        if ($deployment.spec.replicas -eq $Count -and $deployment.status.readyReplicas -eq $Count) {
            Write-Host "Ingestion has $Count ready replica(s)."
            return
        }
        Start-Sleep -Seconds 3
    } while ([datetime]::UtcNow -lt $deadline)
    Invoke-EventFlowKubectl get hpa
    throw "Timed out waiting for $Count ingestion replicas."
}

$envVars = (Get-IngestionDeployment).spec.template.spec.containers[0].env
$broker = ($envVars | Where-Object name -eq 'KAFKA_BROKERS').value
if ($broker -ne 'kafka:9092') { throw 'This test needs the default ingestion broker kafka:9092. Check KAFKA_BROKERS on deployment/ingestion.' }
Wait-IngestionReplicas 1
$ids = @()
try {
    # Only ingestion loses its broker connection. The publisher and KEDA keep
    # using Kafka so the backlog stays visible through an entire HPA interval.
    Write-Host 'Pausing consumption on events.raw while other roles keep working.'
    Invoke-EventFlowKubectl set env deployment/ingestion KAFKA_BROKERS=127.0.0.1:1
    Invoke-EventFlowKubectl rollout status deployment/ingestion --timeout=2m
    foreach ($batch in 1..3) {
        $events = @(1..80 | ForEach-Object {
            @{id=[guid]::NewGuid().ToString(); entity_id="scaling-$_"; type='product.viewed'; data=@{batch=$batch}}
        })
        $body = ConvertTo-Json -InputObject $events -Compress -Depth 5
        Invoke-RestMethod $url -Headers $headers -Method Post -ContentType 'application/json' -Body $body -TimeoutSec 10 | Out-Null
        $ids += $events.id
    }
    Write-Host 'Queued 240 events. Waiting for KEDA to request three replicas.'
    Wait-IngestionReplicas 3
    Invoke-EventFlowKubectl get hpa keda-hpa-ingestion
} finally {
    Write-Host 'Restoring the ingestion broker connection.'
    Invoke-EventFlowKubectl set env deployment/ingestion "KAFKA_BROKERS=$broker"
    Invoke-EventFlowKubectl rollout status deployment/ingestion --timeout=3m
}

# Stay below the shared API quota, even on fast hosts.
$deadline = [datetime]::UtcNow.AddSeconds(90)
foreach ($id in $ids) {
    do {
        $receipt = Invoke-RestMethod "$url/$id" -Headers $headers -TimeoutSec 5
        if ($receipt.processed_at) { break }
        if ([datetime]::UtcNow -gt $deadline) { throw "Missing receipt for $id" }
        Start-Sleep -Milliseconds 500
    } while ($true)
    Start-Sleep -Milliseconds 10
}
Write-Host 'All 240 receipts processed. Waiting for the scale-down window.'
Wait-IngestionReplicas 1
Write-Host 'PASS. Ingestion scaled from one to three replicas and back to one.'
