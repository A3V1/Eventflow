param([string]$ApiKey = $env:API_KEY)

$ErrorActionPreference = 'Stop'
if (!$ApiKey) { $ApiKey = 'local-demo' }
$gateway = 'http://127.0.0.1:8080'
$grafana = 'http://127.0.0.1:3000'
$prometheus = 'http://127.0.0.1:9090'
$jaeger = 'http://127.0.0.1:16686'

function Wait-MonitoringCheck([string]$Description, [scriptblock]$Check) {
    $until = [datetime]::UtcNow.AddSeconds(60)
    do {
        try {
            $result = & $Check
            if ($result) { return $result }
            $reason = 'waiting for data'
        } catch {
            $reason = $_.Exception.Message
        }
        Start-Sleep -Seconds 2
    } while ([datetime]::UtcNow -lt $until)
    throw "Timed out checking $Description ($reason)"
}

# Query through Grafana to check the provisioned data source as well as PromQL.
function Read-GrafanaQuery([string]$Expression) {
    $q = [uri]::EscapeDataString($Expression)
    $url = "$grafana/api/datasources/proxy/uid/eventflow-prom/api/v1/query?query=$q"
    $response = Invoke-RestMethod $url -TimeoutSec 5
    if ($response.status -ne 'success') { throw "Query failed for $Expression" }
    $response.data.result
}

$dashboard = Wait-MonitoringCheck 'Grafana dashboard' {
    (Invoke-RestMethod "$grafana/api/dashboards/uid/eventflow" -TimeoutSec 5).dashboard
}
Wait-MonitoringCheck 'service health, queue measurements and process metrics' {
    $services = @(Read-GrafanaQuery 'up{job="eventflow"} == 1')
    $sources = @(Read-GrafanaQuery 'eventflow_monitor_up == 1')
    $groups = @(Read-GrafanaQuery 'count by (group) (eventflow_consumer_lag >= 0)')
    $queues = @(Read-GrafanaQuery '{__name__=~"eventflow_pending_deliveries|eventflow_open_failures|eventflow_oldest_delivery_seconds|eventflow_webhook_failed|eventflow_webhook_pending|eventflow_webhook_overdue_seconds"} >= 0')
    $processes = @(Read-GrafanaQuery 'process_cpu_seconds_total and on(service) process_resident_memory_bytes')
    $services.Count -eq 7 -and $sources.Count -eq 2 -and $groups.Count -eq 5 -and
        $queues.Count -eq 6 -and $processes.Count -eq 7
} | Out-Null
Wait-MonitoringCheck 'Prometheus alert evaluations' {
    $rules = (Invoke-RestMethod "$prometheus/api/v1/rules" -TimeoutSec 5).data.groups
    $flow = $rules | Where-Object name -eq 'eventflow'
    @($flow.rules | Where-Object health -eq 'ok').Count -eq 8
} | Out-Null
Write-Host 'Prometheus is collecting all seven services and evaluating eight rules.'

# A simulated decline runs the entire order workflow and releases its unit.
$headers = @{ 'X-API-Key' = $ApiKey; 'Idempotency-Key' = [guid]::NewGuid().ToString(); 'Cache-Control' = 'no-cache' }
$stock = (Invoke-RestMethod "$gateway/products/flash" -Headers $headers -TimeoutSec 5).stock
if ($stock -lt 1) { throw 'The trace check requires one available unit of flash.' }
$body = '{"sku":"flash","quantity":1,"payment":"decline"}'
$response = Invoke-WebRequest -UseBasicParsing "$gateway/orders" -Method Post -Headers $headers -ContentType 'application/json' -Body $body -TimeoutSec 10
$orderId = ($response.Content | ConvertFrom-Json).id
$traceId = @($response.Headers['X-Trace-ID'])[0]
if ($traceId -notmatch '^[0-9a-f]{32}$') { throw 'Missing gateway trace ID' }
Write-Host "Submitted test order $orderId with a simulated decline."
Wait-MonitoringCheck 'Jaeger trace from gateway through notification' {
    $trace = (Invoke-RestMethod "$jaeger/api/traces/$traceId" -TimeoutSec 5).data[0]
    $names = $trace.processes.PSObject.Properties | ForEach-Object { $_.Value.serviceName }
    foreach ($role in 'gateway','publisher','inventory','payment','order','notification') {
        if ($names -notcontains "eventflow-$role") { return $false }
    }
    return $true
} | Out-Null
Write-Host "Trace $jaeger/trace/$traceId"
$order = Invoke-RestMethod "$gateway/orders/$orderId" -Headers $headers -TimeoutSec 5
if ($order.reason -ne 'payment_declined' -or $order.reservation -ne 'released') {
    throw "Order $orderId did not release its reservation after the decline."
}

if ($dashboard.panels.Count -lt 18) { throw 'Incomplete EventFlow dashboard' }
foreach ($panel in $dashboard.panels) {
    foreach ($target in $panel.targets) {
        Read-GrafanaQuery $target.expr | Out-Null
    }
}
Write-Host "PASS. Verified $($dashboard.panels.Count) Grafana panels, Prometheus metrics, alert evaluation and a six-service Jaeger trace."
