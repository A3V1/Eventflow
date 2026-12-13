param(
    [string]$BaseUrl = "http://127.0.0.1:8080",
    [string]$ApiKey = $env:API_KEY,
    [string]$AdminKey = $env:ADMIN_KEY
)
$ErrorActionPreference = 'Stop'
if (!$ApiKey) { $ApiKey = 'local-demo' }
if (!$AdminKey) { $AdminKey = 'local-admin' }
$headers = @{ 'X-API-Key' = $ApiKey; 'Cache-Control' = 'no-cache' }
$admin = $headers.Clone()
$admin['X-Admin-Key'] = $AdminKey

function Invoke-FlowPost([string]$Path, $Payload, $Auth) {
    $body = if ($null -eq $Payload) { '{}' } else { ConvertTo-Json -InputObject $Payload -Compress -Depth 5 }
    Invoke-RestMethod -Method Post -Uri "$BaseUrl$Path" -Headers $Auth -ContentType 'application/json' -Body $body -TimeoutSec 10
}

function Wait-FlowResult([scriptblock]$Read, [string]$Description) {
    $until = [datetime]::UtcNow.AddSeconds(60)
    do {
        $value = & $Read
        if ($value) { return $value }
        Start-Sleep -Milliseconds 300
    } while ([datetime]::UtcNow -lt $until)
    throw "Timed out waiting for $Description"
}

function Wait-FlowOrder([string]$Id, [string]$State, [int]$Notifications) {
    Wait-FlowResult {
        $order = Invoke-RestMethod "$BaseUrl/orders/$Id" -Headers $headers -TimeoutSec 8
        if ($order.status -eq $State -and $order.notifications -eq $Notifications) { $order }
    } "order $Id to reach $State"
}

function New-FlowOrder([string]$Mode) {
    $headers['Idempotency-Key'] = [guid]::NewGuid().ToString()
    $payload = @{sku='flash'; quantity=1; payment=$Mode}
    $order = Invoke-FlowPost '/orders' $payload $headers
    $retry = Invoke-FlowPost '/orders' $payload $headers
    if ($retry.id -ne $order.id) { throw 'Duplicate order' }
    Write-Host "$Mode order $($order.id)"
    return $order.id
}

Wait-FlowResult {
    try { Invoke-RestMethod "$BaseUrl/readyz" -TimeoutSec 3 } catch { $null }
} 'gateway readiness' | Out-Null
$shell = Invoke-WebRequest -UseBasicParsing "$BaseUrl/" -TimeoutSec 8
if ($shell.Content -notmatch 'dashboard.js') { throw 'Dashboard is missing' }
$before = (Invoke-RestMethod "$BaseUrl/products/flash" -Headers $headers).stock
if ($before -lt 1) { throw 'This test needs at least one available unit of flash' }
Invoke-RestMethod "$BaseUrl/admin/failures" -Headers $admin | Out-Null

foreach ($mode in 'approve','decline','timeout') {
    $id = New-FlowOrder $mode
    if ($mode -eq 'decline') {
        $order = Wait-FlowOrder $id 'cancelled' 1
        if ($order.reason -ne 'payment_declined' -or $order.reservation -ne 'released') { throw 'Decline compensation failed' }
        continue
    }
    if ($mode -eq 'timeout') {
        $event = Wait-FlowResult {
            $history = Invoke-RestMethod "$BaseUrl/orders/$id/events" -Headers $headers
            $reserved = $history | Where-Object kind -eq 'inventory.reserved'
            $failures = Invoke-RestMethod "$BaseUrl/admin/failures" -Headers $admin
            $failures | Where-Object { $reserved -and $_.event_id -eq $reserved.id }
        } 'failed payment'
        Write-Host "Replaying failed event $($event.event_id)"
        Invoke-FlowPost "/admin/events/$($event.event_id)/replay" $null $admin | Out-Null
    }
    $order = Wait-FlowOrder $id 'confirmed' 1
    if ($order.payment_status -ne 'authorized') { throw 'Missing authorization' }
    Invoke-FlowPost "/orders/$id/cancel" $null $headers | Out-Null
    $order = Wait-FlowOrder $id 'cancelled' 2
    if ($order.payment_status -ne 'refunded' -or $order.reservation -ne 'released') { throw 'Refund failed' }
}
$eventId = [guid]::NewGuid().ToString()
$batch = @(@{id=$eventId; entity_id='flash'; type='product.viewed'; data=@{source='smoke'}})
Invoke-FlowPost '/events' $batch $headers | Out-Null
Wait-FlowResult {
    (Invoke-RestMethod "$BaseUrl/events/$eventId" -Headers $headers).processed_at
} 'raw event receipt' | Out-Null
$after = (Invoke-RestMethod "$BaseUrl/products/flash" -Headers $headers).stock
if ($before -ne $after) { throw "Stock changed from $before to $after" }
$snapshot = Invoke-RestMethod "$BaseUrl/dashboard" -Headers $headers
if ($snapshot.stock -ne $after -or !$snapshot.feed) { throw 'Dashboard stock or event stream is incorrect' }
Write-Host "PASS. Orders, retries, refunds, replay and ingestion succeeded. Stock restored to $after."
