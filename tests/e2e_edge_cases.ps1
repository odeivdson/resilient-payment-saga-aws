param(
    [string]$ApiBaseUrl = "http://localhost:8080"
)

$ErrorActionPreference = "Stop"

Write-Host "[1/4] Verifying OrderApi rejects >2 decimal places (10.005) with 400..."
$decStatus = 0
$decBody = ""
try {
    Invoke-WebRequest -UseBasicParsing -Uri "$ApiBaseUrl/api/v1/orders" -Method Post -ContentType "application/json" `
        -Headers @{ "Idempotency-Key" = "edge-dec-" + ([guid]::NewGuid().ToString().Substring(0, 8)) } `
        -Body (@{ customerId = [guid]::NewGuid().ToString(); amount = 10.005; currency = "USD" } | ConvertTo-Json) | Out-Null
} catch {
    $decStatus = [int]$_.Exception.Response.StatusCode
    $reader = New-Object System.IO.StreamReader($_.Exception.Response.GetResponseStream())
    $decBody = $reader.ReadToEnd()
}
if ($decStatus -ne 400) { throw "Expected 400 for >2 decimals, got $decStatus ($decBody)" }
Write-Host "  OK: >2 decimal places rejected with 400"

Write-Host "[2/4] Verifying transient 503.00 retries via SQS and transitions to PAID..."
$customerId = [guid]::NewGuid().ToString()
$retryKey = "edge-503-" + ([guid]::NewGuid().ToString().Substring(0, 8))
$resp = Invoke-WebRequest -UseBasicParsing -Uri "$ApiBaseUrl/api/v1/orders" -Method Post -ContentType "application/json" `
    -Headers @{ "Idempotency-Key" = $retryKey } `
    -Body (@{ customerId = $customerId; amount = 503.00; currency = "USD" } | ConvertTo-Json)
if ([int]$resp.StatusCode -ne 202) { throw "Expected 202 for 503.00 order, got $($resp.StatusCode)" }
$retryOrderId = ($resp.Content | ConvertFrom-Json).orderId

$paid = $false
for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Seconds 1
    $order = Invoke-RestMethod -Uri "$ApiBaseUrl/api/v1/orders/$retryOrderId" -Method Get
    if ($order.status -eq "PAID") { $paid = $true; break }
}
if (-not $paid) { throw "Transient 503.00 order $retryOrderId did not recover to PAID within 30s" }
Write-Host "  OK: Order $retryOrderId recovered from transient 503 and reached PAID"

Write-Host "[3/4] Verifying malformed X-Correlation-Id still succeeds with generated GUID..."
$corrResp = Invoke-WebRequest -UseBasicParsing -Uri "$ApiBaseUrl/api/v1/orders" -Method Post -ContentType "application/json" `
    -Headers @{ "Idempotency-Key" = "edge-corr-" + ([guid]::NewGuid().ToString().Substring(0, 8)); "X-Correlation-Id" = "not-a-guid" } `
    -Body (@{ customerId = $customerId; amount = 15.00; currency = "USD" } | ConvertTo-Json)
if ([int]$corrResp.StatusCode -ne 202) { throw "Expected 202 with malformed correlation ID, got $($corrResp.StatusCode)" }
[guid]::Parse($corrResp.Headers["X-Correlation-Id"]) | Out-Null
Write-Host "  OK: Returned valid generated X-Correlation-Id=$($corrResp.Headers['X-Correlation-Id'])"

Write-Host "[4/4] Verifying oversized payload (>16 KB) is rejected..."
$oversized = ('{"customerId":"' + $customerId + '","amount":10.00,"currency":"USD","pad":"' + ('x' * 20000) + '"}')
$bigStatus = 0
try {
    Invoke-WebRequest -UseBasicParsing -Uri "$ApiBaseUrl/api/v1/orders" -Method Post -ContentType "application/json" `
        -Headers @{ "Idempotency-Key" = "edge-big-" + ([guid]::NewGuid().ToString().Substring(0, 8)) } `
        -Body $oversized | Out-Null
} catch {
    $bigStatus = [int]$_.Exception.Response.StatusCode
}
if ($bigStatus -ne 413 -and $bigStatus -ne 400) { throw "Expected 413/400 for >16KB payload, got $bigStatus" }
Write-Host "  OK: Oversized payload rejected with HTTP $bigStatus"

Write-Host "ALL EDGE-CASE E2E CHECKS PASSED!"
