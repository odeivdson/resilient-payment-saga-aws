$ErrorActionPreference = "Stop"

$ApiBaseUrl = if ($env:API_BASE_URL) { $env:API_BASE_URL } else { "http://localhost:8080" }
$LocalStackUrl = if ($env:LOCALSTACK_URL) { $env:LOCALSTACK_URL } else { "http://localhost:4566" }

Write-Host "[1/5] Checking OrderApi /health..."
$health = Invoke-RestMethod -Uri "$ApiBaseUrl/health" -Method Get
if ($health.status -ne "healthy") { throw "OrderApi healthcheck failed" }
Write-Host "  OK: $($health.service) is healthy"

$customerId = [guid]::NewGuid().ToString()
$idempKey = "e2e-happy-" + [guid]::NewGuid().ToString("N").Substring(0, 12)
$corrId = [guid]::NewGuid().ToString()
$body = @{ customerId = $customerId; amount = 125.50; currency = "CAD" } | ConvertTo-Json

Write-Host "[2/5] Creating order (happy path -> Outbox -> SNS -> SQS -> PaymentWorker -> PAID)..."
$createResp = Invoke-WebRequest -Uri "$ApiBaseUrl/api/v1/orders" -Method Post `
    -Headers @{ "Idempotency-Key" = $idempKey; "X-Correlation-Id" = $corrId } `
    -ContentType "application/json" -Body $body -UseBasicParsing

if ($createResp.StatusCode -ne 202) { throw "Expected 202, got $($createResp.StatusCode)" }
if ($createResp.Headers["X-Idempotency-Replayed"] -ne "false") { throw "Expected X-Idempotency-Replayed=false" }

$created = $createResp.Content | ConvertFrom-Json
$orderId = $created.orderId
Write-Host "  Created OrderId=$orderId Status=$($created.status)"

$paid = $false
for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Seconds 1
    $order = Invoke-RestMethod -Uri "$ApiBaseUrl/api/v1/orders/$orderId" -Method Get
    if ($order.status -eq "PAID") {
        $paid = $true
        break
    }
}
if (-not $paid) { throw "Order $orderId did not transition to PAID within 30s" }
Write-Host "  OK: Order $orderId transitioned to PAID"

Write-Host "[3/5] Verifying idempotent replay..."
$replayResp = Invoke-WebRequest -Uri "$ApiBaseUrl/api/v1/orders" -Method Post `
    -Headers @{ "Idempotency-Key" = $idempKey; "X-Correlation-Id" = $corrId } `
    -ContentType "application/json" -Body $body -UseBasicParsing

if ($replayResp.StatusCode -ne 202) { throw "Expected 202 on replay, got $($replayResp.StatusCode)" }
if ($replayResp.Headers["X-Idempotency-Replayed"] -ne "true") { throw "Expected X-Idempotency-Replayed=true" }
Write-Host "  OK: Idempotent replay served with X-Idempotency-Replayed=true"

Write-Host "[4/5] Verifying idempotency conflict (422)..."
$conflictBody = @{ customerId = $customerId; amount = 999.00; currency = "CAD" } | ConvertTo-Json
try {
    Invoke-WebRequest -Uri "$ApiBaseUrl/api/v1/orders" -Method Post `
        -Headers @{ "Idempotency-Key" = $idempKey } `
        -ContentType "application/json" -Body $conflictBody -UseBasicParsing | Out-Null
    throw "Expected 422 conflict, but request succeeded"
} catch {
    $statusCode = $_.Exception.Response.StatusCode.value__
    if ($statusCode -ne 422) { throw "Expected 422, got $statusCode" }
    Write-Host "  OK: Payload mismatch rejected with 422 Unprocessable Entity"
}

Write-Host "[5/5] Triggering poison pill (amount=666.66) and verifying SQS DLQ routing..."
$poisonKey = "e2e-poison-" + [guid]::NewGuid().ToString("N").Substring(0, 12)
$poisonBody = @{ customerId = $customerId; amount = 666.66; currency = "USD" } | ConvertTo-Json
$poisonResp = Invoke-WebRequest -Uri "$ApiBaseUrl/api/v1/orders" -Method Post `
    -Headers @{ "Idempotency-Key" = $poisonKey } `
    -ContentType "application/json" -Body $poisonBody -UseBasicParsing
if ($poisonResp.StatusCode -ne 202) { throw "Expected 202 for poison order, got $($poisonResp.StatusCode)" }
$poisonOrderId = ($poisonResp.Content | ConvertFrom-Json).orderId

$dlqUrl = "$LocalStackUrl/000000000000/payment-processing-dlq"
if (-not $env:AWS_ACCESS_KEY_ID) { $env:AWS_ACCESS_KEY_ID = "test" }
if (-not $env:AWS_SECRET_ACCESS_KEY) { $env:AWS_SECRET_ACCESS_KEY = "test" }

$dlqFound = $false
for ($i = 0; $i -lt 35; $i++) {
    Start-Sleep -Seconds 1
    $prevPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $msgJson = aws --endpoint-url=$LocalStackUrl --region us-east-1 sqs receive-message --queue-url $dlqUrl --max-number-of-messages 5 2>$null | Out-String
    $ErrorActionPreference = $prevPref
    if ($msgJson -and $msgJson.Contains($poisonOrderId)) {
        $dlqFound = $true
        break
    }
}
if (-not $dlqFound) { throw "Poison pill order $poisonOrderId was not routed to DLQ within 35s" }
Write-Host "  OK: Poison pill order $poisonOrderId isolated into payment-processing-dlq!"
Write-Host "ALL E2E CHECKS PASSED!"
