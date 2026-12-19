param(
    [string]$ApiBaseUrl = "http://localhost:8080",
    [string]$LocalStackUrl = "http://localhost:4566"
)

$ErrorActionPreference = "Stop"

$env:AWS_ACCESS_KEY_ID = if ($env:AWS_ACCESS_KEY_ID) { $env:AWS_ACCESS_KEY_ID } else { "test" }
$env:AWS_SECRET_ACCESS_KEY = if ($env:AWS_SECRET_ACCESS_KEY) { $env:AWS_SECRET_ACCESS_KEY } else { "test" }
$env:AWS_DEFAULT_REGION = if ($env:AWS_DEFAULT_REGION) { $env:AWS_DEFAULT_REGION } else { "us-east-1" }

Write-Host "[1/7] Checking OrderApi /health and /health/ready..."
$health = Invoke-RestMethod -Uri "$ApiBaseUrl/health" -Method Get
if ($health.status -ne "healthy") { throw "OrderApi healthcheck failed: $($health | ConvertTo-Json -Compress)" }
$ready = Invoke-RestMethod -Uri "$ApiBaseUrl/health/ready" -Method Get
if ($ready.status -ne "ready") { throw "OrderApi readiness check failed: $($ready | ConvertTo-Json -Compress)" }
Write-Host "  OK: order-api is healthy and ready"

Write-Host "[2/7] Verifying 400 on missing Idempotency-Key and 404 on unknown order..."
$missingKeyStatus = 0
try {
    Invoke-WebRequest -UseBasicParsing -Uri "$ApiBaseUrl/api/v1/orders" -Method Post -ContentType "application/json" `
        -Body (@{ customerId = [guid]::NewGuid().ToString(); amount = 10.00; currency = "USD" } | ConvertTo-Json) | Out-Null
} catch {
    $missingKeyStatus = [int]$_.Exception.Response.StatusCode
}
if ($missingKeyStatus -ne 400) { throw "Expected 400 without Idempotency-Key, got $missingKeyStatus" }

$notFoundStatus = 0
try {
    Invoke-WebRequest -UseBasicParsing -Uri "$ApiBaseUrl/api/v1/orders/$([guid]::NewGuid())" -Method Get | Out-Null
} catch {
    $notFoundStatus = [int]$_.Exception.Response.StatusCode
}
if ($notFoundStatus -ne 404) { throw "Expected 404 for unknown order, got $notFoundStatus" }
Write-Host "  OK: Boundary checks returned 400 and 404"

$customerId = [guid]::NewGuid().ToString()
$idempKey = "e2e-happy-" + ([guid]::NewGuid().ToString().Substring(0, 12))
$corrId = [guid]::NewGuid().ToString()
$body = @{ customerId = $customerId; amount = 125.50; currency = "CAD" } | ConvertTo-Json

Write-Host "[3/7] Creating order (happy path -> Outbox -> SNS -> SQS -> PaymentWorker -> PAID)..."
$resp = Invoke-WebRequest -UseBasicParsing -Uri "$ApiBaseUrl/api/v1/orders" -Method Post -ContentType "application/json" `
    -Headers @{ "Idempotency-Key" = $idempKey; "X-Correlation-Id" = $corrId } -Body $body
if ([int]$resp.StatusCode -ne 202) { throw "Expected 202, got $($resp.StatusCode)" }
if ($resp.Headers["X-Idempotency-Replayed"] -ne "false") { throw "Expected X-Idempotency-Replayed: false" }

$orderId = ($resp.Content | ConvertFrom-Json).orderId
Write-Host "  Created OrderId=$orderId Status=PENDING"

$paid = $false
for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Seconds 1
    $order = Invoke-RestMethod -Uri "$ApiBaseUrl/api/v1/orders/$orderId" -Method Get
    if ($order.status -eq "PAID") { $paid = $true; break }
}
if (-not $paid) { throw "Order $orderId did not transition to PAID within 30s" }
Write-Host "  OK: Order $orderId transitioned to PAID"

Write-Host "[4/7] Verifying idempotent replay..."
$replay = Invoke-WebRequest -UseBasicParsing -Uri "$ApiBaseUrl/api/v1/orders" -Method Post -ContentType "application/json" `
    -Headers @{ "Idempotency-Key" = $idempKey; "X-Correlation-Id" = $corrId } -Body $body
if ([int]$replay.StatusCode -ne 202) { throw "Expected 202 on replay, got $($replay.StatusCode)" }
if ($replay.Headers["X-Idempotency-Replayed"] -ne "true") { throw "Expected X-Idempotency-Replayed: true" }
Write-Host "  OK: Idempotent replay served with X-Idempotency-Replayed=true"

Write-Host "[5/7] Verifying idempotency conflict (422 ProblemDetails)..."
$conflictStatus = 0
$conflictBody = ""
try {
    Invoke-WebRequest -UseBasicParsing -Uri "$ApiBaseUrl/api/v1/orders" -Method Post -ContentType "application/json" `
        -Headers @{ "Idempotency-Key" = $idempKey } `
        -Body (@{ customerId = $customerId; amount = 999.00; currency = "CAD" } | ConvertTo-Json) | Out-Null
} catch {
    $conflictStatus = [int]$_.Exception.Response.StatusCode
    $reader = New-Object System.IO.StreamReader($_.Exception.Response.GetResponseStream())
    $conflictBody = $reader.ReadToEnd()
}
if ($conflictStatus -ne 422) { throw "Expected 422, got $conflictStatus" }
if ($conflictBody -notmatch '"errorCode"\s*:\s*"idempotency_conflict"') { throw "Expected ProblemDetails errorCode=idempotency_conflict, got: $conflictBody" }
Write-Host "  OK: Payload mismatch rejected with 422 ProblemDetails"

Write-Host "[6/7] Triggering poison pill (amount=666.66) and verifying FAILED state + SQS DLQ routing..."
$poisonKey = "e2e-poison-" + ([guid]::NewGuid().ToString().Substring(0, 12))
$poisonResp = Invoke-WebRequest -UseBasicParsing -Uri "$ApiBaseUrl/api/v1/orders" -Method Post -ContentType "application/json" `
    -Headers @{ "Idempotency-Key" = $poisonKey } `
    -Body (@{ customerId = $customerId; amount = 666.66; currency = "USD" } | ConvertTo-Json)
if ([int]$poisonResp.StatusCode -ne 202) { throw "Expected 202 for poison order, got $($poisonResp.StatusCode)" }
$poisonOrderId = ($poisonResp.Content | ConvertFrom-Json).orderId

$dlqUrl = "$LocalStackUrl/000000000000/payment-processing-dlq"
$dlqFound = $false
for ($i = 0; $i -lt 35; $i++) {
    Start-Sleep -Seconds 1
    $msgJson = aws --endpoint-url="$LocalStackUrl" --region "$env:AWS_DEFAULT_REGION" sqs receive-message --queue-url "$dlqUrl" --max-number-of-messages 5 2>$null
    if ($msgJson -and $msgJson -match $poisonOrderId) { $dlqFound = $true; break }
}
if (-not $dlqFound) { throw "Poison pill order $poisonOrderId was not routed to DLQ within 35s" }
Write-Host "  OK: Poison pill order $poisonOrderId isolated into payment-processing-dlq!"

Write-Host "[7/7] Verifying poison pill order transitioned to FAILED..."
$poisonOrder = Invoke-RestMethod -Uri "$ApiBaseUrl/api/v1/orders/$poisonOrderId" -Method Get
if ($poisonOrder.status -ne "FAILED") { throw "Expected poison pill order status FAILED, got: $($poisonOrder.status)" }
Write-Host "  OK: Poison pill order $poisonOrderId marked FAILED"
Write-Host "ALL E2E CHECKS PASSED!"
