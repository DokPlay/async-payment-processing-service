[CmdletBinding()]
param(
    [switch]$Tools,
    [switch]$Demo,
    [switch]$SyncOnly,
    [string]$ImageTag = 'local'
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$envPath = Join-Path $projectRoot '.env'
$secretsPath = Join-Path $projectRoot '.secrets'

if (-not (Test-Path -LiteralPath $envPath)) {
    throw 'The bundled public-demo .env file is missing. Restore it from Git before startup.'
}

$secretFiles = [ordered]@{
    'API_KEY' = 'api_key'
    'WEBHOOK_SIGNING_SECRET' = 'webhook_secret'
    'POSTGRES_PASSWORD' = 'postgres_password'
    'POSTGRES_API_PASSWORD' = 'postgres_api_password'
    'POSTGRES_CONSUMER_PASSWORD' = 'postgres_consumer_password'
    'RABBITMQ_PASSWORD' = 'rabbitmq_password'
}
$environmentValues = @{}
foreach ($line in [System.IO.File]::ReadAllLines($envPath)) {
    if ($line -match '^([^#=][^=]*)=(.*)$') {
        $environmentValues[$matches[1].Trim()] = $matches[2]
    }
}
[System.IO.Directory]::CreateDirectory($secretsPath) | Out-Null
$utf8WithoutBom = New-Object System.Text.UTF8Encoding($false)
foreach ($entry in $secretFiles.GetEnumerator()) {
    if (-not $environmentValues.ContainsKey($entry.Key) -or
        [string]::IsNullOrEmpty($environmentValues[$entry.Key])) {
        throw "Missing required secret $($entry.Key) in .env"
    }
    [System.IO.File]::WriteAllText(
        (Join-Path $secretsPath $entry.Value),
        "$($environmentValues[$entry.Key])`n",
        $utf8WithoutBom
    )
}
Write-Host 'Synchronized public local-demo values into file-backed Compose secrets.'
if ($SyncOnly) {
    Write-Host 'Sync-only mode completed; no containers were built, started, or restarted.'
    return
}

Push-Location $projectRoot
$hadImageTag = Test-Path Env:IMAGE_TAG
$previousImageTag = $env:IMAGE_TAG
try {
    $env:IMAGE_TAG = $ImageTag
    & docker build --pull --tag "payment-service:$ImageTag" .
    if ($LASTEXITCODE -ne 0) {
        throw "docker build failed with exit code $LASTEXITCODE"
    }

    $arguments = @('compose')
    if ($Tools) {
        $arguments += @('--profile', 'tools')
    }
    if ($Demo) {
        $arguments += @('--profile', 'demo')
    }
    $arguments += @('up', '--detach', '--no-build', '--wait')
    & docker @arguments
    if ($LASTEXITCODE -ne 0) {
        throw "docker compose failed with exit code $LASTEXITCODE"
    }

    $apiPort = if ($environmentValues.ContainsKey('API_PORT')) {
        $environmentValues['API_PORT']
    }
    else {
        '8000'
    }
    Write-Host ''
    Write-Host "Luna Payments is ready: http://localhost:$apiPort"
    Write-Host "Swagger UI: http://localhost:$apiPort/docs"
    Write-Host 'Next step: open Swagger, click Authorize, and paste API_KEY from .env.'
    if ($Demo) {
        $demoWebhookPort = if ($environmentValues.ContainsKey('DEMO_WEBHOOK_PORT')) {
            $environmentValues['DEMO_WEBHOOK_PORT']
        }
        else {
            '9000'
        }
        Write-Host "Demo webhook is ready: http://localhost:$demoWebhookPort/health"
        Write-Host 'Use this payment webhook URL: http://demo-webhook:9000/webhooks/payments'
        Write-Host 'Watch callbacks: docker compose --profile demo logs -f demo-webhook'
    }
    if ($Tools) {
        $managementPort = if ($environmentValues.ContainsKey('RABBITMQ_MANAGEMENT_PORT')) {
            $environmentValues['RABBITMQ_MANAGEMENT_PORT']
        }
        else {
            '15672'
        }
        Write-Host "RabbitMQ Management UI: http://localhost:$managementPort"
    }
}
finally {
    if ($hadImageTag) {
        $env:IMAGE_TAG = $previousImageTag
    }
    else {
        Remove-Item Env:IMAGE_TAG -ErrorAction SilentlyContinue
    }
    Pop-Location
}
