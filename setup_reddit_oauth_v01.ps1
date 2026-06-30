# Date et heure de creation: 2026-06-30 11:31:00 -04:00
# Objectif: configurer localement Reddit OAuth pour le scanner sentiment sans exposer les secrets dans le chat.
# Le script met a jour .env, valide le token Reddit OAuth client_credentials, puis active reddit.enabled=true.
# Exemple:
#   powershell -NoProfile -ExecutionPolicy Bypass -File .\setup_reddit_oauth_v01.ps1
# Exemple validation seule:
#   powershell -NoProfile -ExecutionPolicy Bypass -File .\setup_reddit_oauth_v01.ps1 -ValidateOnly

[CmdletBinding()]
param(
    [string]$EnvPath = ".\.env",
    [string]$ConfigPath = ".\sentiment_scanner\sentiment_config_v02.json",
    [switch]$ValidateOnly,
    [switch]$DisableRedditRss
)

$ErrorActionPreference = "Stop"

function ConvertFrom-SecureStringPlainText {
    param([Parameter(Mandatory = $true)][securestring]$SecureValue)
    $bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($SecureValue)
    try {
        return [Runtime.InteropServices.Marshal]::PtrToStringBSTR($bstr)
    }
    finally {
        [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
    }
}

function Read-DotEnv {
    param([Parameter(Mandatory = $true)][string]$Path)
    $values = [ordered]@{}
    if (-not (Test-Path -LiteralPath $Path)) {
        return $values
    }
    foreach ($line in Get-Content -LiteralPath $Path) {
        if ($line -match '^\s*#' -or $line -notmatch '=') {
            continue
        }
        $name, $value = $line -split '=', 2
        $values[$name.Trim()] = $value.Trim()
    }
    return $values
}

function Write-DotEnv {
    param(
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)]$Values
    )
    $orderedNames = @(
        "REDDIT_CLIENT_ID",
        "REDDIT_CLIENT_SECRET",
        "REDDIT_USER_AGENT",
        "ALPACA_API_KEY",
        "ALPACA_SECRET_KEY",
        "DISCORD_BOT_TOKEN",
        "TELEGRAM_BOT_TOKEN"
    )
    $lines = New-Object System.Collections.Generic.List[string]
    foreach ($name in $orderedNames) {
        if ($Values.Contains($name)) {
            $lines.Add("$name=$($Values[$name])")
        }
    }
    foreach ($name in $Values.Keys) {
        if ($orderedNames -notcontains $name) {
            $lines.Add("$name=$($Values[$name])")
        }
    }
    Set-Content -LiteralPath $Path -Value $lines -Encoding UTF8
}

function Test-RedditOAuth {
    param(
        [Parameter(Mandatory = $true)][string]$ClientId,
        [Parameter(Mandatory = $true)][string]$ClientSecret,
        [Parameter(Mandatory = $true)][string]$UserAgent
    )
    $basic = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("${ClientId}:${ClientSecret}"))
    $tokenResponse = Invoke-RestMethod `
        -Method Post `
        -Uri "https://www.reddit.com/api/v1/access_token" `
        -Headers @{
            Authorization = "Basic $basic"
            "User-Agent" = $UserAgent
        } `
        -Body @{ grant_type = "client_credentials" } `
        -ContentType "application/x-www-form-urlencoded" `
        -TimeoutSec 30

    if (-not $tokenResponse.access_token) {
        throw "Reddit OAuth n'a pas retourne access_token."
    }

    $listing = Invoke-RestMethod `
        -Method Get `
        -Uri "https://oauth.reddit.com/r/stocks/hot.json?limit=1" `
        -Headers @{
            Authorization = "Bearer $($tokenResponse.access_token)"
            "User-Agent" = $UserAgent
        } `
        -TimeoutSec 30

    $children = @($listing.data.children)
    [pscustomobject]@{
        TokenType = $tokenResponse.token_type
        ExpiresInSeconds = $tokenResponse.expires_in
        SamplePostCount = $children.Count
        SampleTitle = if ($children.Count -gt 0) { $children[0].data.title } else { "" }
    }
}

$envFullPath = (Resolve-Path -LiteralPath "." ).Path
$envTargetPath = Join-Path $envFullPath $EnvPath
$configTargetPath = Join-Path $envFullPath $ConfigPath

if (-not (Test-Path -LiteralPath $configTargetPath)) {
    throw "Config introuvable: $configTargetPath"
}

$values = Read-DotEnv -Path $envTargetPath
$placeholderValues = @("ton_client_id", "ton_client_secret", "votre_client_id", "votre_client_secret", "...")

$clientId = $values["REDDIT_CLIENT_ID"]
$clientSecret = $values["REDDIT_CLIENT_SECRET"]
$userAgent = $values["REDDIT_USER_AGENT"]

if (-not $ValidateOnly) {
    if ([string]::IsNullOrWhiteSpace($clientId) -or $placeholderValues -contains $clientId) {
        $clientId = Read-Host "REDDIT_CLIENT_ID"
    }
    else {
        $newClientId = Read-Host "REDDIT_CLIENT_ID deja present; Enter pour garder"
        if (-not [string]::IsNullOrWhiteSpace($newClientId)) {
            $clientId = $newClientId
        }
    }

    if ([string]::IsNullOrWhiteSpace($clientSecret) -or $placeholderValues -contains $clientSecret) {
        $secureSecret = Read-Host "REDDIT_CLIENT_SECRET" -AsSecureString
        $clientSecret = ConvertFrom-SecureStringPlainText -SecureValue $secureSecret
    }
    else {
        $replaceSecret = Read-Host "REDDIT_CLIENT_SECRET deja present; taper O pour remplacer"
        if ($replaceSecret -match '^(O|o|Y|y)$') {
            $secureSecret = Read-Host "Nouveau REDDIT_CLIENT_SECRET" -AsSecureString
            $clientSecret = ConvertFrom-SecureStringPlainText -SecureValue $secureSecret
        }
    }

    if ([string]::IsNullOrWhiteSpace($userAgent) -or $userAgent -like "*votre_user*") {
        $redditUser = Read-Host "Nom utilisateur Reddit pour User-Agent, sans /u/"
        if ([string]::IsNullOrWhiteSpace($redditUser)) {
            $redditUser = "Sentiment-Scanner"
        }
        $userAgent = "windows:algo_tqqq_sqqq_a_sentiment_scanner:v01 (by /u/$redditUser)"
    }
    else {
        $newUserAgent = Read-Host "REDDIT_USER_AGENT deja present; Enter pour garder"
        if (-not [string]::IsNullOrWhiteSpace($newUserAgent)) {
            $userAgent = $newUserAgent
        }
    }

    $values["REDDIT_CLIENT_ID"] = $clientId
    $values["REDDIT_CLIENT_SECRET"] = $clientSecret
    $values["REDDIT_USER_AGENT"] = $userAgent
    Write-DotEnv -Path $envTargetPath -Values $values
}

if ([string]::IsNullOrWhiteSpace($clientId) -or [string]::IsNullOrWhiteSpace($clientSecret) -or [string]::IsNullOrWhiteSpace($userAgent)) {
    throw "Variables Reddit incompletes dans .env."
}
if ($placeholderValues -contains $clientId -or $placeholderValues -contains $clientSecret) {
    throw "Variables Reddit encore en placeholder dans .env."
}

$result = Test-RedditOAuth -ClientId $clientId -ClientSecret $clientSecret -UserAgent $userAgent

if (-not $ValidateOnly) {
    $config = Get-Content -LiteralPath $configTargetPath -Raw | ConvertFrom-Json
    $config.reddit.enabled = $true
    $config.reddit.auth_mode = "oauth"
    $config.reddit.fallback_to_public_json = $false
    if ($DisableRedditRss) {
        $config.reddit_rss.enabled = $false
    }
    $config | ConvertTo-Json -Depth 20 | Set-Content -LiteralPath $configTargetPath -Encoding UTF8
}

Write-Host "Reddit OAuth OK."
Write-Host "token_type=$($result.TokenType) expires_in_seconds=$($result.ExpiresInSeconds) sample_post_count=$($result.SamplePostCount)"
if ($result.SampleTitle) {
    Write-Host "sample_title=$($result.SampleTitle)"
}
if (-not $ValidateOnly) {
    Write-Host "Config mise a jour: reddit.enabled=true"
}
