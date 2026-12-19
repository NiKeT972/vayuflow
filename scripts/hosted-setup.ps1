# Copies the hosted run's secrets from .env into this repo's GitHub Actions secrets, asks
# for the Supabase connection string, and switches the hosted workflow on.
# Values go from your machine to GitHub through stdin: never printed, never on a command line.
# Run from the repo root:  powershell -ExecutionPolicy Bypass -File scripts\hosted-setup.ps1
$ErrorActionPreference = "Stop"

function Read-DotEnv([string]$Path) {
    $vals = @{}
    foreach ($line in Get-Content $Path) {
        if ($line -match '^\s*([A-Z0-9_]+)\s*=\s*(.*?)\s*$') {
            $vals[$Matches[1]] = $Matches[2].Trim('"').Trim("'")
        }
    }
    return $vals
}

function Set-RepoSecret([string]$Name, [string]$Value) {
    $Value | gh secret set $Name
    if ($LASTEXITCODE -ne 0) { throw "gh secret set $Name failed" }
    Write-Host "  set $Name"
}

gh auth status *> $null
if ($LASTEXITCODE -ne 0) { throw "Run 'gh auth login' first." }

$envVals = Read-DotEnv ".env"
Write-Host "Copying keys from .env:"
foreach ($name in "OPENAQ_API_KEY", "DATA_GOV_IN_API_KEY", "VERCEL_TOKEN",
                  "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID") {
    if ($envVals[$name]) { Set-RepoSecret $name $envVals[$name] }
    else { Write-Host "  skipped $name (blank in .env)" }
}

$secure = Read-Host "Paste the Supabase connection string (postgresql://...)" -AsSecureString
$url = [Runtime.InteropServices.Marshal]::PtrToStringAuto(
    [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure))
if ($url -notmatch '^postgres(ql)?://') { throw "That doesn't look like a postgresql:// URL." }
Set-RepoSecret "DATABASE_URL" $url

gh variable set HOSTED_ENABLED --body true
Write-Host "Hosted workflow switched on. Seed it with:  gh workflow run hosted.yml -f flow=seed"
