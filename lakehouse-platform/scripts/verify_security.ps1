<#
  Demonstrates the Trino access policies by running the same questions as
  different users. Run from the lakehouse-platform folder:
      powershell -ExecutionPolicy Bypass -File scripts\verify_security.ps1
#>
$ErrorActionPreference = "Continue"
$envVars = @{}
Get-Content .env | Where-Object { $_ -match '^\s*([A-Z0-9_]+)=(.*)$' } | ForEach-Object {
    $envVars[$Matches[1]] = $Matches[2]
}

function Invoke-AsUser([string]$User, [string]$Password, [string]$Sql, [string]$Title) {
    Write-Host "`n=== $Title  (as $User)" -ForegroundColor Cyan
    docker compose exec -T -e "TRINO_PASSWORD=$Password" trino trino `
        --server https://trino:8443 --truststore-path /certs/ca.pem `
        --user $User --password --output-format ALIGNED --execute $Sql 2>&1 |
        ForEach-Object { $_.ToString() } |
        Where-Object { $_ -notmatch '^\s+at ' -and $_ -ne 'System.Management.Automation.RemoteException' } |
        Select-Object -First 8
}

$pii = "SELECT customer_id, full_name, email, phone, national_id, date_of_birth FROM lakehouse.silver.customers ORDER BY customer_id LIMIT 3"
Invoke-AsUser svc_dbt  $envVars.TRINO_DBT_PASSWORD     $pii "Data engineer sees raw PII"
Invoke-AsUser analyst  $envVars.TRINO_ANALYST_PASSWORD $pii "Analyst sees masked PII"
Invoke-AsUser analyst  $envVars.TRINO_ANALYST_PASSWORD "SELECT count(*) FROM lakehouse.bronze.transactions" "Analyst denied raw/bronze layer"
Invoke-AsUser svc_superset $envVars.TRINO_SUPERSET_PASSWORD "SELECT count(*) FROM lakehouse.silver.transactions" "BI account denied silver"
Invoke-AsUser pp_branch_manager $envVars.TRINO_BRANCH_MANAGER_PASSWORD "SELECT city, count(*) AS txns FROM lakehouse.gold.fct_transactions GROUP BY city" "Row-level security: Phnom Penh only"
Invoke-AsUser svc_openmetadata $envVars.TRINO_OPENMETADATA_PASSWORD "SELECT full_name, email FROM lakehouse.silver.customers LIMIT 2" "Catalog crawler sees masked values"
Invoke-AsUser analyst "wrong-password" "SELECT 1" "Bad credentials rejected"
