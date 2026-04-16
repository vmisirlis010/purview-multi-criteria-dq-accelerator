# Purview DQ for Fabric Lakehouse — Deployment Playbook

**Purpose:** Step-by-step guide for connecting Microsoft Purview Data Quality to a Fabric Lakehouse. Written from real deployment experience — includes every gotcha, correct syntax, and workaround encountered.

---

## Prerequisites Checklist

Before starting, confirm you have:

- [ ] A Microsoft Purview account deployed in Azure
- [ ] A Fabric Lakehouse with Delta tables
- [ ] Admin access to both Purview and Fabric Admin Portal
- [ ] The Workspace ID and Lakehouse ID (from Fabric portal URL or API)

---

## Phase 1: Fabric Admin Settings (MUST DO FIRST)

### 1.1 Enable Admin API settings

Go to **https://app.fabric.microsoft.com/admin-portal/tenantSettings** and search for "Admin API". Enable ALL THREE:

| Setting | Required state |
|---|---|
| **Service principals can access read-only admin APIs** | ON — scoped to a security group containing the Purview MSI |
| **Enhance admin APIs responses with detailed metadata** | ON — "The entire organization" |
| **Enhance admin APIs responses with DAX and mashup expressions** | ON — "The entire organization" |

### 1.2 Create or use a security group

The "read-only admin APIs" setting requires a security group. Either create one or use an existing one:

```powershell
# Find existing group
$graphToken = (az account get-access-token --resource https://graph.microsoft.com --query accessToken -o tsv)
$graphH = @{ Authorization = "Bearer $graphToken" }
Invoke-RestMethod -Uri "https://graph.microsoft.com/v1.0/groups?`$filter=displayName eq 'purview'" -Headers $graphH | ConvertTo-Json
```

### 1.3 Add Purview MSI to the security group

```powershell
# Find the Purview MSI service principal
$spns = Invoke-RestMethod -Uri "https://graph.microsoft.com/v1.0/servicePrincipals?`$filter=displayName eq 'YOUR_PURVIEW_ACCOUNT_NAME'" -Headers $graphH
$purviewMsiId = $spns.value[0].id
Write-Host "Purview MSI Object ID: $purviewMsiId"

# Add to security group
$body = @{ "@odata.id" = "https://graph.microsoft.com/v1.0/servicePrincipals/$purviewMsiId" } | ConvertTo-Json
Invoke-RestMethod -Uri "https://graph.microsoft.com/v1.0/groups/YOUR_GROUP_ID/members/`$ref" -Headers $graphH -Method Post -Body $body -ContentType "application/json"

# Verify membership
$checkBody = @{ groupIds = @("YOUR_GROUP_ID") } | ConvertTo-Json
$check = Invoke-RestMethod -Uri "https://graph.microsoft.com/v1.0/servicePrincipals/$purviewMsiId/checkMemberGroups" -Headers $graphH -Method Post -Body $checkBody -ContentType "application/json"
Write-Host "Member of group: $($check.value.Count -gt 0)"
```

> **GOTCHA:** The standard `/members` endpoint may show 0 members even when the MSI is added. Use `checkMemberGroups` to verify. The "already exists" error on add is actually confirmation it's there.

### 1.4 Enable OneLake external access

Go to Fabric Admin Portal → Tenant settings → search "OneLake":

- **Users can access data stored in OneLake with apps external to Fabric** → ON

> **CRITICAL:** Without this, Purview DQ scans will fail on Fabric Lakehouse tables.

### 1.5 WAIT 15 MINUTES

The admin API settings take up to 15 minutes to propagate. **Do not proceed until you've waited.** Set a timer.

---

## Phase 2: Grant Purview MSI Access to Fabric Workspace

### Option A: Via Fabric Portal

1. Open Fabric Portal → go to the target workspace
2. Click **... (three dots)** → **Workspace access**
3. Click **Add people or group**
4. Search for the Purview account name (e.g., your Purview account)
5. Set role to **Contributor** (not Viewer — Contributor is required for DQ scans)
6. Click **Add**

### Option B: Via Fabric REST API

```powershell
$token = (az account get-access-token --resource https://api.fabric.microsoft.com --query accessToken -o tsv)
$h = @{ Authorization = "Bearer $token"; "Content-Type" = "application/json" }

# Replace with your IDs
$workspaceId = "YOUR_WORKSPACE_ID"
$purviewMsiObjectId = "YOUR_PURVIEW_MSI_OBJECT_ID"

$body = @{
    principal = @{
        id = $purviewMsiObjectId
        type = "ServicePrincipal"
    }
    role = "Contributor"
} | ConvertTo-Json -Depth 3

Invoke-RestMethod -Uri "https://api.fabric.microsoft.com/v1/workspaces/$workspaceId/roleAssignments" `
    -Headers $h -Method Post -Body $body
```

Verify:

```powershell
$roles = Invoke-RestMethod -Uri "https://api.fabric.microsoft.com/v1/workspaces/$workspaceId/roleAssignments" -Headers $h
$roles.value | ForEach-Object { Write-Host "$($_.principal.displayName) ($($_.principal.type)) = $($_.role)" }
```

> **GOTCHA:** Viewer role is sufficient for Data Map scans, but **Contributor is required for DQ scanning**. This is a different permission level.

---

## Phase 3: Register Fabric in Purview Data Map

1. Open **https://purview.microsoft.com**
2. Go to **Data Map** → **Sources** → **Register**
3. Select **Fabric** as source type
4. Name it (e.g., `Fabric Tenant`)
5. Keep default Tenant ID (same tenant)
6. Click **Register**

---

## Phase 4: Run Data Map Scan

### Option A: Via Purview Portal

1. In Data Map → Sources → find your Fabric source
2. Click **+ New scan**
3. Name: `fabric-lakehouse-scan`
4. Credential: **Managed Identity**
5. Click **Test Connection**

### Test Connection must show 3 green checks:

| Check | What it validates | Common failure cause |
|---|---|---|
| **Access** | Auth works | MSI not in security group |
| **Assets (+ lineage)** | Purview can see Fabric items | MSI not added to Fabric admin API security group |
| **Detailed metadata (Enhanced)** | Admin API enhanced metadata | `AdminApisIncludeDetailedMetadata` not enabled, or < 15 min since enabling |

### If "Enhanced/Detailed metadata" fails with error 3871:

```
ErrorCode:(3871) UserErrorDataScanPowerBIBasicMetadataFailure
```

This means:
1. `AdminApisIncludeDetailedMetadata` is not enabled — OR —
2. You haven't waited 15 minutes since enabling it — OR —  
3. The setting is enabled but the cached scan state is stale → **delete the scan, wait 2 minutes, create a new one**

### Verify settings via API:

```powershell
$token = (az account get-access-token --resource https://api.fabric.microsoft.com --query accessToken -o tsv)
$h = @{ Authorization = "Bearer $token" }
$settings = Invoke-RestMethod -Uri "https://api.fabric.microsoft.com/v1/admin/tenantsettings" -Headers $h
$settings.tenantSettings | Where-Object { 
    $_.settingName -in @("AllowServicePrincipalsUseReadAdminAPIs","AdminApisIncludeDetailedMetadata","AdminApisIncludeExpressions") 
} | ForEach-Object { 
    Write-Host "--- $($_.settingName) ---"
    Write-Host "  Enabled: $($_.enabled)"
    Write-Host "  Security Groups: $($_.enabledSecurityGroups | ConvertTo-Json -Compress)" 
}
```

All three must show `Enabled: True`.

6. Once test connection passes, set trigger to **Once**
7. Click **Save and run**
8. Wait for scan to complete (discovers lakehouse tables as data assets)

### Option B: Trigger scan via API (if scan already exists)

If you already have a Fabric source and scan registered from a previous setup, you can trigger a new run to discover tables in new workspaces:

```powershell
$purviewAccount = "YOUR_PURVIEW_ACCOUNT"
$scanEndpoint = "https://$purviewAccount.scan.purview.azure.com"
$token = (az account get-access-token --resource https://purview.azure.net --query accessToken -o tsv)
$h = @{ Authorization = "Bearer $token"; "Content-Type" = "application/json" }

# Replace with your source and scan names (find them in Data Map → Sources)
$sourceName = "Fabric-XXX"   # your registered Fabric source name
$scanName = "Scan-XXX"       # your existing scan name
$runId = [guid]::NewGuid().ToString()

# Trigger new scan run
Invoke-WebRequest -Uri "$scanEndpoint/datasources/$sourceName/scans/$scanName/runs/$runId?api-version=2022-07-01-preview" `
    -Headers $h -Method Put -Body "{}" -UseBasicParsing

# Poll for completion
do {
    Start-Sleep 30
    $runs = Invoke-RestMethod -Uri "$scanEndpoint/datasources/$sourceName/scans/$scanName/runs?api-version=2022-07-01-preview" -Headers $h
    $run = $runs.value | Where-Object { $_.id -eq $runId }
    Write-Host "Status: $($run.status) | Assets: $($run.assetsDiscovered)"
} while ($run.status -notin @("Succeeded","Failed","Canceled","CompletedWithExceptions"))
```

> **NOTE:** `CompletedWithExceptions` is normal for Fabric scans. It usually means some workspace items had minor metadata issues, but core lakehouse tables are discovered correctly.

### Verify discovery

Search the catalog to confirm your tables are visible:

```powershell
$catalogToken = (az account get-access-token --resource https://purview.azure.net --query accessToken -o tsv)
$ch = @{ Authorization = "Bearer $catalogToken"; "Content-Type" = "application/json" }

$searchBody = @{
    keywords = "dq_results dq_summary"
    filter = @{ and = @(@{ objectType = "Tables" }) }
    limit = 10
} | ConvertTo-Json -Depth 5

$results = Invoke-RestMethod -Uri "https://$purviewAccount.purview.azure.com/catalog/api/search/query?api-version=2022-08-01-preview" `
    -Headers $ch -Method Post -Body $searchBody

$results.value | ForEach-Object { Write-Host "$($_.name) | $($_.qualifiedName)" }
```

You should see `dq_results` and `dq_summary` with your workspace ID in the qualified name.

---

## Phase 5: Set Up Governance Domain + Data Product

### 5a. Create Governance Domain

1. Purview → **Unified Catalog** → **Catalog management** → **Governance domains**
2. **+ New governance domain**
3. Name: `Insurance Data Quality` (or adapt to your industry)
4. Description: *Data quality monitoring for claims and policy data processed by the DQ Rules Engine accelerator*
5. **Create**

> **NOTE:** Governance domains and data products can only be created via the Purview portal. There is no public REST API for these operations.

### 5b. Create Data Product

1. Inside the domain → **+ New data product**
2. Name: `DQ Accelerator Results`
3. Description: *Detailed pass/fail evaluations and aggregated quality scorecards from the DQ rules engine*
4. **Create**

### 5c. Add Data Assets

1. In the data product → **Add data assets**
2. Search for `dq_results` — select the one from your workspace (verify the workspace name matches, e.g., `DQ_Accelerator`)
3. Search for `dq_summary` — select the one from the same workspace
4. **Save**

> Only add `dq_results` and `dq_summary`. The source tables (`claims`, `policy_criteria`) and config table (`dq_rules_config`) don't need Purview DQ monitoring — they are inputs, not outputs.

### 5d. Create DQ Connection

This is SEPARATE from the Data Map scan — it's for the DQ quality engine to read table data.

1. **Unified Catalog** → **Health management** → **Data quality**
2. Select the governance domain (e.g., `Insurance Data Quality`)
3. **Manage** → **Connections** → **New**
4. Fill in:
   - **Display name:** `DQ Accelerator Fabric Connection`
   - **Source type:** `Fabric`
   - **Tenant ID:** your Entra tenant ID
   - **Workspace ID:** your Fabric workspace ID
   - **Lakehouse ID:** your lakehouse ID
   - **Credential:** `Microsoft Purview MSI (system)`
5. **Test connection** → must show success
6. **Save**

> **GOTCHA:** If test connection fails here, it's almost always because the Purview MSI doesn't have **Contributor** access to the workspace (Phase 2). Go back and verify with the API command from Phase 2 Option B.

---

## Phase 6: Run Data Profiling

1. Select a data asset in the data product
2. Click **Profile** → **Run profile**
3. Wait for completion
4. Review column-level stats
5. Repeat for each data asset

> Do profiling before creating rules — it shows you exact column names and types.

---

## Phase 7: Create Data Quality Rules

### CRITICAL: Expression syntax reference

Purview DQ uses **ADF (Azure Data Factory) expression language**. Here are the patterns that WORK:

#### String columns

**WRONG:**
```
rule_passed == "true"       ← ERROR: type "string" not matching "boolean"
rule_passed === "true"      ← ERROR: not valid syntax
equals(rule_passed, "true") ← ERROR: may not work
rule_passed == 'true'       ← ERROR: depends on column type detection
```

**CORRECT:**
```
toString(rule_passed) == 'true'
```

> **KEY LEARNING:** Always wrap string columns in `toString()` to avoid type mismatch errors. Use **single quotes** for string literals.

#### Numeric columns

```
toFloat(overall_pass_rate) > 95
toFloat(total_evaluations) > 0
```

Numeric columns stored in Delta may be detected as strings by Purview. If you get a type mismatch error like *"Argument 1 of type string and argument 2 of type integer must match"*, wrap the column in `toFloat()` or `toDecimal()`.

#### Null checks

```
!isNull(column_name)
```

#### Combined conditions

```
!isNull(total_evaluations) && total_evaluations > 0
```

#### String comparison with OR

```
toString(severity) != 'Critical' || toString(rule_passed) == 'true'
```

#### Freshness rules

Use the built-in **Freshness** rule type (not Custom) for timestamp columns. Select the column and set the time window (e.g., 1 day). No expression needed.

### Rules reference for a DQ engine output table

#### On the detailed results table (`dq_results`):

| Rule | Dimension | Expression | Threshold | Description |
|---|---|---|---|---|
| Pass Rate Check | Completeness | `toString(rule_passed) == 'true'` | 99 | Monitors that at least 99% of records pass their assigned DQ rules. A drop below this threshold signals degradation in source data quality. |

Additional rules you can add later:

- **No Critical Failures** (Conformity, threshold 100%) — `toString(severity) != 'Critical' || toString(rule_passed) == 'true'` — ensures zero critical-severity failures exist.
- **Data Freshness** (Freshness) — use the built-in Freshness rule on `run_timestamp` with a 1-day window — validates that the DQ engine has executed within the last 24 hours.

#### On the summary table (`dq_summary`):

| Rule | Dimension | Expression | Threshold | Description |
|---|---|---|---|---|
| Overall Pass Rate | Accuracy | `toFloat(overall_pass_rate) > 95` | 100 | Checks that the overall pass rate exceeds 95%. Below this indicates systemic data quality issues. |

Additional rules you can add later:

- **Run Completeness** (Completeness, threshold 100%) — `!isNull(total_evaluations) && toFloat(total_evaluations) > 0` — ensures every run processed a non-empty dataset.

> **GOTCHA:** Always check the ACTUAL column names in the table before writing rules. Don't assume — the profiling step shows you exact column names. Common mistake: using `pass_rate` when the actual column is `overall_pass_rate`, or `total_records` when it's `total_evaluations`.

### Creating each rule

1. Select data asset → **Rules** tab → **New rule**
2. Select **Custom** → **Next**
3. Set **Rule dimension** (Completeness, Conformity, Accuracy, etc.)
4. Type the **Row expression** in the editor
5. Click **Set score threshold** (top right) → set your percentage
6. Click **Edit name and details** → set name and description
7. Make sure toggle is **ON** (top right)
8. Click **Save**

---

## Phase 8: Run Quality Scan

1. Select a data asset → click **Run quality scan**
2. Toggle **Enable publishing of failed rows** → ON
3. Click **Run**
4. Wait for completion
5. Review scores at rule / asset / product / domain levels
6. Repeat for each data asset

---

## Phase 9: Schedule and Alert

### Schedule recurring scans

1. In Data quality → select governance domain (`Insurance Data Quality`)
2. **Manage** → **Scheduled scans** → **New**
3. Fill in:
   - **Name:** `Daily DQ Scan`
   - **Scope:** `DQ Accelerator Results` data product
   - **Schedule:** Recurring, Daily (set to run after your Fabric pipeline completes)
4. **Save**

> Max 30 assets per schedule. Create multiple schedules if needed.

### Create alerts

1. In Data quality → select governance domain
2. **Manage** → **Alerts** → **New**
3. Configure:
   - **Name:** `DQ Score Alert`
   - **Condition:** `Score less than 95%`
   - Enable notifications for failed scans
   - **Recipients:** add stakeholder emails
4. **Scope:** select `DQ Accelerator Results` data product
5. **Submit**

### Recommended alert thresholds

| Alert | Trigger | Rationale |
|---|---|---|
| Score drop | Score less than 95% | Catches systemic data quality degradation |
| Score delta | Score decreased by more than 5% | Catches sudden quality drops between runs |
| Failed scan | Failed scan notification | Catches pipeline or connectivity issues |

---

## Troubleshooting Quick Reference

| Error | Cause | Fix |
|---|---|---|
| `3871 UserErrorDataScanPowerBIBasicMetadataFailure` | Admin API enhanced metadata not enabled or not propagated | Enable all 3 admin API settings, wait 15 min, delete and recreate scan |
| Test connection: Access failed | Purview MSI not in security group | Add MSI to the security group used in admin API settings |
| Test connection: Assets failed | MSI not authorized in Fabric | Add MSI to security group, ensure group is set in admin API setting |
| DQ scan fails on Fabric table | MSI doesn't have Contributor access | Grant Contributor (not Viewer) to Purview MSI on workspace |
| DQ scan fails: can't read data | OneLake external access disabled | Enable "Users can access data stored in OneLake with apps external to Fabric" |
| Expression type mismatch | Column type detected as string | Wrap in `toString()`: `toString(column) == 'value'` |
| Column not found in rule editor | Wrong column name assumed | Check actual column names via profiling results or table schema |
| `checkMemberGroups` says member but `/members` shows 0 | Known Graph API behavior for service principals | Use `checkMemberGroups` as the source of truth |

---

## Automation Summary

Of the 9 phases above, these can be fully automated via CLI/API:

| Phase | Automatable? | Method |
|---|---|---|
| Phase 1: Admin settings | Partial | Settings must be toggled in Fabric Admin Portal; verification via API |
| Phase 2: MSI workspace access | Yes | Fabric REST API (`/roleAssignments`) |
| Phase 3: Register Fabric source | No | Purview portal only |
| Phase 4: Data Map scan | Yes (trigger) | Purview Scan API (`/runs`) |
| Phase 5: Governance domain/product | No | Purview portal only |
| Phase 6: Data profiling | No | Purview portal only |
| Phase 7: DQ rules | No | Purview portal only |
| Phase 8: Quality scan | No | Purview portal only |
| Phase 9: Schedule and alerts | No | Purview portal only |

The Fabric deployment (workspace, lakehouse, notebooks, execution) is fully automatable via the Fabric REST API.

---

## IDs Reference Template

Keep these handy for each deployment:

```
Tenant ID:       xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
Workspace ID:    xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
Lakehouse ID:    xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
SQL Endpoint ID: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
Purview Account: name
Purview MSI:     xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx (object ID)
Security Group:  xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
Fabric Source:   name (in Data Map)
Scan Name:       name
```
