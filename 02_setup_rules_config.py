# Fabric Notebook: 02 — Setup DQ Rules Config (Insurance)
# =========================================================
# Creates the dq_rules_config table and populates it with
# initial data quality rules for the insurance accelerator.
#
# Rules are defined as DATA — business/compliance teams can
# add, edit, or disable rules by modifying this table directly.
# =========================================================

from pyspark.sql.types import (
    StructType, StructField, StringType, BooleanType, DateType, TimestampType
)
from pyspark.sql.functions import current_timestamp, lit
from datetime import date

# -------------------------------------------------------
# 1. Define the rules config schema
# -------------------------------------------------------

rules_schema = StructType([
    StructField("rule_id", StringType(), False),
    StructField("rule_name", StringType(), False),
    StructField("rule_description", StringType(), True),
    StructField("severity", StringType(), False),           # Critical | High | Medium | Low
    # --- Matching criteria (use * for wildcard) ---
    StructField("policy_type", StringType(), False),
    StructField("region", StringType(), False),
    StructField("product", StringType(), False),
    StructField("risk_tier", StringType(), False),
    StructField("channel", StringType(), False),
    # --- Rule definition ---
    StructField("target_column", StringType(), False),
    StructField("rule_expression", StringType(), False),
    # --- Lifecycle ---
    StructField("effective_from", DateType(), True),
    StructField("effective_to", DateType(), True),          # NULL = indefinite
    StructField("is_active", BooleanType(), False),
    StructField("created_by", StringType(), True),
])

# -------------------------------------------------------
# 2. Define initial rules
# -------------------------------------------------------

rules_data = [
    # --- R001: Commercial EU Auto claim threshold ---
    (
        "R001",
        "Commercial Auto Claim Limit",
        "Commercial auto insurance claims in EU must not exceed 50,000 per incident",
        "High",
        "Commercial", "EU", "Auto", "*", "*",
        "claim_amount",
        "claim_amount <= 50000",
        date(2026, 1, 1), None, True, "DQ_Accelerator_Setup"
    ),

    # --- R002: Commercial EU premium rate cap ---
    (
        "R002",
        "Commercial EU Premium Rate Cap",
        "Premium rate for commercial EU policies must not exceed 12%",
        "High",
        "Commercial", "EU", "*", "*", "*",
        "premium_rate",
        "premium_rate <= 0.12",
        date(2026, 1, 1), None, True, "DQ_Accelerator_Setup"
    ),

    # --- R003: Individual US Health claim limit ---
    (
        "R003",
        "Individual Health Claim Limit",
        "Individual health insurance claims in the US must not exceed 10,000 per event",
        "Medium",
        "Individual", "US", "Health", "*", "*",
        "claim_amount",
        "claim_amount <= 10000",
        date(2026, 1, 1), None, True, "DQ_Accelerator_Setup"
    ),

    # --- R004: Universal claim type validation ---
    (
        "R004",
        "Allowed Claim Types",
        "All claims must use a recognized claim type (Medical, Property, Liability, Collision, Comprehensive)",
        "Critical",
        "*", "*", "*", "*", "*",
        "claim_type",
        "claim_type IN ('Medical', 'Property', 'Liability', 'Collision', 'Comprehensive')",
        date(2026, 1, 1), None, True, "DQ_Accelerator_Setup"
    ),

    # --- R005: High-risk tier — stricter premium rate ---
    (
        "R005",
        "High-Risk Premium Rate Cap",
        "High-risk tier policies must have a premium rate not exceeding 8%",
        "Critical",
        "*", "*", "*", "High", "*",
        "premium_rate",
        "premium_rate <= 0.08",
        date(2026, 1, 1), None, True, "DQ_Accelerator_Setup"
    ),

    # --- R006: Premium rate completeness ---
    (
        "R006",
        "Premium Rate Not Null",
        "Premium rate must be populated for all policies",
        "High",
        "*", "*", "*", "*", "*",
        "premium_rate",
        "premium_rate IS NOT NULL",
        date(2026, 1, 1), None, True, "DQ_Accelerator_Setup"
    ),

    # --- R007: Positive claim amount ---
    (
        "R007",
        "Positive Claim Amount",
        "Claim amount must be greater than zero",
        "Critical",
        "*", "*", "*", "*", "*",
        "claim_amount",
        "claim_amount > 0",
        date(2026, 1, 1), None, True, "DQ_Accelerator_Setup"
    ),

    # --- R008: Policy number completeness for EU ---
    (
        "R008",
        "EU Policy Number Required",
        "All EU-region claims must have a non-null policy number",
        "High",
        "*", "EU", "*", "*", "*",
        "policy_number",
        "policy_number IS NOT NULL",
        date(2026, 1, 1), None, True, "DQ_Accelerator_Setup"
    ),

    # --- R009: Claim within coverage limit ---
    (
        "R009",
        "Claim Within Coverage Limit",
        "Claim amount must not exceed the policy coverage limit",
        "High",
        "*", "*", "*", "*", "*",
        "claim_amount",
        "claim_amount <= coverage_limit",
        date(2026, 1, 1), None, True, "DQ_Accelerator_Setup"
    ),

    # --- R010: EU policy number format ---
    (
        "R010",
        "EU Policy Number Format",
        "EU policy numbers must follow the EU-POL-YYYY-NNNNN format (18 characters)",
        "Medium",
        "*", "EU", "*", "*", "*",
        "policy_number",
        "policy_number IS NULL OR LENGTH(policy_number) = 18",
        date(2026, 1, 1), None, True, "DQ_Accelerator_Setup"
    ),
]

# -------------------------------------------------------
# 3. Create the table
# -------------------------------------------------------

rules_df = spark.createDataFrame(rules_data, schema=rules_schema)

# Add audit timestamp
rules_df = rules_df.withColumn("created_at", current_timestamp()) \
                    .withColumn("updated_by", lit(None).cast(StringType())) \
                    .withColumn("updated_at", lit(None).cast(TimestampType()))

# Write to lakehouse
rules_df.write.format("delta").mode("overwrite").saveAsTable("dq_rules_config")

print(f"✓ Created 'dq_rules_config' table with {rules_df.count()} rules")

# -------------------------------------------------------
# 4. Preview rules
# -------------------------------------------------------

print("\n--- DQ Rules Config ---")
spark.sql("""
    SELECT rule_id, rule_name, severity, 
           policy_type, region, product, risk_tier, channel,
           target_column, rule_expression, is_active
    FROM dq_rules_config 
    ORDER BY rule_id
""").show(truncate=False)

# -------------------------------------------------------
# 5. Rule coverage summary
# -------------------------------------------------------

print("--- Rule Coverage Summary ---")
spark.sql("""
    SELECT severity, COUNT(*) as rule_count
    FROM dq_rules_config
    WHERE is_active = true
    GROUP BY severity
    ORDER BY CASE severity 
        WHEN 'Critical' THEN 1 
        WHEN 'High' THEN 2 
        WHEN 'Medium' THEN 3 
        WHEN 'Low' THEN 4 
    END
""").show()

print("--- Wildcard Coverage ---")
spark.sql("""
    SELECT 
        SUM(CASE WHEN policy_type = '*' AND region = '*' AND product = '*' 
                      AND risk_tier = '*' AND channel = '*' THEN 1 ELSE 0 END) as universal_rules,
        SUM(CASE WHEN policy_type != '*' OR region != '*' OR product != '*' 
                      OR risk_tier != '*' OR channel != '*' THEN 1 ELSE 0 END) as targeted_rules
    FROM dq_rules_config
    WHERE is_active = true
""").show()

print("\n✓ Rules config setup complete. Proceed to notebook 03.")
