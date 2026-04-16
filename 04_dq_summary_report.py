# Fabric Notebook: 04 — DQ Summary Report
# ==========================================
# Generates summary metrics and reports from dq_results.
# 
# This notebook produces:
#   - Overall pass/fail rates
#   - Breakdown by severity
#   - Breakdown by rule
#   - Breakdown by policy type / region
#   - Failure trend (if multiple runs exist)
#   - A dq_summary table for Purview monitoring
# ==========================================

from pyspark.sql.functions import (
    col, count, sum as _sum, when, round as _round,
    max as _max, min as _min, current_timestamp, lit, desc
)

RESULTS_TABLE = "dq_results"
SUMMARY_TABLE = "dq_summary"

# -------------------------------------------------------
# 1. Load results
# -------------------------------------------------------

results_df = spark.read.format("delta").table(RESULTS_TABLE)
total_evaluations = results_df.count()

if total_evaluations == 0:
    print("⚠ No results found in dq_results. Run notebook 03 first.")
    raise SystemExit("No results to report on")

# Get the latest run
latest_run = results_df.agg(_max("run_timestamp")).collect()[0][0]
latest_results = results_df.filter(col("run_timestamp") == latest_run)

print(f"Latest run: {latest_run}")
print(f"Total evaluations in latest run: {latest_results.count()}")

# -------------------------------------------------------
# 2. Overall pass/fail rate
# -------------------------------------------------------

print("\n" + "=" * 60)
print("  OVERALL DATA QUALITY SCORECARD")
print("=" * 60)

overall = latest_results.agg(
    count("*").alias("total"),
    _sum(when(col("rule_passed") == True, 1).otherwise(0)).alias("passed"),
    _sum(when(col("rule_passed") == False, 1).otherwise(0)).alias("failed"),
    _sum(when(col("rule_passed").isNull(), 1).otherwise(0)).alias("errors"),
).collect()[0]

total = overall["total"]
passed = overall["passed"]
failed = overall["failed"]
errors = overall["errors"]
pass_rate = (passed / total * 100) if total > 0 else 0

print(f"\n  Total evaluations:  {total}")
print(f"  Passed:             {passed}")
print(f"  Failed:             {failed}")
print(f"  Errors/Null:        {errors}")
print(f"  Pass rate:          {pass_rate:.1f}%")
print(f"  Status:             {'PASS' if pass_rate >= 99 else 'FAIL — below 99% threshold'}")

# -------------------------------------------------------
# 3. Breakdown by severity
# -------------------------------------------------------

print("\n" + "-" * 60)
print("  BREAKDOWN BY SEVERITY")
print("-" * 60)

spark.sql(f"""
    SELECT 
        severity,
        COUNT(*) as total_evaluations,
        SUM(CASE WHEN rule_passed = true THEN 1 ELSE 0 END) as passed,
        SUM(CASE WHEN rule_passed = false THEN 1 ELSE 0 END) as failed,
        ROUND(SUM(CASE WHEN rule_passed = true THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) as pass_rate_pct
    FROM {RESULTS_TABLE}
    WHERE run_timestamp = (SELECT MAX(run_timestamp) FROM {RESULTS_TABLE})
    GROUP BY severity
    ORDER BY CASE severity WHEN 'Critical' THEN 1 WHEN 'High' THEN 2 WHEN 'Medium' THEN 3 WHEN 'Low' THEN 4 END
""").show(truncate=False)

# -------------------------------------------------------
# 4. Breakdown by rule
# -------------------------------------------------------

print("-" * 60)
print("  BREAKDOWN BY RULE")
print("-" * 60)

spark.sql(f"""
    SELECT 
        rule_id,
        rule_name,
        severity,
        COUNT(*) as records_evaluated,
        SUM(CASE WHEN rule_passed = true THEN 1 ELSE 0 END) as passed,
        SUM(CASE WHEN rule_passed = false THEN 1 ELSE 0 END) as failed,
        ROUND(SUM(CASE WHEN rule_passed = true THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) as pass_rate_pct
    FROM {RESULTS_TABLE}
    WHERE run_timestamp = (SELECT MAX(run_timestamp) FROM {RESULTS_TABLE})
    GROUP BY rule_id, rule_name, severity
    ORDER BY rule_id
""").show(50, truncate=False)

# -------------------------------------------------------
# 5. Breakdown by policy type / region
# -------------------------------------------------------

print("-" * 60)
print("  BREAKDOWN BY POLICY TYPE & REGION")
print("-" * 60)

spark.sql(f"""
    SELECT 
        policy_type,
        region,
        COUNT(*) as total_evaluations,
        SUM(CASE WHEN rule_passed = false THEN 1 ELSE 0 END) as failures,
        ROUND(SUM(CASE WHEN rule_passed = true THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) as pass_rate_pct
    FROM {RESULTS_TABLE}
    WHERE run_timestamp = (SELECT MAX(run_timestamp) FROM {RESULTS_TABLE})
    GROUP BY policy_type, region
    ORDER BY failures DESC
""").show(truncate=False)

# -------------------------------------------------------
# 6. Top failing records
# -------------------------------------------------------

print("-" * 60)
print("  TOP FAILING RECORDS")
print("-" * 60)

spark.sql(f"""
    SELECT 
        claim_id,
        policy_id,
        COUNT(*) as rules_failed,
        CONCAT_WS(', ', COLLECT_SET(rule_id)) as failed_rule_ids,
        CONCAT_WS(', ', COLLECT_SET(severity)) as severities
    FROM {RESULTS_TABLE}
    WHERE run_timestamp = (SELECT MAX(run_timestamp) FROM {RESULTS_TABLE})
      AND rule_passed = false
    GROUP BY claim_id, policy_id
    ORDER BY rules_failed DESC
""").show(20, truncate=False)

# -------------------------------------------------------
# 7. Critical failures detail
# -------------------------------------------------------

print("-" * 60)
print("  CRITICAL FAILURES (requires immediate attention)")
print("-" * 60)

critical_failures = spark.sql(f"""
    SELECT 
        claim_id, policy_id, rule_id, rule_name,
        target_column, actual_value, rule_expression,
        policy_type, region, product
    FROM {RESULTS_TABLE}
    WHERE run_timestamp = (SELECT MAX(run_timestamp) FROM {RESULTS_TABLE})
      AND rule_passed = false
      AND severity = 'Critical'
    ORDER BY claim_id, rule_id
""")

critical_count = critical_failures.count()
if critical_count == 0:
    print("  No critical failures found.")
else:
    print(f"  {critical_count} critical failure(s) detected!")
    critical_failures.show(50, truncate=False)

# -------------------------------------------------------
# 8. Write summary to Delta table (for Purview)
# -------------------------------------------------------

print("\n--- Writing summary to dq_summary table ---")

summary_df = spark.sql(f"""
    SELECT 
        run_timestamp,
        COUNT(*) as total_evaluations,
        SUM(CASE WHEN rule_passed = true THEN 1 ELSE 0 END) as total_passed,
        SUM(CASE WHEN rule_passed = false THEN 1 ELSE 0 END) as total_failed,
        ROUND(SUM(CASE WHEN rule_passed = true THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) as overall_pass_rate,
        SUM(CASE WHEN rule_passed = false AND severity = 'Critical' THEN 1 ELSE 0 END) as critical_failures,
        SUM(CASE WHEN rule_passed = false AND severity = 'High' THEN 1 ELSE 0 END) as high_failures,
        SUM(CASE WHEN rule_passed = false AND severity = 'Medium' THEN 1 ELSE 0 END) as medium_failures,
        SUM(CASE WHEN rule_passed = false AND severity = 'Low' THEN 1 ELSE 0 END) as low_failures,
        COUNT(DISTINCT claim_id) as records_evaluated,
        COUNT(DISTINCT CASE WHEN rule_passed = false THEN claim_id END) as records_with_failures,
        COUNT(DISTINCT rule_id) as rules_evaluated
    FROM {RESULTS_TABLE}
    WHERE run_timestamp = (SELECT MAX(run_timestamp) FROM {RESULTS_TABLE})
    GROUP BY run_timestamp
""")

summary_df = summary_df.withColumn("report_generated_at", current_timestamp())

summary_df.write.format("delta").mode("append").saveAsTable(SUMMARY_TABLE)

print("✓ Summary written to dq_summary table")

# -------------------------------------------------------
# 9. Final summary display
# -------------------------------------------------------

print("\n" + "=" * 60)
print("  DQ SUMMARY TABLE (for Purview monitoring)")
print("=" * 60)

spark.sql(f"SELECT * FROM {SUMMARY_TABLE} ORDER BY run_timestamp DESC").show(truncate=False)

# -------------------------------------------------------
# 10. Run history (if multiple runs exist)
# -------------------------------------------------------

run_count = results_df.select("run_timestamp").distinct().count()
if run_count > 1:
    print("\n" + "-" * 60)
    print("  QUALITY TREND (across runs)")
    print("-" * 60)
    
    spark.sql(f"""
        SELECT 
            run_timestamp,
            COUNT(*) as evaluations,
            ROUND(SUM(CASE WHEN rule_passed = true THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) as pass_rate,
            SUM(CASE WHEN rule_passed = false AND severity = 'Critical' THEN 1 ELSE 0 END) as critical_fails
        FROM {RESULTS_TABLE}
        GROUP BY run_timestamp
        ORDER BY run_timestamp
    """).show(truncate=False)

print("\n✓ DQ Summary Report complete.")
print("\nNext steps:")
print("  1. Register dq_results and dq_summary tables in Microsoft Purview")
print("  2. Configure Purview DQ rules on these tables")
print("  3. Set up alerts for critical failures and pass rate drops")
print("  4. Schedule the pipeline for automated daily execution")
