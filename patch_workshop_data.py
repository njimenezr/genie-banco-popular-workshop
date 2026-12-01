# Databricks notebook source
# MAGIC %md
# MAGIC # Escenario opcional de estrés crediticio
# MAGIC
# MAGIC Acentúa un deterioro **sintético** en microcrédito e independientes durante 2026-Q3.
# MAGIC Es idempotente: repetirlo produce el mismo resultado.

# COMMAND ----------

import json

CATALOG = "workshop"
SCHEMA = "gold"

spark.sql(
    f"""
    UPDATE {CATALOG}.{SCHEMA}.fact_cartera_creditos
    SET
      days_past_due = GREATEST(days_past_due, 75),
      delinquency_bucket = CASE
        WHEN GREATEST(days_past_due, 75) > 90 THEN 'Mayor_90'
        ELSE '61-90'
      END,
      default_flag = 1
    WHERE application_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
      AND region_code IN ('CAR', 'NOR', 'SUR')
      AND (segment = 'Independiente' OR product_type = 'Microcredito')
      AND pmod(hash(loan_id), 100) < 35
    """
)

validation_df = spark.sql(
    f"""
    SELECT
      region_code,
      segment,
      product_type,
      COUNT(*) AS loans,
      AVG(default_flag) AS default_rate,
      SUM(CASE WHEN days_past_due > 30 THEN outstanding_balance_cop ELSE 0 END)
        / NULLIF(SUM(outstanding_balance_cop), 0) AS delinquency_rate_by_balance
    FROM {CATALOG}.{SCHEMA}.fact_cartera_creditos
    WHERE application_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
      AND region_code IN ('CAR', 'NOR', 'SUR')
    GROUP BY ALL
    ORDER BY default_rate DESC
    """
)
display(validation_df)

summary = {
    "status": "SUCCESS",
    "scenario": "synthetic_credit_stress_2026_q3",
    "table": f"{CATALOG}.{SCHEMA}.fact_cartera_creditos",
    "idempotent": True,
}
print(json.dumps(summary, ensure_ascii=False))
dbutils.notebook.exit(json.dumps(summary, ensure_ascii=False))
