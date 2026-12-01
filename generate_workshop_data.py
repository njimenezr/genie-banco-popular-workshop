# Databricks notebook source
# MAGIC %md
# MAGIC # Workshop Data Generator — Banco Popular Genie Code Workshop
# MAGIC
# MAGIC Genera cinco tablas **100% sintéticas** de riesgo de crédito en `workshop.gold`.
# MAGIC Incluye patrones de negocio y defectos intencionales para ejercicios de ingeniería, analítica, ML y gobierno.
# MAGIC
# MAGIC **Idempotente:** todas las tablas se reemplazan en cada ejecución.

# COMMAND ----------

import json

from pyspark.sql import functions as F

CATALOG = "workshop"
SCHEMA = "gold"
AS_OF_DATE = "2026-11-30"

N_CLIENTS = 50_000
N_BRANCHES = 120
N_TRANSACTIONS = 300_000
N_LOANS = 60_000
N_KPI_DAYS = 730

REGIONS = [
    (0, "BOG", "Bogotá", "Bogotá D.C.", 0.000),
    (1, "CAR", "Caribe", "Barranquilla", 0.012),
    (2, "ANT", "Antioquia", "Medellín", 0.004),
    (3, "CAF", "Eje Cafetero", "Pereira", 0.006),
    (4, "CEN", "Centro", "Ibagué", 0.009),
    (5, "ORI", "Oriente", "Bucaramanga", 0.007),
    (6, "NOR", "Norte", "Cúcuta", 0.018),
    (7, "SUR", "Sur Occidente", "Cali", 0.011),
]


def ratio(column_name: str, salt: int):
    return F.pmod(F.hash(F.col(column_name), F.lit(salt)), F.lit(10_000)) / F.lit(10_000.0)


spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
regions_df = spark.createDataFrame(
    REGIONS,
    "region_idx int, region_code string, region_name string, main_city string, risk_adjustment double",
)

print(f"Target: {CATALOG}.{SCHEMA}")
print("Todos los registros son sintéticos y no representan clientes reales de Banco Popular.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tabla 1: `dim_clientes`

# COMMAND ----------

client_base = (
    spark.range(N_CLIENTS)
    .withColumn("region_idx", F.pmod(F.hash("id", F.lit(7)), F.lit(len(REGIONS))))
    .join(regions_df, "region_idx")
    .withColumn("segment_r", ratio("id", 11))
    .withColumn("score_r", ratio("id", 13))
    .withColumn("income_r", ratio("id", 17))
    .withColumn("date_r", ratio("id", 19))
    .withColumn("digital_r", ratio("id", 23))
)

clients_clean = (
    client_base
    .withColumn("customer_id", F.format_string("CLI-%07d", F.col("id") + 1))
    .withColumn(
        "segment",
        F.when(F.col("segment_r") < 0.44, "Masivo")
        .when(F.col("segment_r") < 0.66, "Pensionado")
        .when(F.col("segment_r") < 0.82, "Independiente")
        .when(F.col("segment_r") < 0.94, "Preferente")
        .otherwise("Pyme"),
    )
    .withColumn("age", (F.lit(21) + F.floor(ratio("id", 29) * 58)).cast("int"))
    .withColumn("monthly_income_cop", F.round(F.exp(F.lit(14.2) + F.col("income_r") * 2.1), -3))
    .withColumn(
        "credit_score",
        F.round(
            F.least(
                F.lit(850.0),
                F.greatest(
                    F.lit(300.0),
                    F.lit(360.0) + F.col("score_r") * 430 - F.col("risk_adjustment") * 1_400,
                ),
            ),
            0,
        ).cast("int"),
    )
    .withColumn(
        "risk_band",
        F.when(F.col("credit_score") >= 760, "A")
        .when(F.col("credit_score") >= 680, "B")
        .when(F.col("credit_score") >= 600, "C")
        .when(F.col("credit_score") >= 520, "D")
        .otherwise("E"),
    )
    .withColumn("digital_active", F.col("digital_r") < 0.73)
    .withColumn("onboarding_date", F.date_sub(F.lit(AS_OF_DATE).cast("date"), (F.col("date_r") * 3650).cast("int")))
    .withColumn("data_consent", ratio("id", 31) > 0.025)
    .select(
        "id",
        "customer_id",
        "segment",
        "region_code",
        "region_name",
        "main_city",
        "age",
        "monthly_income_cop",
        "credit_score",
        "risk_band",
        "digital_active",
        "onboarding_date",
        "data_consent",
    )
)

clients_lookup = clients_clean.select(
    "customer_id", "segment", "region_code", "region_name", "monthly_income_cop"
)

clients_dirty = (
    clients_clean
    .withColumn(
        "customer_id",
        F.when(F.col("id").between(16, 20), F.format_string("CLI-%07d", F.col("id") - 15))
        .otherwise(F.col("customer_id")),
    )
    .withColumn("region_code", F.when(F.col("id") < 10, F.lit(None)).otherwise(F.col("region_code")))
    .withColumn(
        "onboarding_date",
        F.when(F.col("id").between(10, 15), F.lit("2027-03-15").cast("date"))
        .otherwise(F.col("onboarding_date")),
    )
    .withColumn(
        "segment",
        F.when(F.col("id").between(39, 53), F.lower("segment")).otherwise(F.col("segment")),
    )
    .withColumn(
        "credit_score",
        F.when(F.col("id").between(21, 29), F.lit(150))
        .when(F.col("id").between(30, 38), F.lit(950))
        .otherwise(F.col("credit_score")),
    )
    .drop("id")
)

clients_dirty.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA}.dim_clientes"
)
print(f"✅ {CATALOG}.{SCHEMA}.dim_clientes: {N_CLIENTS:,} filas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tabla 2: `dim_sucursales`

# COMMAND ----------

branches = (
    spark.range(N_BRANCHES)
    .withColumn("region_idx", F.pmod(F.hash("id", F.lit(37)), F.lit(len(REGIONS))))
    .join(regions_df, "region_idx")
    .withColumn("branch_id", F.format_string("SUC-%04d", F.col("id") + 1))
    .withColumn("branch_name", F.format_string("Sucursal %s %03d", F.col("main_city"), F.col("id") + 1))
    .withColumn(
        "branch_type",
        F.when(ratio("id", 41) < 0.58, "Tradicional")
        .when(ratio("id", 41) < 0.82, "Liviana")
        .otherwise("Centro Empresarial"),
    )
    .withColumn("service_channel", F.when(ratio("id", 43) < 0.76, "Mixto").otherwise("Asesoría"))
    .withColumn("latitude", F.round(F.lit(1.0) + ratio("id", 47) * 10, 6))
    .withColumn("longitude", F.round(F.lit(-77.5) + ratio("id", 53) * 6, 6))
    .withColumn(
        "branch_id",
        F.when(F.col("id").between(8, 10), F.format_string("SUC-%04d", F.col("id") - 7))
        .otherwise(F.col("branch_id")),
    )
    .withColumn("region_code", F.when(F.col("id") < 8, F.lit(None)).otherwise(F.col("region_code")))
    .withColumn(
        "branch_type",
        F.when(F.col("id").between(11, 20), F.lower("branch_type")).otherwise(F.col("branch_type")),
    )
    .select(
        "branch_id",
        "branch_name",
        "region_code",
        "region_name",
        "main_city",
        "branch_type",
        "service_channel",
        "latitude",
        "longitude",
    )
)

branches.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA}.dim_sucursales"
)
print(f"✅ {CATALOG}.{SCHEMA}.dim_sucursales: {N_BRANCHES:,} filas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tabla 3: `fact_transacciones`

# COMMAND ----------

transactions = (
    spark.range(N_TRANSACTIONS)
    .withColumn("transaction_id", F.format_string("TX-%010d", F.col("id") + 1))
    .withColumn("customer_idx", F.pmod(F.hash("id", F.lit(59)), F.lit(N_CLIENTS)))
    .withColumn("customer_id", F.format_string("CLI-%07d", F.col("customer_idx") + 1))
    .withColumn("branch_id", F.format_string("SUC-%04d", F.pmod(F.hash("id", F.lit(61)), F.lit(N_BRANCHES)) + 1))
    .withColumn("transaction_r", ratio("id", 67))
    .withColumn(
        "transaction_type",
        F.when(F.col("transaction_r") < 0.28, "Pago_Credito")
        .when(F.col("transaction_r") < 0.39, "Desembolso")
        .when(F.col("transaction_r") < 0.61, "Transferencia")
        .when(F.col("transaction_r") < 0.76, "Retiro")
        .when(F.col("transaction_r") < 0.92, "Compra")
        .otherwise("Consignacion"),
    )
    .withColumn("transaction_date", F.date_sub(F.lit(AS_OF_DATE).cast("date"), (ratio("id", 71) * 730).cast("int")))
    .withColumn("amount_cop", F.round(F.exp(F.lit(12.0) + ratio("id", 73) * 5.2), -2))
    .withColumn(
        "channel",
        F.when(ratio("id", 79) < 0.40, "App")
        .when(ratio("id", 79) < 0.60, "Oficina")
        .when(ratio("id", 79) < 0.75, "Web")
        .when(ratio("id", 79) < 0.90, "ATM")
        .otherwise("Corresponsal"),
    )
    .withColumn(
        "status",
        F.when(ratio("id", 83) < 0.93, "Aprobada")
        .when(ratio("id", 83) < 0.985, "Rechazada")
        .otherwise("Reversada"),
    )
    .withColumn(
        "customer_id",
        F.when(F.col("id") < 60, F.format_string("CLI-ORPHAN-%04d", F.col("id") + 1))
        .otherwise(F.col("customer_id")),
    )
    .withColumn(
        "transaction_date",
        F.when(F.col("id").between(60, 89), F.lit(None).cast("date"))
        .otherwise(F.col("transaction_date")),
    )
    .withColumn(
        "amount_cop",
        F.when(F.col("id").between(90, 239), F.lit(0.0))
        .when(F.col("id").between(240, 264), -F.col("amount_cop"))
        .otherwise(F.col("amount_cop")),
    )
    .select(
        "transaction_id",
        "customer_id",
        "branch_id",
        "transaction_date",
        "transaction_type",
        "amount_cop",
        "channel",
        "status",
    )
)

transactions.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA}.fact_transacciones"
)
print(f"✅ {CATALOG}.{SCHEMA}.fact_transacciones: {N_TRANSACTIONS:,} filas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tabla 4: `fact_cartera_creditos`

# COMMAND ----------

loan_base = (
    spark.range(N_LOANS)
    .withColumn("customer_idx", F.pmod(F.hash("id", F.lit(89)), F.lit(N_CLIENTS)))
    .withColumn("customer_id", F.format_string("CLI-%07d", F.col("customer_idx") + 1))
    .join(clients_lookup, "customer_id")
    .withColumn("product_r", ratio("id", 97))
    .withColumn(
        "product_type",
        F.when(F.col("product_r") < 0.32, "Libranza")
        .when(F.col("product_r") < 0.55, "Libre Inversion")
        .when(F.col("product_r") < 0.72, "Tarjeta de Credito")
        .when(F.col("product_r") < 0.84, "Vehiculo")
        .when(F.col("product_r") < 0.94, "Hipotecario")
        .otherwise("Microcredito"),
    )
    .withColumn("application_date", F.date_sub(F.lit(AS_OF_DATE).cast("date"), (ratio("id", 101) * 1460).cast("int")))
    .withColumn("disbursement_date", F.date_add("application_date", (F.lit(1) + ratio("id", 103) * 9).cast("int")))
    .withColumn(
        "term_months",
        F.when(F.col("product_type") == "Hipotecario", F.lit(180))
        .when(F.col("product_type") == "Vehiculo", F.lit(60))
        .when(F.col("product_type") == "Microcredito", F.lit(24))
        .otherwise(F.lit(48)),
    )
    .withColumn("maturity_date", F.add_months("disbursement_date", F.col("term_months")))
    .withColumn(
        "loan_amount_cop",
        F.round(
            F.when(F.col("product_type") == "Hipotecario", F.lit(90_000_000) + ratio("id", 107) * 510_000_000)
            .when(F.col("product_type") == "Vehiculo", F.lit(25_000_000) + ratio("id", 107) * 175_000_000)
            .when(F.col("product_type") == "Microcredito", F.lit(1_000_000) + ratio("id", 107) * 24_000_000)
            .otherwise(F.lit(2_000_000) + ratio("id", 107) * 78_000_000),
            -3,
        ),
    )
    .withColumn("credit_score_at_origination", (F.lit(300) + ratio("id", 109) * 550).cast("int"))
    .withColumn("debt_to_income", F.round(F.lit(0.12) + ratio("id", 113) * 0.78, 4))
    .withColumn(
        "interest_rate_ea",
        F.round(
            F.lit(0.105)
            + (F.lit(850) - F.col("credit_score_at_origination")) / 10_000
            + F.when(F.col("product_type") == "Microcredito", 0.07).otherwise(0.0),
            4,
        ),
    )
    .withColumn(
        "default_probability",
        F.least(
            F.lit(0.70),
            F.lit(0.015)
            + (F.lit(850) - F.col("credit_score_at_origination")) / 1_900
            + F.greatest(F.lit(0.0), F.col("debt_to_income") - F.lit(0.45)) * 0.45
            + F.when(F.col("segment") == "Independiente", 0.055).otherwise(0.0)
            + F.when(F.col("product_type") == "Microcredito", 0.08).otherwise(0.0),
        ),
    )
)

loans = (
    loan_base
    .withColumn("default_flag", (ratio("id", 127) < F.col("default_probability")).cast("int"))
    .withColumn(
        "days_past_due",
        F.when(F.col("default_flag") == 1, (F.lit(31) + ratio("id", 131) * 210).cast("int"))
        .when(ratio("id", 137) < 0.10, (F.lit(1) + ratio("id", 139) * 29).cast("int"))
        .otherwise(F.lit(0)),
    )
    .withColumn(
        "delinquency_bucket",
        F.when(F.col("days_past_due") == 0, "Al_dia")
        .when(F.col("days_past_due") <= 30, "1-30")
        .when(F.col("days_past_due") <= 60, "31-60")
        .when(F.col("days_past_due") <= 90, "61-90")
        .otherwise("Mayor_90"),
    )
    .withColumn("outstanding_balance_cop", F.round(F.col("loan_amount_cop") * (0.12 + ratio("id", 149) * 0.86), -3))
    .withColumn("monthly_payment_cop", F.round(F.col("loan_amount_cop") / F.col("term_months") * 1.28, -3))
    .withColumn("annual_income_cop", F.round(F.col("monthly_income_cop") * 12, -3))
    .withColumn("branch_id", F.format_string("SUC-%04d", F.pmod(F.hash("id", F.lit(151)), F.lit(N_BRANCHES)) + 1))
    .withColumn("loan_id", F.format_string("CRED-%08d", F.col("id") + 1))
    .withColumn("days_past_due", F.when(F.col("id").between(0, 7), F.lit(-5)).otherwise(F.col("days_past_due")))
    .withColumn(
        "maturity_date",
        F.when(F.col("id").between(8, 11), F.date_sub("disbursement_date", 30)).otherwise(F.col("maturity_date")),
    )
    .withColumn(
        "outstanding_balance_cop",
        F.when(F.col("id").between(12, 21), F.col("loan_amount_cop") * 1.2)
        .otherwise(F.col("outstanding_balance_cop")),
    )
    .withColumn(
        "debt_to_income",
        F.when(F.col("id").between(22, 26), F.lit(None).cast("double")).otherwise(F.col("debt_to_income")),
    )
    .withColumn(
        "delinquency_bucket",
        F.when(F.col("id").between(27, 38), "Al_dia").otherwise(F.col("delinquency_bucket")),
    )
    .select(
        "loan_id",
        "customer_id",
        "branch_id",
        "segment",
        "region_code",
        "region_name",
        "product_type",
        "application_date",
        "disbursement_date",
        "maturity_date",
        "term_months",
        "loan_amount_cop",
        "outstanding_balance_cop",
        "monthly_payment_cop",
        "annual_income_cop",
        "interest_rate_ea",
        "credit_score_at_origination",
        "debt_to_income",
        "days_past_due",
        "delinquency_bucket",
        "default_flag",
    )
)

loans.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA}.fact_cartera_creditos"
)
print(f"✅ {CATALOG}.{SCHEMA}.fact_cartera_creditos: {N_LOANS:,} filas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tabla 5: `fact_kpis_diarios`

# COMMAND ----------

kpis = (
    spark.range(N_KPI_DAYS)
    .crossJoin(regions_df)
    .withColumn("kpi_date", F.date_sub(F.lit(AS_OF_DATE).cast("date"), (F.lit(N_KPI_DAYS - 1) - F.col("id")).cast("int")))
    .withColumn("shock", (F.col("kpi_date").between("2026-07-01", "2026-09-30")) & F.col("region_code").isin("CAR", "NOR", "SUR"))
    .withColumn("applications", (F.lit(110) + ratio("id", 157) * 90 + F.col("region_idx") * 8).cast("int"))
    .withColumn(
        "approval_rate",
        F.round(F.lit(0.73) - F.col("risk_adjustment") - F.when(F.col("shock"), 0.055).otherwise(0.0) + ratio("id", 163) * 0.04, 4),
    )
    .withColumn("approved_applications", F.round(F.col("applications") * F.col("approval_rate"), 0).cast("int"))
    .withColumn("conversion_rate", F.round(F.col("approval_rate") * (0.78 + ratio("id", 167) * 0.12), 4))
    .withColumn(
        "delinquency_rate",
        F.round(F.lit(0.038) + F.col("risk_adjustment") + F.when(F.col("shock"), 0.035).otherwise(0.0) + ratio("id", 173) * 0.012, 4),
    )
    .withColumn("default_rate", F.round(F.col("delinquency_rate") * (0.34 + ratio("id", 179) * 0.18), 4))
    .withColumn("avg_time_to_decision_hours", F.round(F.lit(8.5) + F.when(F.col("shock"), 5.5).otherwise(0.0) + ratio("id", 181) * 4.0, 2))
    .withColumn("disbursed_amount_cop", F.round(F.col("approved_applications") * (8_000_000 + ratio("id", 191) * 18_000_000), -3))
    .withColumn("net_interest_income_cop", F.round(F.col("disbursed_amount_cop") * (0.00035 + ratio("id", 193) * 0.00015), -3))
    .withColumn("approval_rate", F.when((F.col("id") == 0) & (F.col("region_idx") < 2), F.lit(1.2)).otherwise(F.col("approval_rate")))
    .withColumn("delinquency_rate", F.when((F.col("id") == 1) & (F.col("region_idx") < 3), F.lit(-0.1)).otherwise(F.col("delinquency_rate")))
    .withColumn("region_code", F.when((F.col("id") == 2) & (F.col("region_idx") < 6), "DESCONOCIDO").otherwise(F.col("region_code")))
    .select(
        "kpi_date",
        "region_code",
        "region_name",
        "applications",
        "approved_applications",
        "approval_rate",
        "conversion_rate",
        "delinquency_rate",
        "default_rate",
        "avg_time_to_decision_hours",
        "disbursed_amount_cop",
        "net_interest_income_cop",
    )
)

kpis.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA}.fact_kpis_diarios"
)
print(f"✅ {CATALOG}.{SCHEMA}.fact_kpis_diarios: {N_KPI_DAYS * len(REGIONS):,} filas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clasificación y validación

# COMMAND ----------

spark.sql(
    f"ALTER TABLE {CATALOG}.{SCHEMA}.dim_clientes SET TBLPROPERTIES "
    "('classification'='restricted-pii', 'data_origin'='synthetic', 'domain'='credit-risk')"
)
spark.sql(
    f"ALTER TABLE {CATALOG}.{SCHEMA}.dim_sucursales SET TBLPROPERTIES "
    "('classification'='internal', 'data_origin'='synthetic', 'domain'='reference')"
)
spark.sql(
    f"ALTER TABLE {CATALOG}.{SCHEMA}.fact_transacciones SET TBLPROPERTIES "
    "('classification'='restricted-financial', 'data_origin'='synthetic', 'domain'='transactions')"
)
spark.sql(
    f"ALTER TABLE {CATALOG}.{SCHEMA}.fact_cartera_creditos SET TBLPROPERTIES "
    "('classification'='restricted-credit', 'data_origin'='synthetic', 'domain'='credit-risk')"
)
spark.sql(
    f"ALTER TABLE {CATALOG}.{SCHEMA}.fact_kpis_diarios SET TBLPROPERTIES "
    "('classification'='internal-aggregate', 'data_origin'='synthetic', 'domain'='credit-risk')"
)

validation_df = spark.sql(
    f"""
    SELECT 'dim_clientes' AS table_name, COUNT(*) AS row_count FROM {CATALOG}.{SCHEMA}.dim_clientes
    UNION ALL
    SELECT 'dim_sucursales', COUNT(*) FROM {CATALOG}.{SCHEMA}.dim_sucursales
    UNION ALL
    SELECT 'fact_transacciones', COUNT(*) FROM {CATALOG}.{SCHEMA}.fact_transacciones
    UNION ALL
    SELECT 'fact_cartera_creditos', COUNT(*) FROM {CATALOG}.{SCHEMA}.fact_cartera_creditos
    UNION ALL
    SELECT 'fact_kpis_diarios', COUNT(*) FROM {CATALOG}.{SCHEMA}.fact_kpis_diarios
    """
)
display(validation_df)

summary = {
    "status": "SUCCESS",
    "catalog": CATALOG,
    "schema": SCHEMA,
    "tables": 5,
    "synthetic_only": True,
    "rows": {
        "dim_clientes": N_CLIENTS,
        "dim_sucursales": N_BRANCHES,
        "fact_transacciones": N_TRANSACTIONS,
        "fact_cartera_creditos": N_LOANS,
        "fact_kpis_diarios": N_KPI_DAYS * len(REGIONS),
    },
}
print(json.dumps(summary, ensure_ascii=False))
dbutils.notebook.exit(json.dumps(summary, ensure_ascii=False))
