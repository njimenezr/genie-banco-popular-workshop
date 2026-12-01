# Genie Code Workshop — Banco Popular

> [YOUR WORDS] Workshop práctico de Databricks Genie Code para Banco Popular Colombia, con una historia conectada de riesgo de crédito basada exclusivamente en datos sintéticos.

## Contenido

| Track | Casos | Duración |
|---|---|---:|
| ⚙️ Data Engineering | Solicitudes medallion, reconciliación de cartera y pagos, Jobs nocturnos | 105 min |
| 📊 BI & Analytics | Mora, aprobación, desembolsos, Metric Views, Genie y dashboards | 105 min |
| 🧠 Data Science & ML | Predicción de default, explicabilidad, MLflow, serving y drift | 105 min |
| 🛡️ Data Governance | DQ, privacidad, masking, RLS, auditoría y Data Academy | 105 min |

## Modelo sintético

El notebook `generate_workshop_data.py` crea y reemplaza estas tablas en `workshop.gold`:

| Tabla | Filas aproximadas | Contenido |
|---|---:|---|
| `dim_clientes` | 50.000 | Segmento, región, ingresos, score y consentimiento sintéticos |
| `dim_sucursales` | 120 | Red de sucursales sintética por región |
| `fact_transacciones` | 300.000 | Pagos, desembolsos, transferencias y otros movimientos sintéticos |
| `fact_cartera_creditos` | 60.000 | Originación, saldo, mora, DTI y etiqueta de default sintética |
| `fact_kpis_diarios` | 5.840 | Solicitudes, aprobación, mora, desembolsos y tiempo de decisión |

El generador incorpora defectos intencionales: identificadores duplicados y huérfanos, fechas futuras, rangos inválidos, saldos inconsistentes y buckets de mora incorrectos. El escenario opcional `patch_workshop_data.py` acentúa el deterioro de una cohorte sintética de microcrédito e independientes en 2026-Q3.

> Ninguna tabla contiene clientes, personas, transacciones ni cifras reales de Banco Popular.

## Preparación

1. Importa `generate_workshop_data.py` como notebook de Databricks.
2. Ejecuta el notebook en compute compatible con PySpark.
3. Verifica las cinco tablas en `workshop.gold`.
4. Opcional: ejecuta `patch_workshop_data.py` para el escenario de estrés.
5. Otorga permisos de solo lectura a los participantes:

```sql
GRANT USE CATALOG ON CATALOG workshop TO `workshop_users`;
GRANT USE SCHEMA ON SCHEMA workshop.gold TO `workshop_users`;
GRANT SELECT ON ALL TABLES IN SCHEMA workshop.gold TO `workshop_users`;
```

6. Confirma que Genie Code y Foundation Model API estén habilitados para los pasos que los requieren.

## Ejecutar la app localmente

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

Abre `http://localhost:8000`.

## Validación y despliegue como Databricks App

La app usa FastAPI y respeta `DATABRICKS_APP_PORT` desde `app.yaml`.

```bash
databricks bundle validate --strict --target dev --profile <perfil>
databricks bundle deploy --target dev --profile <perfil>
```

El bundle crea la App y carga el código. Para iniciarla o actualizar su despliegue, usa `databricks apps deploy` con el nombre y `source_code_path` resueltos por `bundle validate`. No ejecutes ningún comando hasta seleccionar el workspace y perfil correctos.

## Archivos principales

```text
genie-banco-popular-workshop/
├── app.yaml
├── databricks.yml
├── main.py
├── requirements.txt
├── generate_workshop_data.py
├── patch_workshop_data.py
├── data/tracks.json
└── frontend/
    ├── index.html
    ├── index_static.html
    └── img/banco-popular-logo.png
```

## Branding

El logo se obtuvo del recurso público alojado en el dominio oficial de Banco Popular:
`https://mi.bancopopular.com.co/assets/images/logotipo-horizontalx3.png`.

El repositorio no incluye los logos heredados del workshop base.
