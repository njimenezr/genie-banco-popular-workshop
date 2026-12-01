# Build Log

## 2026-11-30

- Leí `FEBAR_CONTEXT.md` y revisé el workshop base.
- El usuario seleccionó riesgo de crédito y aprobó `workshop.gold`.
- Copié la base a `Workshops/genie-banco-popular-workshop` sin modificar el original.
- Busqué el logo en fuentes públicas y usé el PNG alojado en el dominio oficial de Banco Popular.
- Reemplacé la identidad visual, el generador de datos, el escenario opcional, la documentación y los 32 ejercicios.
- La primera instalación local falló porque el proxy ya no ofrecía `fastapi==0.115.5`; actualicé los pins a `fastapi==0.165.0` y `uvicorn==0.54.0`.
- Regeneré `frontend/index_static.html` con cuatro tracks y 32 pasos embebidos.
- Validé JSON, sintaxis Python, YAML, endpoints `/`, `/api/tracks`, `/api/tracks/data-science` y el asset del logo.
- `databricks bundle validate --strict` pasó para `dev`.
- La primera validación `prod` advirtió que `/Workspace/Shared` era escribible por todos; moví la raíz a la carpeta del usuario y la segunda validación pasó.
- `databricks apps validate` no aplica a este proyecto FastAPI y buscó `package.json`; la validación soportada se realizó con DAB y pruebas HTTP.

## 2026-12-01

- Confirmé que no quedan referencias petroleras ni assets de branding heredados.
- Confirmé que los nombres de App resueltos son `gbp-nicolas-jimenez` para `dev` y `genie-banco-popular` para `prod`.
- No desplegué ni ejecuté el generador en Databricks; el cambio permanece validado localmente y a nivel de bundle.
- El usuario solicitó un repositorio nuevo y eligió visibilidad pública.
- Confirmé acceso ADMIN al owner de GitHub `njimenezr`.
- Revisé archivos locales, amplié `.gitignore` y ejecuté un escaneo de patrones de secretos sin hallazgos.
- Preparé la publicación con historial limpio para no heredar commits ni assets eliminados del workshop base.
- Creé el repositorio público `https://github.com/njimenezr/genie-banco-popular-workshop`.
- Inicialicé un historial nuevo en `main`; el commit raíz fue `b855268`.
- Los hooks pre-commit y pre-push ejecutaron escaneo de secretos sin bloquear la publicación.
- Publiqué `main` y verifiqué en GitHub que el repositorio es `PUBLIC` y que `main` es la rama por defecto.
