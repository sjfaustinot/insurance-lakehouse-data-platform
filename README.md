# insurance-lakehouse-data-platform

Plataforma de datos end-to-end para el dominio asegurador sobre Databricks: integra clientes, pólizas,
recaudos, siniestros y movimientos con arquitectura Medallion (Bronze, Silver, Gold), reglas de
calidad con cuarentena, reconciliación entre capas, gobierno en Unity Catalog, tabla de control
operativo, pruebas automatizadas y CI.

| Documento | Contenido |
|---|---|
| [docs/architecture/arquitectura.md](docs/architecture/arquitectura.md) | Arquitectura objetivo en Azure, ambientes, seguridad, observabilidad, promoción, riesgos y trade-offs |
| [docs/perfilamiento.md](docs/perfilamiento.md) | Perfil de las fuentes: volumen, formatos, anomalías, tratamiento y riesgos |
| [docs/modelo_datos_y_calidad.md](docs/modelo_datos_y_calidad.md) | Granularidad, claves, métricas, reglas de negocio, catálogo de reglas de calidad y reconciliación |
| [docs/operacion.md](docs/operacion.md) | Job, reintentos, SLA, alertas, atención de incidentes, reproceso y backfill |
| [docs/presentacion_sustentacion.pdf](docs/presentacion_sustentacion.pdf) | Presentación ejecutiva de sustentación |

---

## 1. Problema y alcance

La compañía necesita una vista confiable de pólizas y siniestros. Las fuentes llegan con duplicados,
formatos de fecha distintos, claves huérfanas, montos negativos, cambios de esquema y eventos tardíos.
La solución:

- conserva cada archivo tal como llegó (Bronze) y permite reprocesar cualquier fecha de corte;
- tipa, valida y deduplica (Silver), separando errores (cuarentena) de excepciones válidas (advertencias);
- publica tres productos de datos y cinco vistas de consumo (Gold y gobierno);
- no construye Gold si la calidad no cumple el umbral o si Bronze y Silver no cuadran;
- registra cada ejecución con estado, duración, volúmenes, rechazos y cumplimiento del SLA.

Productos publicados en `workspace.default`:

| Objeto | Granularidad | Responde |
|---|---|---|
| `gold_poliza_360` | una fila por póliza válida | estado a la fecha de corte, prima emitida/recaudada/pendiente, siniestros, última actividad |
| `gold_siniestralidad_mensual` | mes × producto × sucursal | pólizas expuestas, prima devengada, costo incurrido, razón de siniestralidad |
| `gold_calidad_pipeline` | ejecución × dataset × regla | resultados de calidad, esquema y reconciliación |
| `ctl_ejecuciones` | una fila por ejecución | estado, duración, volúmenes, rechazos, SLA |
| `vw_prima_mensual`, `vw_discrepancias`, `vw_ultima_ejecucion_exitosa`, `vw_clientes_enmascarado`, `vw_cuarentena` | vistas | preguntas de negocio y consumo seguro |

## 2. Estructura del repositorio

```
src/common/          configuración, logging, escritura Delta idempotente, tabla de control
src/ingestion/       lectura de CSV a Bronze con metadatos y validación de contrato
src/transformations/ estandarización, deduplicación, Silver (MERGE), prima devengada, siniestralidad, Gold
src/quality/         data contracts, reglas con severidad, motor de cuarentena, reconciliación
notebooks/           una tarea del job por notebook; solo leen parámetros y llaman a src/
resources/           job (Asset Bundle), SQL de gobierno, consultas de negocio y trazabilidad
tests/               46 pruebas pytest (unitarias e integración sobre Spark + Delta local)
docs/                arquitectura, modelo de datos y calidad, operación
.github/workflows/   CI: ejecuta las pruebas en cada push a feature/** y en PR hacia dll
```

La lógica vive en módulos `.py` con type hints; los notebooks son delgados para que todo sea
reutilizable y probable fuera de Databricks.

## 3. Guía de reproducción (≤ 10 minutos)

### 3.1 En Databricks Free Edition

1. **Repositorio.** Workspace → Create → Git folder → `https://github.com/sjfaustinot/insurance-lakehouse-data-platform`,
   rama `feature/data-engineering`.
2. **Archivos.** Subir los cinco CSV al volumen con esta ruta (la fecha es la fecha de corte):
   ```
   /Volumes/workspace/default/volume1/landing/fecha_corte=2026-08-31/{clientes,polizas,recaudos,siniestros,movimientos}.csv
   ```
3. **Job.** Jobs & Pipelines → Create job con las 7 tareas de [resources/job.yml](resources/job.yml)
   (notebooks `00` a `05` encadenados y `99_registrar_fallo` con *Run if: at least one failed*),
   parámetros de job `fecha_corte`, `modo`, `catalogo`, `esquema`, `ruta_landing`,
   `run_id={{job.run_id}}`, `umbral_cuarentena_pct=5`, programación `0 0 6 5 * ?` en `America/Bogota`
   y *max concurrent runs = 1*. Con la CLI de Databricks el mismo job se despliega con
   `databricks bundle deploy -t dev --var="alert_email=<correo>"`.
4. **Ejecutar.** *Run now with different parameters* → `fecha_corte=2026-08-31`, `modo=incremental`.
   La duración queda registrada en `ctl_ejecuciones.duracion_seg`.
5. **Gobierno.** Ejecutar [resources/governance.sql](resources/governance.sql) en el editor SQL,
   con el correo de un evaluador en el parámetro `correo`. Para cada persona adicional, repetir solo la
   sección 5. Las personas ya deben estar invitadas al workspace.
6. **Consultas.** Ejecutar [resources/queries/preguntas_negocio.sql](resources/queries/preguntas_negocio.sql):
   seis preguntas de negocio, trazabilidad de una póliza y de un registro en cuarentena, e historial Delta.
   El perfil de las fuentes está en `perfilamiento.sql` y el costo por ejecución en `costo_ejecucion.sql`.

Prueba de manejo de error: ejecutar el job con `umbral_cuarentena_pct=1`. La tarea `validar_calidad`
falla (pólizas tiene 1,07 % en cuarentena), Gold no se publica y `ctl_ejecuciones` registra `FALLIDA`
con la tarea y el mensaje.

### 3.2 Local (pruebas)

Requisitos: Python 3.9+ y Java 17.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export JAVA_HOME=$(/usr/libexec/java_home -v 17)   # macOS; en Linux, la ruta del JDK 17
python -m pytest -q
```

En Windows, Spark local requiere `winutils`: se recomienda WSL con estos mismos comandos. El CI ejecuta las
pruebas en Linux y es la referencia.

## 4. Parámetros

| Parámetro | Valor por defecto | Uso |
|---|---|---|
| `fecha_corte` | vacío = último día del mes anterior (hora Bogotá) | fecha de corte que se procesa y carpeta de landing |
| `modo` | `incremental` | `incremental` aplica solo el corte; `full` reconstruye Silver desde todos los cortes ≤ `fecha_corte` |
| `catalogo` / `esquema` | `workspace` / `default` | ambiente destino; validados contra inyección |
| `ruta_landing` | `/Volumes/{catalogo}/{esquema}/volume1/landing` | origen de archivos |
| `run_id` | `{{job.run_id}}`; manual = `manual-<hex>` | trazabilidad en todas las capas |
| `umbral_cuarentena_pct` | `5` | porcentaje máximo en cuarentena por dataset antes de bloquear |

No hay rutas, fechas ni nombres de ambiente fijos en el código. No hay credenciales: en Databricks la
identidad es la del usuario o la *service principal* del job; en un entorno corporativo los secretos
de fuentes externas se leen de Azure Key Vault mediante un *secret scope*.

## 5. Resultados de la ejecución con fecha de corte 2026-08-31

| Dataset | Bronze | Silver | Cuarentena | Duplicados exactos |
|---|---:|---:|---:|---:|
| clientes | 502 | 500 | 1 | 1 |
| polizas | 1.502 | 1.485 | 16 | 1 |
| recaudos | 5.002 | 4.974 | 27 | 1 |
| siniestros | 2.502 | 2.484 | 17 | 1 |
| movimientos | 8.002 | 7.972 | 29 | 1 |

- `gold_poliza_360`: 1.485 pólizas (Vigente 235, Próxima a vencer 37, Vencida 929, Cancelada 284).
- `gold_siniestralidad_mensual`: 1.582 filas, de 2023-01 a 2026-08.
- Prima emitida 11.135.493.544,23; recaudada 7.176.473.009,11; devengada 10.330.309.870,28;
  costo incurrido 80.333.214.088,23 (COP).
- Razón de siniestralidad: 7,78 con todos los siniestros y 1,51 solo con siniestros dentro de vigencia.
  Cerca del 80 % de los siniestros ocurre fuera de la vigencia de su póliza: es el hallazgo principal
  para el negocio.
- Las 27 verificaciones de reconciliación pasan. Reejecutar el mismo corte produce los mismos números.

**Última ejecución exitosa en Databricks:** 2026-12-21, 11:32 a. m. (hora Colombia), `run_id` 710584487621457,
280,6 segundos.

Esa ejecución es anterior a los últimos cambios del repositorio. La regla `FUERA_DE_VIGENCIA` para movimientos
(2.305 eventos en `vw_discrepancias`) se validó en local con los mismos archivos y se verá en Databricks en la
siguiente ejecución. Las demás cifras de esta sección no cambian.

## 6. Supuestos de negocio

Declarados porque el enunciado no los define; todos son parámetros o reglas fáciles de cambiar.

| # | Supuesto | Dónde se aplica |
|---|---|---|
| S1 | La vigencia es `[inicio, fin)`: el día de fin no está cubierto. | estado, exposición, `FUERA_DE_VIGENCIA` |
| S2 | La prima devengada es proporcional a los días cubiertos en el mes, hasta la fecha de corte. | `premium.py` |
| S3 | Costo incurrido = pagado + reserva, asignado al mes de ocurrencia. | `claims.py` |
| S4 | Prima recaudada = solo transacciones `Aplicado` con fecha de pago ≤ corte. | `gold_poliza_360` |
| S5 | "Próxima a vencer" = termina en los próximos 30 días. | `EXPIRING_DAYS` |
| S6 | Una póliza cancelada devenga su vigencia completa: la fuente no trae fecha de cancelación y los eventos `CANCELACION` no son confiables ([perfilamiento](docs/perfilamiento.md), sección 5). | exposición |
| S7 | Montos negativos van a cuarentena con causa "posible devolución, pendiente de confirmar con negocio". Se validó contra los pagos: solo 1 de 8 casos es consistente con un sobrepago. | `NEGATIVO_*` |
| S8 | Fechas `dd/MM/yyyy`: se leen día/mes; ningún valor tiene mes > 12 en esa posición. | `parse_date` |
| S9 | Un siniestro fuera de vigencia es válido pero se marca; se publican dos razones de siniestralidad. | `gold_siniestralidad_mensual` |
| S10 | Una póliza sin cliente válido se publica con advertencia (la prima es real); los recaudos y siniestros de una póliza en cuarentena no entran a Gold y su monto se muestra en la reconciliación. | reglas de integridad |
| S11 | Duplicado de negocio = mismo contenido con distinto identificador; se conserva el identificador menor. | `DUPLICADO_NEGOCIO` |
| S12 | "Prima por mes" = mes de inicio de vigencia de la póliza. Lo recaudado y lo pendiente son el acumulado a la fecha de corte de esas pólizas, no lo pagado en ese mes. | `vw_prima_mensual` |
| S13 | Un evento de póliza fuera de vigencia se marca, no se rechaza: crear o renovar fuera de las fechas puede ser normal. | `FUERA_DE_VIGENCIA` |

## 7. Decisiones técnicas principales

| Decisión | Motivo |
|---|---|
| Tablas Delta **administradas** en Unity Catalog | La prueba usa un solo workspace; UC gestiona ubicación, permisos y linaje. En corporativo: externas sobre ADLS por dominio si se exige control del almacenamiento. |
| Bronze todo en texto + `_hash_fila` | Copia fiel: un formato inválido no se pierde al leer; el hash detecta duplicados exactos y reejecuciones. |
| Escritura Bronze con `replaceWhere` por `_fecha_corte` | Reejecutar un corte reemplaza solo ese corte: idempotente sin borrar historia. |
| Silver con `MERGE` por clave de negocio y versión | Estado actual por entidad; acepta tardíos y empates de marca temporal con desempate determinista. |
| Gold reconstruido completo | Un dato tardío puede cambiar cualquier mes pasado; el volumen permite recalcular en segundos. |
| Sin particionamiento | Menos de 10 mil filas por tabla: particionar crearía archivos pequeños. Con volumen real: *liquid clustering* por `fecha_corte` / `mes` y `OPTIMIZE` programado. |
| Gate de calidad antes de Gold | Gold no se construye si Silver supera el umbral o no reconcilia con Bronze. La reconciliación Silver-Gold corre después de escribir: si falla, la ejecución queda `FALLIDA`, Gold puede tener el corte sin validar y se revierte a mano con `RESTORE` ([operación](docs/operacion.md), sección 3). El control también corre después de escribir Silver, que puede quedar con un corte rechazado hasta reejecutarlo. |
| Lógica en `src/`, notebooks delgados | Reutilización, pruebas locales y revisión de código. |
| Sin `collect()` de datasets | Al driver solo llegan resultados pequeños: conteos, sumas y la lista de fechas de corte. |

## 8. Limitaciones de Free Edition y equivalente corporativo

| Limitación | Impacto en la prueba | Equivalente corporativo |
|---|---|---|
| Un solo workspace y catálogo | DEV, QA y PROD no se separan físicamente; `catalogo` es parámetro | Un workspace por ambiente o catálogo por ambiente (`dev`, `qa`, `prod`) |
| Solo cómputo serverless (Spark Connect) | Sin RDD, `cache` ni configuración de clúster | Job clusters o serverless con políticas de cómputo |
| Administración de identidades limitada | El job corre con el usuario personal y los permisos se dan a usuarios individuales | Job ejecutado por *service principal*; permisos por grupos de Entra ID |
| Cuota diaria de cómputo | Se evita ejecutar el job muchas veces | Presupuestos y alertas de costo |
| Recursos de monitoreo acotados | Observabilidad en tabla de control, vistas y notificación por correo del job | Tablero Databricks SQL / Power BI + Azure Monitor |
| Archivos subidos a mano | El landing simula la llegada de archivos | ADF o Auto Loader desde ADLS Gen2 |

## 9. Deuda técnica y mejoras futuras

- **CI lento (~15 min):** las pruebas de Silver levantan el flujo completo una por una. Compartir una
  sesión y datos por módulo o ejecutar en paralelo con `pytest-xdist`.
- **Gold reconstruido completo:** con volumen real, recalcular solo los meses afectados por tardíos
  (`replaceWhere` por `mes`).
- **Historia SCD2 de pólizas y clientes:** hoy Silver guarda el estado actual y Bronze la historia
  completa. Si negocio necesita "estado a una fecha pasada", agregar SCD2 en Silver.
- **Publicación atómica de Gold:** escribir en tablas temporales, reconciliar y luego reemplazar, para que
  un fallo en `publicar` no deje visible un Gold sin validar.
- **Reglas de calidad en tabla de configuración** para que negocio ajuste umbrales sin despliegue.
- **Ingesta incremental real** con Auto Loader y *checkpoint*, y CDC desde la base operacional
  (diseño en el documento de arquitectura).
- **Despliegue automático** del bundle desde CI hacia QA y PROD con aprobación.
- **Componentes opcionales** (tiempo casi real e IA generativa): entregados como diseño en el
  documento de arquitectura, no implementados.

## 10. Convención de nombres

`<capa>_<entidad>` en minúscula: `bronze_*`, `silver_*`, `gold_*`, `ctl_*` para control, `vw_*` para
vistas y `fn_*` para funciones. Columnas técnicas con prefijo `_` (`_run_id`, `_fecha_corte`,
`_archivo_origen`, `_hash_fila`, `_ts_ingesta`). Ramas: `dll` principal y `feature/*` para desarrollo.
Commits con prefijo `feat:`, `fix:`, `test:`, `docs:`.
