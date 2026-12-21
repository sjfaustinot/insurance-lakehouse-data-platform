# Documento de arquitectura

Plataforma de datos de seguros: pólizas, clientes, recaudos, siniestros y movimientos.

La implementación de la prueba corre en un único workspace de Databricks Free Edition. Este documento
describe la **arquitectura objetivo corporativa en Azure**, qué parte de ella está implementada y cómo
se completaría el resto.

---

## 1. Diagrama end-to-end

```mermaid
flowchart LR
  subgraph SRC[Fuentes]
    CORE[(Core de pólizas<br/>SQL Server / Oracle)]
    PAY[Recaudo / bancos<br/>archivos SFTP]
    CLM[Siniestros<br/>API REST]
    EVT[Eventos de pólizas<br/>Event Hubs / Kafka]
  end

  subgraph ING[Ingesta]
    ADF[Azure Data Factory<br/>copia y CDC]
    AL[Auto Loader<br/>archivos nuevos]
    SS[Structured Streaming<br/>eventos]
  end

  subgraph LAKE[ADLS Gen2 por ambiente]
    LND[landing/<br/>fecha_corte=...]
    subgraph UC[Unity Catalog: catálogo por ambiente]
      B[Bronze<br/>copia fiel + metadatos]
      S[Silver<br/>tipado, validado, deduplicado]
      Q[Cuarentena]
      G[Gold<br/>productos de datos]
      C[ctl_ejecuciones<br/>gold_calidad_pipeline]
    end
  end

  subgraph PROC[Procesamiento: Databricks Jobs]
    J1[validar_ingesta] --> J2[bronze] --> J3[silver] --> J4[validar_calidad] --> J5[gold] --> J6[publicar]
  end

  subgraph CONS[Consumo]
    SQLW[Databricks SQL<br/>warehouse]
    PBI[Power BI]
    ML[Modelos y<br/>asistente IA]
    API[Consumo operativo]
  end

  subgraph OPS[Plataforma transversal]
    GH[GitHub / Azure Repos<br/>PR + CI]
    DAB[Asset Bundles<br/>DEV → QA → PROD]
    KV[Azure Key Vault]
    MON[Azure Monitor<br/>alertas]
    ENTRA[Entra ID<br/>grupos]
  end

  CORE --> ADF --> LND
  PAY --> LND
  CLM --> ADF
  LND --> AL --> B
  EVT --> SS --> B
  B --> S
  S --> Q
  S --> G
  G --> SQLW --> PBI
  G --> ML
  G --> API
  PROC -.escribe.-> UC
  GH --> DAB --> PROC
  KV -.secretos.-> ADF
  KV -.secret scope.-> PROC
  PROC -.métricas.-> C --> MON
  ENTRA -.permisos.-> UC
```

Una versión exportable del diagrama se incluye en la presentación de sustentación.

**Implementado en la prueba:** landing en volumen de Unity Catalog, Bronze, Silver, cuarentena, Gold,
job con dependencias, gate de calidad, reconciliación, tabla de control, gobierno (comentarios, tags,
enmascaramiento, permisos), Git + CI con pruebas y job definido como Asset Bundle.
**Diseñado, no implementado:** ADF, Auto Loader, streaming, Key Vault, Azure Monitor, ambientes QA y
PROD, despliegue automático.

## 2. Componentes

| Componente | Responsabilidad | En la prueba |
|---|---|---|
| ADLS Gen2 | Almacenamiento del lake, una cuenta o contenedor por ambiente; landing de archivos | Volumen `workspace.default.volume1` |
| Azure Data Factory | Copia desde bases de datos y APIs, CDC, orquestación de llegada | No aplica: archivos suministrados |
| Auto Loader | Detectar archivos nuevos en landing con *checkpoint* | Lectura parametrizada por `fecha_corte` |
| Databricks Jobs | Orquestar las tareas con dependencias, reintentos, timeouts y alertas | Job `insurance-lakehouse-monthly` |
| Delta Lake | Formato transaccional: ACID, `MERGE`, `replaceWhere`, *time travel* | Todas las tablas |
| Unity Catalog | Catálogo, permisos, linaje, auditoría, tags, enmascaramiento | `workspace.default` |
| Databricks SQL | Consumo analítico y tableros | Warehouse 2X-Small, consultas de negocio |
| GitHub + Actions | Versionamiento, revisión de código, CI | Ramas `dll` y `feature/data-engineering`, CI con pytest |
| Asset Bundles | Desplegar job y código como artefacto versionado por ambiente | `databricks.yml`, `resources/job.yml` |
| Key Vault | Secretos de fuentes externas | No se requieren secretos en la prueba |
| Azure Monitor / Log Analytics | Alertas y tableros operativos centralizados | Notificación por correo y health rule del job |

## 3. Flujo de datos

1. **Llegada.** Los archivos del corte quedan en `landing/fecha_corte=YYYY-MM-DD/<dataset>.csv`.
2. **validar_ingesta.** Verifica que existan los cinco archivos, que se puedan leer, que tengan filas y
   que traigan las columnas críticas del *data contract*. Si falla, nada se escribe.
3. **bronze.** Lee todo como texto (copia fiel) y agrega `_archivo_origen`, `_ts_ingesta`, `_run_id`,
   `_fecha_corte` y `_hash_fila`. Escribe con `replaceWhere _fecha_corte = <corte>`: reejecutar
   reemplaza el corte, nunca lo duplica. Registra columnas nuevas o faltantes (evolución de esquema).
4. **silver.** Para cada dataset, en orden de dependencias (clientes → pólizas → recaudos, siniestros
   → movimientos): tipa fechas en tres formatos y montos, conforma claves, elimina duplicados exactos,
   detecta duplicados de negocio, conserva la versión más reciente por clave, valida integridad
   referencial y evalúa las reglas. Los registros con reglas de bloqueo van a `silver_cuarentena`
   con el registro original; los demás entran por `MERGE`, con sus advertencias en `_advertencias`.
5. **validar_calidad.** Guarda los resultados en `gold_calidad_pipeline`, detiene el job si algún
   dataset supera el umbral de cuarentena y reconcilia conteos y montos Bronze → Silver.
6. **gold.** Construye `gold_poliza_360` y `gold_siniestralidad_mensual` y las vistas de consumo.
7. **publicar.** Reconcilia Silver → Gold (conteos, unicidad, montos, prima devengada contra un
   cálculo independiente), cierra la ejecución en `ctl_ejecuciones` con métricas y SLA.
8. **registrar_fallo.** Solo si alguna tarea falló: marca la ejecución `FALLIDA` con la tarea y el error.

## 4. Estrategia incremental y evolución de las fuentes

**Implementado:** cada ejecución procesa una fecha de corte. Bronze acumula todos los cortes y Silver
aplica solo el corte nuevo con `MERGE`. El `MERGE` solo actualiza si la versión entrante es más reciente
(por `fecha_actualizacion` y, en empate, por el corte de llegada), así que un archivo tardío o
reenviado no pisa un dato más nuevo. El modo `full` reconstruye Silver desde Bronze, sin volver a leer
las fuentes.

**Evolución por tipo de fuente:**

| Fuente | Mecanismo | Watermark / control |
|---|---|---|
| Archivos (actual) | Auto Loader sobre landing con `cloudFiles` | *Checkpoint* con los archivos ya procesados; `rescuedDataColumn` para columnas nuevas |
| Base de datos operacional | CDC (Debezium, ADF CDC o Change Tracking de SQL Server) a Bronze; `APPLY CHANGES` / `MERGE` a Silver | LSN o `fecha_actualizacion` máxima procesada, guardada en una tabla de control |
| API REST | ADF o job Python con paginación por fecha de modificación | Última `fecha_actualizacion` recibida, con ventana de solape para tardíos |
| Eventos | Event Hubs → Structured Streaming | *Checkpoint* + watermark de evento (sección 10) |

En todos los casos el contrato es el mismo: Bronze guarda lo recibido con metadatos y Silver decide
la versión vigente por clave de negocio, así que cambiar la fuente no cambia Silver ni Gold.

## 5. Formato, particionamiento, granularidad y archivos pequeños

- **Formato:** Delta en todas las capas (ACID, `MERGE`, *time travel* para auditoría y rollback).
- **Tablas administradas:** Unity Catalog administra la ubicación y la limpieza. En corporativo se
  usarían *managed tables* sobre una ubicación de catálogo en ADLS por ambiente, o externas si un
  dominio exige controlar el almacenamiento.
- **Particionamiento:** no se particiona. Con menos de 10 mil filas por tabla, particionar por
  `_fecha_corte` generaría archivos diminutos. Con el volumen orientativo del enunciado (hasta
  3 millones de eventos por corte) se usaría *liquid clustering* por `_fecha_corte` en Bronze, por
  clave en Silver y por `mes`, `producto` en Gold, con *predictive optimization* u `OPTIMIZE`
  programado para compactar archivos pequeños.
- **Granularidad:** Bronze = fila recibida por corte; Silver = estado actual por clave de negocio;
  Gold = póliza, y mes × producto × sucursal. El detalle está en [modelo_datos_y_calidad.md](../modelo_datos_y_calidad.md).

## 6. Separación de ambientes (estrategia corporativa)

| Ambiente | Propósito | Datos | Quién despliega |
|---|---|---|---|
| DEV | Desarrollo y pruebas del ingeniero | Muestra o datos sintéticos; sin PII real | Cada ingeniero, desde su rama, con `bundle deploy -t dev` (modo *development*, recursos con prefijo de usuario) |
| QA | Integración, pruebas de regresión y validación con negocio | Copia enmascarada o subconjunto de producción | CI al aprobar el PR hacia `dll` |
| PROD | Ejecución programada y consumo | Datos reales | CI tras aprobación manual, con *service principal* |

**Aislamiento:** un catálogo de Unity Catalog por ambiente (`dev`, `qa`, `prod`), cada uno con su
ubicación en ADLS, y idealmente un workspace por ambiente ligado al mismo metastore. El código no
cambia entre ambientes: solo los parámetros `catalogo`, `esquema` y `ruta_landing`, que el bundle
define por *target*. Nadie escribe en PROD con su usuario personal.

**En la prueba:** un solo workspace y catálogo; la separación se demuestra con la parametrización y
con los *targets* comentados en `databricks.yml`.

## 7. Estrategia de promoción (CI/CD)

```mermaid
flowchart LR
  F[feature/*] -->|push| CI1[CI: pytest + validación del bundle]
  CI1 --> PR[Pull Request hacia dll<br/>revisión de código obligatoria]
  PR -->|merge| CD1[CD: deploy QA + ejecución de prueba<br/>con datos de QA]
  CD1 --> CHK{Postcondiciones<br/>calidad y reconciliación OK}
  CHK -->|sí| APR[Aprobación manual<br/>responsable del producto]
  APR --> TAG[Tag de versión vX.Y.Z]
  TAG --> CD2[CD: deploy PROD]
  CHK -->|no| FIX[Se corrige en feature/*]
```

- **Controles previos:** pruebas unitarias y de integración (implementado), `databricks bundle validate`,
  linter, y revisión de código obligatoria con *branch protection* sobre `dll`.
- **Aprobaciones:** *GitHub Environments* con revisores requeridos para QA y PROD.
- **Versionamiento de artefactos:** cada despliegue a PROD sale de un tag; el bundle (job + código)
  se despliega como unidad. Si el código crece, se empaqueta `src/` como *wheel* versionado.
- **Rollback de código:** volver a desplegar el tag anterior.
- **Rollback de datos:** `RESTORE TABLE ... TO VERSION AS OF` en las tablas afectadas, o reejecutar el
  corte con la versión anterior del código (todas las escrituras son idempotentes).
- **Auditoría:** historial de Git y de PR, historial de despliegues de GitHub, `DESCRIBE HISTORY` de
  Delta y tablas de auditoría de Unity Catalog (`system.access.audit`).

## 8. Seguridad y gobierno

**Implementado** en [resources/governance.sql](../../resources/governance.sql):

- **Registro en Unity Catalog:** todas las tablas, vistas, la función y el volumen en `workspace.default`.
- **Documentación:** `COMMENT` en las 15 tablas y en las columnas clave.
- **Clasificación:** tags de tabla (`dominio`, `capa`, `owner`, `certificado`, `contiene_pii`) y de
  columna (`clasificacion = pii` en documento, fecha de nacimiento, correo y teléfono;
  `confidencial` en referencia bancaria).
- **Enmascaramiento:** función `fn_enmascarar` que muestra el valor real solo a miembros del grupo
  `lectores_pii`; vistas `vw_clientes_enmascarado` y `vw_cuarentena` (oculta el registro original de
  clientes).
- **Mínimo privilegio:** los evaluadores reciben `USE CATALOG`, `USE SCHEMA`, `READ VOLUME` y `SELECT`
  sobre Gold, Silver y Bronze sin datos personales, y sobre las vistas enmascaradas. No reciben
  `bronze_clientes`, `silver_clientes` ni `silver_cuarentena`. No reciben permisos de escritura.
- **Sin secretos en el repositorio:** el código no usa credenciales; los correos de alerta y de
  evaluadores son *placeholders*.

**Modelo de roles corporativo** (grupos de Entra ID sincronizados con la cuenta de Databricks):

| Rol | Permisos |
|---|---|
| `ingenieros_datos` | Escritura en DEV; lectura en QA y PROD |
| `sp_pipeline_prod` (*service principal*) | Escritura en el catálogo PROD; dueño de las tablas |
| `analistas` | `SELECT` sobre Gold y vistas enmascaradas en PROD |
| `lectores_pii` | Ver valores reales de columnas personales (aprobación de privacidad) |
| `calidad_datos` | `SELECT` sobre cuarentena y `gold_calidad_pipeline` |

**Linaje y trazabilidad:** Unity Catalog registra el linaje tabla a tabla y columna a columna. Además,
cada fila lleva `_run_id`, `_fecha_corte`, `_archivo_origen` y `_hash_fila`, y Gold lleva `run_id` y
`fecha_corte`. Así un registro de Gold se puede seguir hasta Silver, Bronze, el archivo y la ejecución
(consulta en `preguntas_negocio.sql`).

**Ownership:** cada tabla tiene tag `owner`; en corporativo el dueño de Unity Catalog es un grupo, no
una persona.

**Retención y datos personales:**
- Gold: `delta.logRetentionDuration` y `deletedFileRetentionDuration` configurados para conservar
  historia auditable.
- Derecho de supresión (Ley 1581 de 2012 en Colombia): `DELETE` por `cliente_id` en Bronze, Silver
  y cuarentena, seguido de `VACUUM` para eliminar físicamente los archivos tras la retención; el
  proceso queda registrado en una tabla de solicitudes.
- Minimización: los productos Gold no exponen documento, correo ni teléfono.
- Bronze con PII se conserva por el plazo regulatorio definido por el área legal y luego se purga por
  `_fecha_corte`.

## 9. Observabilidad

**Tabla de control `ctl_ejecuciones`** (una fila por ejecución): estado (`EN_CURSO`, `EXITOSA`,
`FALLIDA`), tarea actual, última tarea completada, tarea fallida y error, inicio, fin, duración,
filas en Bronze, Silver, cuarentena y Gold, duplicados, columnas nuevas, reglas con incumplimientos,
umbral, límite de SLA, retraso en minutos y cumplimiento del SLA.

**`gold_calidad_pipeline`**: cada regla por dataset y ejecución con evaluados, incumplimientos,
porcentaje y estado, más evolución de esquema y reconciliación (esperado vs obtenido).

**Frescura:** `vw_ultima_ejecucion_exitosa` dice qué corte está publicado y cuándo.

**Costo:** `system.billing.usage` filtrado por el `job_id` da los DBU por ejecución (en Free Edition
las tablas de sistema pueden no estar disponibles; en corporativo se cruza con `ctl_ejecuciones` por
`run_id`).

**Alertas** (detalle y procedimiento en [operacion.md](../operacion.md)):

| Señal | Mecanismo | Responsable |
|---|---|---|
| Falla de cualquier tarea | Notificación del job por correo / Teams | Ingeniero de guardia |
| Duración > 60 min | Health rule del job | Ingeniero de guardia |
| Cuarentena > umbral | La tarea `validar_calidad` falla y alerta | Ingeniero + responsable de calidad |
| SLA incumplido | `cumple_sla = false` en control; alerta SQL | Líder del producto de datos |
| Datos no frescos | `vw_ultima_ejecucion_exitosa` con corte anterior al esperado | Líder del producto de datos |

## 10. Componente opcional: tiempo casi real (diseño)

Extensión para `movimientos` de pólizas y siniestros. No implementada: el entorno no tiene una fuente
de eventos y la cuota de serverless no es adecuada para un stream continuo.

- **Fuente y contrato:** Event Hubs (protocolo Kafka); evento JSON con `evento_id`, `entidad`,
  `id_entidad`, `tipo_evento`, `fecha_evento`, `secuencia` y `payload`; esquema registrado y versionado.
- **Ingesta:** Structured Streaming a `bronze_movimientos_stream` con *checkpoint* en ADLS: garantía
  *exactly-once* en la escritura Delta.
- **Duplicados:** `dropDuplicatesWithinWatermark("evento_id")`, y `MERGE` en Silver por `evento_id`
  dentro de `foreachBatch`.
- **Tardíos y fuera de orden:** watermark de 2 días sobre `fecha_evento` para el estado en memoria;
  los eventos más viejos no se descartan: van por el camino batch mensual (Bronze los conserva) y se
  marcan `RECEPCION_TARDIA`. El orden por entidad se resuelve con `secuencia`.
- **Dead-letter:** eventos que no parsean o no cumplen el contrato van a `silver_cuarentena` con la
  misma estructura que el batch.
- **Observabilidad y recuperación:** `StreamingQueryListener` con *lag*, filas por segundo y edad del
  watermark; reinicio desde el *checkpoint*; reproceso total desde Bronze si el *checkpoint* se corrompe.
- **Integración con Gold:** `gold_poliza_360` puede refrescarse cada hora con `ultima_actividad`;
  la siniestralidad sigue siendo mensual porque depende de cortes contables.
- **Costo:** `trigger(availableNow=True)` cada 15 minutos en vez de un clúster continuo, salvo que el
  negocio necesite latencia de segundos.

## 11. Componente opcional: habilitación para IA generativa (diseño)

Cómo los productos construidos habilitan un asistente conversacional gobernado (p. ej. Databricks
Genie o un agente con herramientas SQL):

- **Datos autorizados:** solo `gold_poliza_360`, `gold_siniestralidad_mensual`,
  `gold_calidad_pipeline`, `vw_prima_mensual`, `vw_discrepancias` y `vw_ultima_ejecucion_exitosa`.
  Nunca Bronze, Silver de clientes ni cuarentena.
- **Semántica:** los comentarios de tabla y columna de Unity Catalog son el contexto del modelo:
  definiciones de prima devengada, costo incurrido, estados y vigencia `[inicio, fin)`; más consultas
  de ejemplo validadas (las de `preguntas_negocio.sql`).
- **Acceso por usuario:** el asistente consulta con la identidad del usuario (*on-behalf-of*), así que
  aplican los mismos `GRANT`, filtros de fila y máscaras de columna.
- **Datos sensibles:** columnas `pii` enmascaradas por la función; el asistente no tiene acceso a
  tablas con PII.
- **Frescura y trazabilidad:** cada respuesta cita `fecha_corte` y `run_id` de la tabla consultada.
- **Solo datos certificados:** el asistente se restringe a objetos con tag `certificado = true` y
  responde "sin datos certificados" si la última ejecución falló o el SLA no se cumplió.
- **Auditoría y costos:** consultas registradas en `system.access.audit` y `system.query.history`;
  límites de uso por usuario y presupuesto del warehouse.

## 12. Riesgos, decisiones y trade-offs

| Tema | Decisión | Trade-off / riesgo | Mitigación |
|---|---|---|---|
| Fechas ambiguas `dd/MM` vs `MM/dd` | Se leen día/mes | Si una fuente usa mes/día, las fechas con día ≤ 12 se interpretarían mal | Se verificó que ningún valor tiene mes > 12; contrato con formato único por fuente |
| Montos negativos | Cuarentena, no corrección | Si son devoluciones válidas, la prima recaudada queda subestimada | Monto excluido visible en reconciliación; pendiente confirmar con negocio |
| Siniestros fuera de vigencia (~80 %) | Se publican marcados y con dos razones de siniestralidad | La razón total (7,78) puede alarmar si se lee sin contexto | Razón "en vigencia" (1,51) y vista de discrepancias; escalar a negocio como hallazgo de calidad de la fuente |
| Hijos de pólizas en cuarentena | Se excluyen de Gold con advertencia | Gold no suma esos montos | Monto excluido reportado en la reconciliación |
| Gold reconstruido completo | Simplicidad y consistencia ante tardíos | Costo lineal con el volumen | Recalcular solo meses afectados con volumen real |
| Silver con estado actual (no SCD2) | Menos complejidad | No se consulta el estado pasado de una póliza desde Silver | Bronze conserva todas las versiones; SCD2 si negocio lo requiere |
| Umbral único de cuarentena (5 %) | Fácil de explicar y parametrizar | No distingue criticidad por dataset | Umbral por dataset en tabla de configuración |
| Cancelación sin fecha | Se devenga la vigencia completa | Sobreestima prima devengada de canceladas | Pedir fecha de cancelación en el contrato de la fuente |
| Free Edition | Un solo ambiente | No se demuestra aislamiento real | Parametrización y *targets* del bundle listos |
