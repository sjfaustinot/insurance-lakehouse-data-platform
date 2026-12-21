# Operación del pipeline

## 1. Job `insurance-lakehouse-monthly`

Definido como código en [resources/job.yml](../resources/job.yml) (Databricks Asset Bundle).

| Tarea | Depende de | Reintentos | Timeout | Por qué |
|---|---|---:|---:|---|
| `validar_ingesta` | — | 0 | 15 min | Un archivo faltante no aparece reintentando |
| `bronze` | validar_ingesta | 1 (1 min) | 30 min | Escritura idempotente: reintentar es seguro |
| `silver` | bronze | 1 (1 min) | 30 min | Idem |
| `validar_calidad` | silver | 0 | 15 min | Un umbral incumplido es un problema de datos, no transitorio |
| `gold` | validar_calidad | 1 (1 min) | 30 min | Reconstrucción idempotente |
| `publicar` | gold | 0 | 15 min | Reconciliación final y cierre de la ejecución |
| `registrar_fallo` | todas | — | 10 min | Solo corre si alguna falla (*at least one failed*) |

- **Programación:** `0 0 6 5 * ?`, zona `America/Bogota`: día 5 de cada mes a las 6:00 a. m.
- **Concurrencia:** `max_concurrent_runs = 1`, para que dos ejecuciones nunca escriban el mismo corte.
- **Timeout total:** 2 horas. **Health rule:** aviso si dura más de 60 minutos.
- **Alertas:** correo al destinatario de `alert_email`. La variable no tiene valor por defecto para que el
  despliegue falle si falta; en un job creado a mano se configura en *Job notifications*.
- **Fecha de corte por defecto:** último día del mes anterior; se puede forzar con el parámetro.

## 2. Acuerdos operativos propuestos

| Acuerdo | Valor | Medición |
|---|---|---|
| Disponibilidad | Gold del mes publicado el día 5 antes de las 8:00 a. m. (hora Colombia) | `ctl_ejecuciones.cumple_sla`, `retraso_sla_min` |
| Frescura | Gold refleja el último día del mes anterior | `vw_ultima_ejecucion_exitosa.fecha_corte` |
| Calidad | ≤ 5 % de registros en cuarentena por dataset; reconciliación 100 % | `gold_calidad_pipeline` |
| Atención | Respuesta en 30 min en horario laboral el día 5; solución o comunicación a consumidores antes de las 12:00 | Registro del incidente |

## 3. Alertas, responsables y procedimiento

| Situación | Cómo se detecta | Responsable | Procedimiento |
|---|---|---|---|
| Falta un archivo o no cumple el contrato | `validar_ingesta` falla; correo | Ingeniero de guardia | Contactar al dueño de la fuente; cuando el archivo llegue, *Repair run* desde `validar_ingesta` |
| Falla transitoria (cómputo, red) | Reintento automático; si persiste, correo | Ingeniero de guardia | Revisar `ctl_ejecuciones.error`; *Repair run* desde la tarea fallida |
| Cuarentena sobre el umbral | `validar_calidad` falla; correo | Ingeniero + responsable de calidad del dominio | Consultar `vw_cuarentena` y `gold_calidad_pipeline`; si es un error de la fuente, pedir reenvío; si es una excepción válida aprobada por negocio, ajustar la regla por PR |
| Reconciliación con diferencias | `validar_calidad` o `publicar` falla | Ingeniero de guardia | El detalle de la verificación dice dónde se pierde el dato; corregir y reejecutar el corte |
| SLA en riesgo | Health rule > 60 min o `cumple_sla = false` | Líder del producto de datos | Comunicar a consumidores con la hora estimada |

Si la falla ocurre antes de `gold` (archivos, calidad o reconciliación Bronze-Silver), Gold sigue
mostrando el último corte exitoso. Si falla `gold` o `publicar`, las tablas Gold pueden tener ya el corte
nuevo sin validar: se revierten a mano con `RESTORE` (sección 4) y los consumidores confirman el corte vigente
en `vw_ultima_ejecucion_exitosa`. La mejora propuesta es publicar de forma atómica.

**Silver sí puede contener un corte rechazado:** `validar_calidad` corre después del `MERGE`, porque necesita
los cinco datasets y la cuarentena para reconciliar. Se corrige reejecutando el corte con el archivo o la
regla corregidos. Por eso el consumo se hace sobre Gold y las vistas, y Silver es para uso técnico.

## 4. Recuperación y reproceso

- **Reejecutar un corte:** *Run now with different parameters* con la misma `fecha_corte`. Bronze
  reemplaza el corte, Silver aplica `MERGE` y elimina lo que ya no es válido, cuarentena y resultados
  de calidad se reemplazan para ese corte, y Gold se reconstruye. El resultado es idéntico (verificado).
- **Archivo corregido por la fuente:** se reemplaza el archivo en `landing/fecha_corte=<corte>/` y se
  reejecuta el corte.
- **Repair run:** Databricks reejecuta solo la tarea fallida y las siguientes; es seguro porque cada
  tarea es idempotente.
- **Backfill:** ejecutar en orden cronológico un corte por ejecución (`max_concurrent_runs = 1`
  evita que dos cortes se escriban a la vez). Para reconstruir Silver desde toda la historia de Bronze sin recargar archivos:
  `modo=full` con la última fecha de corte.
- **Rollback de datos:** `RESTORE TABLE <tabla> TO VERSION AS OF <n>`, ubicando la versión con
  `DESCRIBE HISTORY` y el `run_id` en `ctl_ejecuciones`.

## 5. Consultas útiles

```sql
-- Últimas ejecuciones
SELECT run_id, fecha_corte, estado, tarea_fallida, error, duracion_seg, cumple_sla
FROM workspace.default.ctl_ejecuciones ORDER BY ts_inicio DESC LIMIT 10;

-- Reglas incumplidas en la última ejecución
SELECT dataset, regla, severidad, incumplimientos, porcentaje, estado
FROM workspace.default.gold_calidad_pipeline
WHERE run_id = (SELECT run_id FROM workspace.default.vw_ultima_ejecucion_exitosa)
  AND incumplimientos > 0
ORDER BY dataset, incumplimientos DESC;
```

Más consultas en [resources/queries/preguntas_negocio.sql](../resources/queries/preguntas_negocio.sql).
