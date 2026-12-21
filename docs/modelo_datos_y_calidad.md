# Modelo de datos y calidad

## 1. Capas y granularidad

| Capa | Tabla | Granularidad | Clave | Escritura |
|---|---|---|---|---|
| Bronze | `bronze_<dataset>` | una fila recibida por archivo y corte | `_fecha_corte` + `_hash_fila` | `replaceWhere _fecha_corte` |
| Silver | `silver_<dataset>` | estado actual por clave de negocio | `cliente_id`, `poliza_id`, `recaudo_id`, `siniestro_id`, `evento_id` | `MERGE` |
| Silver | `silver_cuarentena` | un registro rechazado por dataset y corte | `dataset` + `clave` + `_fecha_corte` | `replaceWhere dataset, _fecha_corte` |
| Gold | `gold_poliza_360` | una fila por póliza válida | `poliza_id` | reconstrucción completa |
| Gold | `gold_siniestralidad_mensual` | mes × producto × sucursal | `mes`, `producto`, `sucursal` | reconstrucción completa |
| Gold | `gold_calidad_pipeline` | ejecución × dataset × regla | `run_id`, `tipo`, `dataset`, `regla` | `replaceWhere run_id, tipo, dataset, fecha_corte` |
| Control | `ctl_ejecuciones` | una fila por ejecución | `run_id` | `MERGE` |

**Metadatos de ingesta (todas las filas de Bronze y Silver):** `_archivo_origen`, `_ts_ingesta`,
`_run_id`, `_fecha_corte`, `_hash_fila` (SHA-256 de todas las columnas recibidas en orden fijo).

## 2. Tratamiento en Silver

1. **Tipado:** fechas en `yyyy-MM-dd`, `yyyy/MM/dd` y `dd/MM/yyyy` con `try_to_timestamp` (una fecha
   inválida da `NULL` y la regla `FORMATO_*` la detecta); montos a `decimal(18,2)`; `secuencia` a entero.
   El texto original se conserva en `_origen` para la cuarentena.
2. **Conformación de claves:** `upper(trim())` en identificadores, para que `pol0001 ` y `POL0001`
   sean la misma póliza en todas las tablas (dimensiones conformadas: póliza, cliente, producto, sucursal).
3. **Duplicados exactos:** mismo `_hash_fila` en el corte; se conserva uno y se reporta como
   `DUPLICADO_EXACTO` (informativa).
4. **Duplicados de negocio:** mismo contenido con distinto identificador; se conserva el identificador
   menor y los demás van a cuarentena (`DUPLICADO_NEGOCIO`).
5. **Versión vigente:** por clave se conserva la fila con la `fecha_actualizacion` más reciente
   (`fecha_ingesta` en recaudos y movimientos). Si dos versiones tienen la misma marca temporal, el
   desempate por `_hash_fila` es determinista: la misma entrada da siempre el mismo resultado.
   Las versiones descartadas se reportan como `VERSION_ANTERIOR`.
6. **Integridad referencial:** se valida contra todos los identificadores conocidos en Bronze
   (`_ref_existe`) y contra los que pasaron la calidad (`_ref_valida`).
7. **MERGE:** actualiza solo si la versión entrante es más nueva, o si viene del mismo corte (recarga
   corregida). Borra filas del mismo corte que ya no son válidas tras una recarga.
8. **Movimientos:** se extraen `estado_origen`, `estado_destino` y `usuario_proceso` del `payload` JSON.

## 3. Productos Gold

### gold_poliza_360

| Columna | Regla |
|---|---|
| `poliza_id`, `cliente_id`, `producto`, `sucursal`, `canal`, vigencias | de `silver_polizas` |
| `cliente_identificado`, `segmento_cliente`, `ciudad_cliente` | de `silver_clientes`; `false` si el cliente no existe o está en cuarentena |
| `estado_fuente` | estado tal como lo reporta la fuente |
| `estado_calculado` | a la fecha de corte: `Cancelada` si la fuente lo dice; `Vencida` si `fin ≤ corte`; `Futura` si `inicio > corte`; `Proxima a vencer` si `fin ≤ corte + 30`; si no, `Vigente` |
| `prima_emitida` | `prima` de la póliza |
| `prima_recaudada` | suma de recaudos `Aplicado` con `fecha_pago ≤ corte` |
| `prima_pendiente` / `recaudo_excedente` | `max(emitida − recaudada, 0)` / `max(recaudada − emitida, 0)` |
| `pagos_aplicados`, `siniestros`, `siniestros_fuera_vigencia` | conteos con fecha ≤ corte |
| `costo_incurrido` | suma de `valor_pagado + valor_reserva` de los siniestros |
| `ultima_actividad` | fecha más reciente ≤ corte entre pago, actualización de siniestro, evento de la póliza y actualización de la póliza |
| `advertencias` | reglas de advertencia de la póliza |
| `fecha_corte`, `run_id` | linaje |

Los hijos (recaudos, siniestros) se agregan **antes** del join para no multiplicar filas; la prueba
`UNICIDAD_POLIZA_360` lo verifica en cada ejecución.

### gold_siniestralidad_mensual

| Columna | Regla |
|---|---|
| `mes`, `producto`, `sucursal` | `mes` = primer día del mes |
| `polizas_expuestas` | pólizas con al menos un día cubierto en el mes, hasta la fecha de corte |
| `prima_devengada` | `prima × días cubiertos en el mes / días totales de vigencia` |
| `siniestros`, `costo_incurrido` | por mes de ocurrencia |
| `costo_incurrido_en_vigencia` | solo siniestros ocurridos dentro de `[inicio, fin)` |
| `razon_siniestralidad` | `costo_incurrido / prima_devengada`; `NULL` si no hay prima devengada |
| `razon_siniestralidad_en_vigencia` | `costo_incurrido_en_vigencia / prima_devengada` |

**Vigencia:** intervalo `[inicio, fin)`. **Historización:** Gold refleja la fecha de corte de la
ejecución; las ejecuciones anteriores se consultan con *time travel* de Delta (`VERSION AS OF`) y
la columna `run_id` de Gold permite cruzarlas con `ctl_ejecuciones`. El *time travel* está limitado por la
retención de archivos (30 días en Gold): para historia permanente se agregaría una tabla por corte.

### Vistas de consumo

| Vista | Uso |
|---|---|
| `vw_prima_mensual` | prima emitida, recaudada y pendiente por mes de inicio de vigencia, producto y sucursal |
| `vw_discrepancias` | pagos, siniestros y eventos de póliza fuera de vigencia, hijos de pólizas en cuarentena, siniestros y pagos sin póliza, recaudo mayor a la prima |
| `vw_ultima_ejecucion_exitosa` | último corte publicado, cuándo y con qué volúmenes |
| `vw_clientes_enmascarado` | clientes con datos personales enmascarados |
| `vw_cuarentena` | cuarentena sin exponer el registro original de clientes |

## 4. Data contracts

Cada fuente tiene un contrato en [src/quality/contracts.py](../src/quality/contracts.py): clave,
columnas esperadas y columnas críticas.

- **Falta una columna crítica:** el job se detiene en `validar_ingesta` (`ContractError`).
- **Falta una columna opcional o llega una nueva:** se continúa, se registra en
  `gold_calidad_pipeline` (`tipo = ESQUEMA`) y en `ctl_ejecuciones.columnas_nuevas`. La columna nueva se
  conserva en Bronze (`mergeSchema`) sin romper Silver.

## 5. Catálogo de reglas de calidad

Severidades: **BLOQUEO** = el registro va a cuarentena; **ADVERTENCIA** = el registro continúa y la
regla queda en `_advertencias`; **INFORMATIVA** = solo se cuenta.

| Regla | Dimensión | Severidad | Datasets |
|---|---|---|---|
| `COMPLETITUD_<columna crítica>` | Completitud | Bloqueo | todos |
| `FORMATO_<fecha, monto o entero>` | Validez | Bloqueo si la columna es crítica; si no, advertencia | todos |
| `DUPLICADO_NEGOCIO` | Unicidad | Bloqueo | todos |
| `DUPLICADO_EXACTO`, `VERSION_ANTERIOR` | Unicidad | Informativa | todos |
| `NEGATIVO_prima`, `NEGATIVO_valor`, `NEGATIVO_valor_pagado`, `NEGATIVO_valor_reserva` | Validez | Bloqueo | pólizas, recaudos, siniestros |
| `VIGENCIA_INVALIDA` (fin ≤ inicio) | Consistencia | Bloqueo | pólizas |
| `MONEDA_NO_SOPORTADA` (≠ COP) | Validez | Bloqueo | pólizas |
| `DOMINIO_estado`, `DOMINIO_estado_transaccion` | Validez | Advertencia | pólizas, recaudos |
| `SIN_CLIENTE` | Integridad | Advertencia | pólizas |
| `SIN_POLIZA` | Integridad | Bloqueo | recaudos, siniestros |
| `POLIZA_EN_CUARENTENA` | Integridad | Advertencia (excluido de Gold) | recaudos, siniestros |
| `FUERA_DE_VIGENCIA` | Consistencia | Advertencia | recaudos, siniestros, movimientos de póliza |
| `SIN_DOCUMENTO`, `DOCUMENTO_COMPARTIDO` | Completitud, unicidad | Advertencia | clientes |
| `SIN_ESTADO`, `AVISO_ANTES_DE_OCURRENCIA`, `AVISO_FUTURO` | Completitud, consistencia | Advertencia | siniestros |
| `SIN_ENTIDAD` | Integridad | Bloqueo | movimientos |
| `RECEPCION_TARDIA` (> 45 días), `EVENTO_POSTERIOR_A_INGESTA` | Oportunidad, consistencia | Advertencia | movimientos |

**Cuarentena (`silver_cuarentena`):** dataset, clave, reglas incumplidas, registro original en JSON,
pipeline, fecha y hora, `_run_id`, `_fecha_corte`, `_archivo_origen` y `_hash_fila`.

**Umbral:** si el porcentaje en cuarentena de cualquier dataset supera `umbral_cuarentena_pct`
(5 % por defecto), `validar_calidad` falla, Gold no se publica y la ejecución queda `FALLIDA`. Silver ya se escribió
en ese punto: conserva el corte rechazado hasta que se reejecuta.
El máximo observado con los datos de la prueba es 1,07 % (pólizas).

## 6. Reconciliación

Se guarda en `gold_calidad_pipeline` con `tipo = RECONCILIACION`, esperado, obtenido y detalle.
Cualquier diferencia detiene la publicación.

| Verificación | Qué compara |
|---|---|
| `CONTEO_ARCHIVO_BRONZE` | filas del archivo vs filas en Bronze para el corte |
| `CONTEO_BRONZE_SILVER` | Bronze − duplicados exactos − versiones anteriores − cuarentena = aceptados en Silver (calculado de forma independiente) |
| `CONTEO_CUARENTENA` | registros rechazados vs filas en cuarentena |
| `MONTO_<columna>` | suma de montos de los registros de Bronze que deben quedar en Silver (recalculada de forma independiente) vs suma en Silver |
| `CONTEO_SILVER_GOLD_POLIZAS`, `UNICIDAD_POLIZA_360` | pólizas válidas en Silver = filas de `gold_poliza_360`, sin repetidos |
| `MONTO_PRIMA_EMITIDA`, `MONTO_RECAUDO_APLICADO` | Silver vs `gold_poliza_360` |
| `MONTO_COSTO_INCURRIDO_360`, `MONTO_COSTO_INCURRIDO_MENSUAL`, `CONTEO_SINIESTROS_MENSUAL` | Silver vs ambos productos Gold; el detalle muestra lo excluido por póliza en cuarentena |
| `MONTO_PRIMA_DEVENGADA` | Gold vs un cálculo independiente por días (tolerancia por redondeo: medio centavo por póliza-mes) |

Con el corte 2026-08-31 pasan las 27 verificaciones. Lo excluido por pólizas en cuarentena es:
recaudo 91.795.477,42, costo 770.417.393,06 y 25 siniestros.

## 7. Pruebas

48 pruebas con `pytest` sobre Spark y Delta locales ([tests/](../tests)):

- **Unitarias:** fechas en varios formatos, deduplicación, prima devengada, configuración, permisos.
- **Integración Bronze:** metadatos, reejecución idempotente, columna nueva, columna crítica faltante,
  archivo inexistente.
- **Integración Silver:** causas de cuarentena, advertencias, duplicados, recarga corregida, siguiente
  período y modo `full`, gate de calidad, corte sin datos.
- **Postcondiciones Gold:** una fila por póliza, estados, exposición y siniestralidad.
- **Extremo a extremo:** las capas reconcilian, una fila perdida se detecta, una tarea fallida queda
  registrada en control.
