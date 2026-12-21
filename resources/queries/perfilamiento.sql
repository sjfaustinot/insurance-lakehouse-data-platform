-- Source profiling over Bronze, where every value is still the original text.
-- Run after the bronze task. Results and conclusions: docs/perfilamiento.md.

-- 1. Rows, distinct keys and exact duplicates per dataset
SELECT 'clientes' AS dataset, COUNT(*) AS filas, COUNT(DISTINCT cliente_id) AS claves, COUNT(*) - COUNT(DISTINCT _hash_fila) AS duplicados_exactos
FROM workspace.default.bronze_clientes WHERE _fecha_corte = DATE'2026-08-31'
UNION ALL
SELECT 'polizas', COUNT(*), COUNT(DISTINCT poliza_id), COUNT(*) - COUNT(DISTINCT _hash_fila)
FROM workspace.default.bronze_polizas WHERE _fecha_corte = DATE'2026-08-31'
UNION ALL
SELECT 'recaudos', COUNT(*), COUNT(DISTINCT recaudo_id), COUNT(*) - COUNT(DISTINCT _hash_fila)
FROM workspace.default.bronze_recaudos WHERE _fecha_corte = DATE'2026-08-31'
UNION ALL
SELECT 'siniestros', COUNT(*), COUNT(DISTINCT siniestro_id), COUNT(*) - COUNT(DISTINCT _hash_fila)
FROM workspace.default.bronze_siniestros WHERE _fecha_corte = DATE'2026-08-31'
UNION ALL
SELECT 'movimientos', COUNT(*), COUNT(DISTINCT evento_id), COUNT(*) - COUNT(DISTINCT _hash_fila)
FROM workspace.default.bronze_movimientos WHERE _fecha_corte = DATE'2026-08-31';

-- 2. Date formats: digits are replaced by 9 to show the pattern
WITH fechas AS (
  SELECT 'clientes' AS dataset, stack(2, 'fecha_nacimiento', fecha_nacimiento, 'fecha_actualizacion', fecha_actualizacion) AS (columna, valor)
  FROM workspace.default.bronze_clientes WHERE _fecha_corte = DATE'2026-08-31'
  UNION ALL
  SELECT 'polizas', stack(3, 'fecha_inicio_vigencia', fecha_inicio_vigencia, 'fecha_fin_vigencia', fecha_fin_vigencia, 'fecha_actualizacion', fecha_actualizacion) AS (columna, valor)
  FROM workspace.default.bronze_polizas WHERE _fecha_corte = DATE'2026-08-31'
  UNION ALL
  SELECT 'recaudos', stack(2, 'fecha_pago', fecha_pago, 'fecha_ingesta', fecha_ingesta) AS (columna, valor)
  FROM workspace.default.bronze_recaudos WHERE _fecha_corte = DATE'2026-08-31'
  UNION ALL
  SELECT 'siniestros', stack(3, 'fecha_ocurrencia', fecha_ocurrencia, 'fecha_aviso', fecha_aviso, 'fecha_actualizacion', fecha_actualizacion) AS (columna, valor)
  FROM workspace.default.bronze_siniestros WHERE _fecha_corte = DATE'2026-08-31'
  UNION ALL
  SELECT 'movimientos', stack(2, 'fecha_evento', fecha_evento, 'fecha_ingesta', fecha_ingesta) AS (columna, valor)
  FROM workspace.default.bronze_movimientos WHERE _fecha_corte = DATE'2026-08-31'
)
SELECT dataset, columna, coalesce(regexp_replace(trim(valor), '[0-9]', '9'), '(vacio)') AS patron, COUNT(*) AS filas
FROM fechas
GROUP BY ALL
ORDER BY dataset, columna, filas DESC;

-- 3. Is dd/MM/yyyy ambiguous? A second number above 12 would prove MM/dd/yyyy
SELECT COUNT(*) AS fechas_con_barra,
       SUM(int(try_cast(split(valor, '/')[0] AS INT) > 12)) AS primer_numero_mayor_a_12,
       SUM(int(try_cast(split(valor, '/')[1] AS INT) > 12)) AS segundo_numero_mayor_a_12
FROM (
  SELECT explode(array(fecha_nacimiento, fecha_actualizacion)) AS valor FROM workspace.default.bronze_clientes WHERE _fecha_corte = DATE'2026-08-31'
  UNION ALL
  SELECT explode(array(fecha_inicio_vigencia, fecha_fin_vigencia, fecha_actualizacion)) FROM workspace.default.bronze_polizas WHERE _fecha_corte = DATE'2026-08-31'
  UNION ALL
  SELECT explode(array(fecha_pago, fecha_ingesta)) FROM workspace.default.bronze_recaudos WHERE _fecha_corte = DATE'2026-08-31'
  UNION ALL
  SELECT explode(array(fecha_ocurrencia, fecha_aviso, fecha_actualizacion)) FROM workspace.default.bronze_siniestros WHERE _fecha_corte = DATE'2026-08-31'
  UNION ALL
  SELECT explode(array(fecha_evento, fecha_ingesta)) FROM workspace.default.bronze_movimientos WHERE _fecha_corte = DATE'2026-08-31'
)
WHERE trim(valor) RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$';

-- 4. Values of the main categories
SELECT 'polizas.estado' AS columna, estado AS valor, COUNT(*) AS filas FROM workspace.default.bronze_polizas WHERE _fecha_corte = DATE'2026-08-31' GROUP BY estado
UNION ALL
SELECT 'polizas.producto', producto, COUNT(*) FROM workspace.default.bronze_polizas WHERE _fecha_corte = DATE'2026-08-31' GROUP BY producto
UNION ALL
SELECT 'polizas.moneda', moneda, COUNT(*) FROM workspace.default.bronze_polizas WHERE _fecha_corte = DATE'2026-08-31' GROUP BY moneda
UNION ALL
SELECT 'recaudos.estado_transaccion', estado_transaccion, COUNT(*) FROM workspace.default.bronze_recaudos WHERE _fecha_corte = DATE'2026-08-31' GROUP BY estado_transaccion
UNION ALL
SELECT 'siniestros.estado', estado, COUNT(*) FROM workspace.default.bronze_siniestros WHERE _fecha_corte = DATE'2026-08-31' GROUP BY estado
UNION ALL
SELECT 'movimientos.entidad', entidad, COUNT(*) FROM workspace.default.bronze_movimientos WHERE _fecha_corte = DATE'2026-08-31' GROUP BY entidad
ORDER BY columna, filas DESC;

-- 5. Range and negative amounts
SELECT columna, COUNT(valor) AS con_valor, SUM(int(valor < 0)) AS negativos, MIN(valor) AS minimo, MAX(valor) AS maximo
FROM (
  SELECT 'polizas.prima' AS columna, try_cast(prima AS DECIMAL(18,2)) AS valor FROM workspace.default.bronze_polizas WHERE _fecha_corte = DATE'2026-08-31'
  UNION ALL
  SELECT 'recaudos.valor', try_cast(valor AS DECIMAL(18,2)) FROM workspace.default.bronze_recaudos WHERE _fecha_corte = DATE'2026-08-31'
  UNION ALL
  SELECT 'siniestros.valor_pagado', try_cast(valor_pagado AS DECIMAL(18,2)) FROM workspace.default.bronze_siniestros WHERE _fecha_corte = DATE'2026-08-31'
  UNION ALL
  SELECT 'siniestros.valor_reserva', try_cast(valor_reserva AS DECIMAL(18,2)) FROM workspace.default.bronze_siniestros WHERE _fecha_corte = DATE'2026-08-31'
)
GROUP BY columna
ORDER BY columna;

-- 6. Can CANCELACION events tell when a policy was cancelled? Compare them with the policy status
SELECT p.estado AS estado_poliza,
       get_json_object(m.payload, '$.estado_destino') AS estado_destino,
       COUNT(DISTINCT m.evento_id) AS eventos,
       COUNT(DISTINCT p.poliza_id) AS polizas
FROM workspace.default.bronze_movimientos m
LEFT JOIN workspace.default.bronze_polizas p
  ON upper(trim(p.poliza_id)) = upper(trim(m.id_entidad)) AND p._fecha_corte = m._fecha_corte
WHERE m._fecha_corte = DATE'2026-08-31' AND m.tipo_evento = 'CANCELACION'
GROUP BY ALL
ORDER BY eventos DESC;
