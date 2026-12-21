-- Answers to the business questions (section 4.1) and lineage evidence.
-- Run in the SQL editor of the workspace.

-- 1a. Totals: policies in force, expired, cancelled or about to expire at the cutoff date
SELECT fecha_corte, estado_calculado, COUNT(*) AS polizas, SUM(prima_emitida) AS prima_emitida
FROM workspace.default.gold_poliza_360
GROUP BY fecha_corte, estado_calculado
ORDER BY polizas DESC;

-- 1b. Which policies: detail with the days left at the cutoff date
SELECT poliza_id, producto, sucursal, estado_calculado, fecha_inicio_vigencia, fecha_fin_vigencia,
       datediff(fecha_fin_vigencia, fecha_corte) AS dias_para_vencer, prima_emitida
FROM workspace.default.gold_poliza_360
WHERE estado_calculado = 'Proxima a vencer'  -- or 'Vigente', 'Vencida', 'Cancelada'
ORDER BY fecha_fin_vigencia, poliza_id;

-- 2. Issued, collected and pending premium by product, branch and month the policy starts
SELECT mes_inicio_vigencia, producto, sucursal, polizas, prima_emitida, prima_recaudada,
       prima_pendiente, recaudo_excedente
FROM workspace.default.vw_prima_mensual
ORDER BY mes_inicio_vigencia DESC, producto, sucursal;

-- 3. Incurred cost and monthly loss ratio
SELECT mes,
       SUM(polizas_expuestas) AS polizas_expuestas,
       SUM(siniestros) AS siniestros,
       SUM(prima_devengada) AS prima_devengada,
       SUM(costo_incurrido) AS costo_incurrido,
       ROUND(SUM(costo_incurrido) / SUM(prima_devengada), 4) AS razon_siniestralidad,
       ROUND(SUM(costo_incurrido_en_vigencia) / SUM(prima_devengada), 4) AS razon_en_vigencia
FROM workspace.default.gold_siniestralidad_mensual
GROUP BY mes
ORDER BY mes DESC;

-- 4a. Totals: payments without a policy, claims without a valid policy, and payments, claims or
--     policy events outside coverage (events have no amount)
SELECT tipo, dataset, COUNT(*) AS registros, SUM(valor) AS valor
FROM workspace.default.vw_discrepancias
GROUP BY tipo, dataset
ORDER BY tipo, dataset;

-- 4b. Which policies: one row per policy and type of discrepancy
SELECT poliza_id, tipo, dataset, COUNT(*) AS registros, SUM(valor) AS valor,
       MIN(fecha) AS primera_fecha, MAX(fecha) AS ultima_fecha
FROM workspace.default.vw_discrepancias
GROUP BY poliza_id, tipo, dataset
ORDER BY registros DESC, poliza_id, tipo;

-- 5a. Quality rules broken in the last successful run
SELECT q.dataset, q.regla, q.severidad, q.incumplimientos, q.porcentaje
FROM workspace.default.gold_calidad_pipeline q
JOIN workspace.default.vw_ultima_ejecucion_exitosa u ON q.run_id = u.run_id
WHERE q.tipo = 'CALIDAD' AND q.incumplimientos > 0
ORDER BY q.dataset, q.severidad, q.regla;

-- 5b. Totals: records in quarantine and why
SELECT dataset, reglas_incumplidas, COUNT(*) AS registros
FROM workspace.default.vw_cuarentena
GROUP BY dataset, reglas_incumplidas
ORDER BY dataset, registros DESC;

-- 5c. Which records: detail with the original values (customers' personal data stays hidden)
SELECT dataset, clave, reglas_incumplidas, registro_original, _fecha_corte, _archivo_origen, _run_id
FROM workspace.default.vw_cuarentena
ORDER BY dataset, clave;

-- 6. Last successful run and what it processed
SELECT * FROM workspace.default.vw_ultima_ejecucion_exitosa;

-- Lineage of one policy: Gold -> Silver -> Bronze -> source file -> run
SELECT g.poliza_id,
       g.run_id AS ejecucion_gold,
       s._fecha_corte,
       s._hash_fila,
       b._archivo_origen,
       b._ts_ingesta,
       b._run_id AS ejecucion_ingesta,
       c.estado AS estado_ejecucion_ingesta,
       c.ts_fin AS fin_ejecucion_ingesta
FROM workspace.default.gold_poliza_360 g
JOIN workspace.default.silver_polizas s ON s.poliza_id = g.poliza_id
JOIN workspace.default.bronze_polizas b
  ON b._hash_fila = s._hash_fila AND b._fecha_corte = s._fecha_corte
LEFT JOIN workspace.default.ctl_ejecuciones c ON c.run_id = b._run_id
WHERE g.poliza_id = 'POL0000001';

-- Lineage of a rejected record: why it was quarantined and where it came from
SELECT dataset, clave, reglas_incumplidas, _archivo_origen, _run_id, _fecha_corte
FROM workspace.default.vw_cuarentena
WHERE clave = 'POL9999998';

-- Every version written to a Gold table (audit and rollback with RESTORE)
DESCRIBE HISTORY workspace.default.gold_poliza_360;
