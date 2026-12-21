-- Estimated cost per run. Needs access to the system.billing schema (granted by an account admin).

-- 1. DBUs and list-price cost of each job run, next to its result and volume
WITH consumo AS (
  SELECT u.usage_metadata.job_run_id AS run_id,
         SUM(u.usage_quantity) AS dbu,
         SUM(u.usage_quantity * p.pricing.default) AS costo_lista_usd
  FROM system.billing.usage u
  LEFT JOIN system.billing.list_prices p
    ON p.sku_name = u.sku_name
   AND p.cloud = u.cloud
   AND p.currency_code = 'USD'
   AND u.usage_start_time >= p.price_start_time
   AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
  WHERE u.usage_unit = 'DBU'
    AND u.usage_metadata.job_run_id IS NOT NULL
  GROUP BY u.usage_metadata.job_run_id
)
SELECT c.run_id, c.fecha_corte, c.estado, c.duracion_seg, c.filas_bronze,
       ROUND(k.dbu, 4) AS dbu, ROUND(k.costo_lista_usd, 4) AS costo_lista_usd
FROM workspace.default.ctl_ejecuciones c
LEFT JOIN consumo k ON k.run_id = c.run_id
ORDER BY c.ts_inicio DESC;

-- 2. Without access to system.billing: duration and rows per second as a consumption proxy
SELECT run_id, fecha_corte, estado, duracion_seg, filas_bronze,
       ROUND(filas_bronze / NULLIF(duracion_seg, 0), 1) AS filas_por_segundo
FROM workspace.default.ctl_ejecuciones
ORDER BY ts_inicio DESC;
