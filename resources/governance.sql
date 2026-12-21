-- Unity Catalog governance for workspace.default.
-- Run once in the SQL editor after the first successful job run. Re-running it is safe.
-- It asks for one parameter: correo, one reviewer's e-mail (section 5).
-- Invite them to the workspace first.

-- 1. Documentation: what each object is and who owns it ---------------------------------
COMMENT ON TABLE workspace.default.bronze_clientes IS 'Bronze: copia fiel del CSV de clientes, como texto, con metadatos de ingesta. Contiene datos personales.';
COMMENT ON TABLE workspace.default.bronze_polizas IS 'Bronze: copia fiel del CSV de pólizas, como texto, con metadatos de ingesta.';
COMMENT ON TABLE workspace.default.bronze_recaudos IS 'Bronze: copia fiel del CSV de recaudos, como texto, con metadatos de ingesta.';
COMMENT ON TABLE workspace.default.bronze_siniestros IS 'Bronze: copia fiel del CSV de siniestros, como texto, con metadatos de ingesta.';
COMMENT ON TABLE workspace.default.bronze_movimientos IS 'Bronze: copia fiel del CSV de eventos, como texto, con metadatos de ingesta.';
COMMENT ON TABLE workspace.default.silver_clientes IS 'Silver: estado actual de cada cliente, tipado y validado. Clave: cliente_id. Contiene datos personales: consumir vw_clientes_enmascarado.';
COMMENT ON TABLE workspace.default.silver_polizas IS 'Silver: estado actual de cada póliza. Clave: poliza_id. Vigencia [inicio, fin).';
COMMENT ON TABLE workspace.default.silver_recaudos IS 'Silver: transacciones de pago válidas. Clave: recaudo_id.';
COMMENT ON TABLE workspace.default.silver_siniestros IS 'Silver: estado actual de cada siniestro. Clave: siniestro_id.';
COMMENT ON TABLE workspace.default.silver_movimientos IS 'Silver: eventos válidos con el payload extraído. Clave: evento_id.';
COMMENT ON TABLE workspace.default.silver_cuarentena IS 'Registros rechazados con reglas incumplidas, registro original, fecha de corte y ejecución. Contiene datos personales: consumir vw_cuarentena.';
COMMENT ON TABLE workspace.default.gold_poliza_360 IS 'Gold: una fila por póliza válida con cliente, estado a la fecha de corte, primas, recaudo, siniestros y última actividad.';
COMMENT ON TABLE workspace.default.gold_siniestralidad_mensual IS 'Gold: una fila por mes, producto y sucursal. Razón = costo incurrido (pagado + reserva) / prima devengada.';
COMMENT ON TABLE workspace.default.gold_calidad_pipeline IS 'Gold: resultados de calidad, esquema y reconciliación por ejecución, dataset y regla.';
COMMENT ON TABLE workspace.default.ctl_ejecuciones IS 'Control: una fila por ejecución con estado, duración, volúmenes, rechazos y SLA.';

ALTER TABLE workspace.default.gold_poliza_360 ALTER COLUMN estado_calculado COMMENT 'Estado a la fecha de corte calculado con la vigencia; próxima a vencer = vence en 30 días o menos';
ALTER TABLE workspace.default.gold_poliza_360 ALTER COLUMN prima_pendiente COMMENT 'max(prima emitida - recaudo aplicado, 0), por póliza';
ALTER TABLE workspace.default.gold_poliza_360 ALTER COLUMN recaudo_excedente COMMENT 'max(recaudo aplicado - prima emitida, 0), por póliza';
ALTER TABLE workspace.default.gold_siniestralidad_mensual ALTER COLUMN prima_devengada COMMENT 'Prima proporcional a los días cubiertos en el mes, hasta la fecha de corte';
ALTER TABLE workspace.default.gold_siniestralidad_mensual ALTER COLUMN razon_siniestralidad_en_vigencia COMMENT 'Igual que razon_siniestralidad, solo con siniestros ocurridos dentro de la vigencia';

-- 2. Classification: tags for discovery and future attribute-based policies --------------
ALTER TABLE workspace.default.gold_poliza_360 SET TAGS ('dominio' = 'seguros', 'capa' = 'gold', 'owner' = 'equipo-datos', 'certificado' = 'si');
ALTER TABLE workspace.default.gold_siniestralidad_mensual SET TAGS ('dominio' = 'seguros', 'capa' = 'gold', 'owner' = 'equipo-datos', 'certificado' = 'si');
ALTER TABLE workspace.default.silver_clientes SET TAGS ('dominio' = 'seguros', 'capa' = 'silver', 'contiene_pii' = 'si');
ALTER TABLE workspace.default.bronze_clientes SET TAGS ('dominio' = 'seguros', 'capa' = 'bronze', 'contiene_pii' = 'si');
ALTER TABLE workspace.default.silver_cuarentena SET TAGS ('dominio' = 'seguros', 'capa' = 'silver', 'contiene_pii' = 'si');

ALTER TABLE workspace.default.silver_clientes ALTER COLUMN numero_documento SET TAGS ('clasificacion' = 'pii');
ALTER TABLE workspace.default.silver_clientes ALTER COLUMN fecha_nacimiento SET TAGS ('clasificacion' = 'pii');
ALTER TABLE workspace.default.silver_clientes ALTER COLUMN correo SET TAGS ('clasificacion' = 'pii');
ALTER TABLE workspace.default.silver_clientes ALTER COLUMN telefono SET TAGS ('clasificacion' = 'pii');
ALTER TABLE workspace.default.silver_recaudos ALTER COLUMN referencia_bancaria SET TAGS ('clasificacion' = 'confidencial');
ALTER TABLE workspace.default.silver_cuarentena ALTER COLUMN registro_original SET TAGS ('clasificacion' = 'pii');

-- 3. Masking: only members of lectores_pii see the real value ----------------------------
CREATE OR REPLACE FUNCTION workspace.default.fn_enmascarar(valor STRING, visibles INT)
RETURNS STRING
COMMENT 'Deja visibles los últimos caracteres salvo para el grupo lectores_pii'
RETURN CASE
  WHEN valor IS NULL THEN NULL
  WHEN is_account_group_member('lectores_pii') THEN valor
  ELSE concat(repeat('*', greatest(length(valor) - visibles, 0)), right(valor, visibles))
END;

CREATE OR REPLACE FUNCTION workspace.default.fn_enmascarar_correo(valor STRING)
RETURNS STRING
COMMENT 'Oculta el usuario del correo y deja el dominio, salvo para el grupo lectores_pii'
RETURN CASE
  WHEN is_account_group_member('lectores_pii') THEN valor
  ELSE regexp_replace(valor, '^[^@]+', '****')
END;

CREATE OR REPLACE VIEW workspace.default.vw_clientes_enmascarado
COMMENT 'Clientes para consumo analítico: datos personales enmascarados'
AS SELECT
  cliente_id,
  tipo_documento,
  workspace.default.fn_enmascarar(numero_documento, 3) AS numero_documento,
  year(fecha_nacimiento) AS anio_nacimiento,
  workspace.default.fn_enmascarar_correo(correo) AS correo,
  workspace.default.fn_enmascarar(telefono, 4) AS telefono,
  ciudad,
  segmento,
  fecha_actualizacion,
  _advertencias,
  _fecha_corte,
  _run_id
FROM workspace.default.silver_clientes;

CREATE OR REPLACE VIEW workspace.default.vw_cuarentena
COMMENT 'Cuarentena para revisión: el registro original de clientes queda restringido'
AS SELECT
  dataset,
  clave,
  reglas_incumplidas,
  CASE
    WHEN dataset <> 'clientes' OR is_account_group_member('lectores_pii') THEN registro_original
    ELSE '[restringido: contiene datos personales]'
  END AS registro_original,
  pipeline,
  _ts_cuarentena,
  _run_id,
  _fecha_corte,
  _archivo_origen
FROM workspace.default.silver_cuarentena;

-- 4. Retention: how long Delta keeps old versions for time travel and audit --------------
ALTER TABLE workspace.default.gold_poliza_360 SET TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 90 days',
  'delta.deletedFileRetentionDuration' = 'interval 30 days'
);
ALTER TABLE workspace.default.gold_siniestralidad_mensual SET TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 90 days',
  'delta.deletedFileRetentionDuration' = 'interval 30 days'
);

-- 5. Least privilege for the reviewers: read-only access -----------------------------------
-- Accepted exceptions, valid only for this test:
--   * READ VOLUME also exposes landing/.../clientes.csv unmasked. The reviewers supplied that file
--     and must be able to check the volume.
--   * The recaudos tables and vw_cuarentena show referencia_bancaria, tagged as confidential.
-- In production the landing files go to a restricted volume and that column gets a column mask.
-- Write one e-mail in the correo parameter and run this section once per reviewer. Never commit it.
-- GRANT does not take a parameter as the user, so each statement is built as text.
DECLARE OR REPLACE VARIABLE evaluador STRING;
SET VAR evaluador = (
  SELECT CASE
    WHEN texto RLIKE '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+$' THEN concat('`', texto, '`')
    ELSE raise_error('Escriba un solo correo valido en el parametro correo')
  END
  FROM (SELECT trim(:correo) AS texto)
);
EXECUTE IMMEDIATE 'GRANT USE CATALOG ON CATALOG workspace TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT USE SCHEMA ON SCHEMA workspace.default TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT READ VOLUME ON VOLUME workspace.default.volume1 TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT EXECUTE ON FUNCTION workspace.default.fn_enmascarar TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT EXECUTE ON FUNCTION workspace.default.fn_enmascarar_correo TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.bronze_polizas TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.bronze_recaudos TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.bronze_siniestros TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.bronze_movimientos TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.silver_polizas TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.silver_recaudos TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.silver_siniestros TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.silver_movimientos TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.gold_poliza_360 TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.gold_siniestralidad_mensual TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.gold_calidad_pipeline TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON TABLE workspace.default.ctl_ejecuciones TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON VIEW workspace.default.vw_clientes_enmascarado TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON VIEW workspace.default.vw_cuarentena TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON VIEW workspace.default.vw_prima_mensual TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON VIEW workspace.default.vw_discrepancias TO ' || evaluador;
EXECUTE IMMEDIATE 'GRANT SELECT ON VIEW workspace.default.vw_ultima_ejecucion_exitosa TO ' || evaluador;
-- Not granted on purpose: bronze_clientes, silver_clientes and silver_cuarentena (customers' personal data).
-- Workspace objects are shared from the UI: job (Can View), Git folder (Can Read), SQL warehouse (Can Use).

-- 6. Verification --------------------------------------------------------------------------
SHOW GRANTS ON SCHEMA workspace.default;
SELECT table_name, comment FROM workspace.information_schema.tables
WHERE table_schema = 'default' ORDER BY table_name;
SELECT table_name, column_name, tag_name, tag_value FROM workspace.information_schema.column_tags
WHERE schema_name = 'default' ORDER BY table_name, column_name;
