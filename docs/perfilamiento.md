# Perfilamiento de las fuentes

Perfil de los cinco archivos entregados, corte 2026-08-31. Se calculó sobre Bronze, donde cada valor
conserva el texto original. Se puede repetir con
[resources/queries/perfilamiento.sql](../resources/queries/perfilamiento.sql).

## 1. Formato de los archivos

- CSV separados por `;`, en UTF-8 y con encabezado.
- El `payload` de movimientos es un JSON con comillas internas duplicadas. Por eso la lectura define el
  carácter de escape `"`; sin él, las columnas se correrían.

## 2. Volumen y claves

| Dataset | Filas | Claves distintas | Duplicados exactos | Duplicados con otro identificador |
|---|---:|---:|---:|---:|
| clientes | 502 | 501 | 1 | 1 |
| polizas | 1.502 | 1.501 | 1 | 1 |
| recaudos | 5.002 | 5.001 | 1 | 1 |
| siniestros | 2.502 | 2.501 | 1 | 1 |
| movimientos | 8.002 | 8.001 | 1 | 1 |

El volumen es mucho menor que el orientativo del enunciado (hasta 3 millones de eventos), así que el
rendimiento con datos reales no se ha probado.

## 3. Fechas

Hay tres formatos mezclados dentro de las mismas columnas: `yyyy-MM-dd`, que es el más común,
`yyyy/MM/dd` y `dd/MM/yyyy`. Solo `fecha_ingesta` usa siempre `yyyy-MM-dd`.

**¿`05/12/2025` es 5 de diciembre o 12 de mayo?** De 786 fechas con ese patrón, 506 tienen un primer
número mayor a 12 y ninguna tiene un segundo número mayor a 12. Por eso se leen como día/mes. Las otras
280 son ambiguas por sí solas: se asume que siguen el mismo formato.

## 4. Hallazgos y tratamiento

| Hallazgo | Filas | Tratamiento |
|---|---:|---|
| Pólizas sin producto | 5 | Cuarentena: dato obligatorio |
| Recaudos sin fecha de pago | 6 | Cuarentena: dato obligatorio |
| Movimientos sin fecha de evento | 8 | Cuarentena: dato obligatorio |
| Pólizas con fin de vigencia anterior o igual al inicio | 5 | Cuarentena |
| Montos negativos: 5 primas, 8 recaudos y 6 pagos de siniestros | 19 | Cuarentena: posible devolución, por confirmar |
| Recaudos con póliza inexistente | 12 | Cuarentena |
| Siniestros con póliza inexistente | 10 | Cuarentena |
| Movimientos con entidad inexistente | 20 | Cuarentena |
| Pólizas con cliente inexistente | 8 | Advertencia: la prima es real |
| Clientes sin documento | 6 | Advertencia |
| Clientes que comparten documento | 4 | Advertencia |
| Siniestros sin estado | 5 | Advertencia |
| Siniestros avisados antes de ocurrir | 5 | Advertencia |
| Siniestros con aviso posterior al corte | 24 | Advertencia |
| Movimientos recibidos más de 45 días después | 5 | Advertencia |
| Movimientos con fecha posterior a su ingesta | 3 | Advertencia |
| Recaudos fuera de la vigencia de la póliza | 2.426 (48,5 %) | Advertencia |
| Siniestros fuera de la vigencia de la póliza | 1.984 (79,3 %) | Advertencia |
| Eventos de póliza fuera de la vigencia | 2.306 (78,5 %) | Advertencia |

Los porcentajes se calculan sobre las filas recibidas. Un registro puede incumplir más de una regla.
En los eventos fuera de vigencia, el porcentaje es sobre los 2.939 eventos con `entidad = POLIZA`. Los de
pólizas en cuarentena no se comparan, porque su vigencia no es confiable.

El enunciado menciona actualizaciones con la misma marca temporal. En estos archivos no hay dos versiones
distintas de una misma clave, así que el caso no se presenta. El desempate existe y está cubierto por una
prueba (`test_deduplicate.py`).

## 5. Riesgos que deja el perfil

1. **Vigencias:** casi la mitad de los recaudos y cuatro de cada cinco siniestros y eventos de póliza caen
   fuera de la vigencia. Una creación antes del inicio o una renovación al final pueden ser normales.
   Es demasiado para tratarlo como errores aislados. Hay que confirmar con negocio si faltan renovaciones,
   si las fechas están mal o si es un efecto de los datos de prueba.
2. **Estado de la póliza:** el estado de la fuente no siempre coincide con las fechas. Por eso Gold publica el
   estado de la fuente y el calculado.
3. **Cancelaciones:** hay 289 pólizas canceladas y ninguna columna dice cuándo se cancelaron.
   Se evaluó usar los 718 eventos `CANCELACION`, pero no son confiables: solo 107 de las 289 pólizas
   canceladas tienen uno, otras 454 pólizas lo tienen sin estar canceladas, y solo 156 eventos llevan a
   `Cancelado` (los demás dicen `Vigente`, `Aplicado` o `Cerrado`). Por eso no se usan para cortar la vigencia.
4. **Montos negativos:** no hay una marca que indique si son devoluciones o errores.
