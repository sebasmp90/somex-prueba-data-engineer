/* =====================================================================
   A3. Clientes activos con ventas en los últimos 12 meses pero SIN
       ventas en los últimos 90 días (respecto a la fecha máxima de Ventas)
   Motor objetivo: Microsoft Fabric Warehouse / SQL endpoint (T-SQL)

   Definiciones explícitas (supuestos)
   - Fecha de referencia  = MAX(Fecha) de Ventas, NO GETDATE(): así el
     resultado es reproducible y no depende del día en que se ejecute.
     GETDATE() solo se usa como protección para descartar fechas futuras
     erróneas; si no existen, no cambia el resultado.
   - "Últimos 12 meses"   = Fecha >  DATEADD(MONTH, -12, FechaRef)
                            y Fecha <= FechaRef
   - "Últimos 90 días"    = Fecha >  DATEADD(DAY,  -90, FechaRef)
                            y Fecha <= FechaRef
   - Cliente activo       = Clientes.Estado = 'Activo' (normalizado con
                            UPPER/TRIM porque el maestro puede venir sucio).
   - Venta                = línea con kilos o valor positivos. Las
                            devoluciones y notas crédito (en negativo, ver
                            supuesto S5) no cuentan como compra, pero sí
                            restan en los totales informativos.
   - Se deduplica Ventas con la regla de A2 (no cambia la última fecha
     pero sí los totales informativos de 12 meses).
   - Ventas con IdCliente inexistente en el maestro no aplican: la regla
     pide clientes ACTIVOS, que por definición están en el maestro.
   ===================================================================== */

WITH ref AS (
    SELECT MAX(Fecha) AS FechaRef
    FROM   dbo.Ventas
    -- Protección: una sola fecha futura errónea (p. ej. 2099) desplazaría la
    -- referencia. Sobre Silver ya validada este filtro sobra (regla FECHA_FUTURA).
    WHERE  Fecha <= CAST(GETDATE() AS DATE)
),
ventas_dedup AS (
    SELECT  v.Fecha, v.IdCliente, v.CantidadKg, v.ValorSubtotal,
            ROW_NUMBER() OVER (
                PARTITION BY v.Fecha, v.IdCliente, v.IdProducto, v.IdZona,
                             v.CantidadKg, v.ValorSubtotal, v.CostoVariable
                ORDER BY (SELECT NULL)) AS rn
    FROM    dbo.Ventas AS v
),
ventas_12m AS (                                   -- un registro por cliente
    SELECT  vd.IdCliente,
            MAX(CASE WHEN vd.CantidadKg > 0 OR vd.ValorSubtotal > 0
                     THEN vd.Fecha END)                   AS FechaUltimaVenta,
            COUNT(CASE WHEN vd.CantidadKg > 0 OR vd.ValorSubtotal > 0
                       THEN 1 END)                        AS Transacciones12M,
            SUM(vd.CantidadKg)     AS Kg12M,
            SUM(vd.ValorSubtotal)  AS Valor12M
    FROM    ventas_dedup AS vd
    CROSS JOIN ref AS r
    WHERE   vd.rn = 1
      AND   vd.Fecha >  DATEADD(MONTH, -12, r.FechaRef)
      AND   vd.Fecha <= r.FechaRef
    GROUP BY vd.IdCliente
)
SELECT  c.IdCliente,
        c.NombreCliente,
        COALESCE(c.Segmento,  'SIN SEGMENTO')         AS Segmento,
        COALESCE(c.Municipio, 'SIN MUNICIPIO')        AS Municipio,
        c.Departamento,
        v.FechaUltimaVenta,
        DATEDIFF(DAY, v.FechaUltimaVenta, r.FechaRef) AS DiasSinVenta,
        v.Transacciones12M,
        v.Kg12M,
        v.Valor12M,
        r.FechaRef                                    AS FechaReferencia
FROM    ventas_12m AS v
JOIN    dbo.Clientes AS c
        ON c.IdCliente = v.IdCliente
CROSS JOIN ref AS r
WHERE   UPPER(LTRIM(RTRIM(c.Estado))) = 'ACTIVO'
  -- Su última venta de los 12 meses quedó por fuera de la ventana de 90 días
  AND   v.FechaUltimaVenta <= DATEADD(DAY, -90, r.FechaRef)
ORDER BY v.Valor12M DESC;          -- primero los clientes de mayor valor en riesgo

/* Alternativa equivalente con NOT EXISTS (más legible para algunos equipos):
   ... WHERE EXISTS (venta en 12 meses)
         AND NOT EXISTS (venta en 90 días)
   Se prefirió la agregación porque recorre Ventas una sola vez y además
   entrega métricas útiles para priorizar la gestión comercial. */
