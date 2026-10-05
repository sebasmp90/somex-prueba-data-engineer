/* =====================================================================
   A1. Consulta comercial: Ventas vs. Presupuesto por Año-Mes-Zona-Producto
   Motor objetivo: Microsoft Fabric Warehouse / SQL endpoint (T-SQL)
   Autor: Sebastián Muñoz Palacio

   Decisiones clave
   1. Cada lado se agrega a la MISMA granularidad (Año, Mes, IdZona,
      IdProducto) ANTES de cruzarlos. Así una fila de presupuesto se cruza
      con una sola fila de ventas agregada y no se repite por cada
      transacción (evita inflar el presupuesto).
   2. FULL OUTER JOIN: se conservan combinaciones con presupuesto y sin
      ventas (cumplimiento 0 %) y con ventas sin presupuesto (cumplimiento
      NULL, "sin meta"), en lugar de perder información con un INNER JOIN.
   3. Divisiones protegidas con NULLIF(denominador, 0): si no hay
      denominador el resultado es NULL (no se puede calcular), no 0 ni error.
   4. Deduplicación previa de Ventas con la regla de A2 (duplicado exacto).
      Si la consulta se ejecuta sobre Silver ya depurada, el CTE
      ventas_dedup es redundante pero inocuo.
   5. Las descripciones (Zona, Producto) se toman con LEFT JOIN a los
      maestros: una venta histórica cuyo producto ya no existe en el
      maestro NO se pierde; se etiqueta como 'NO ENCONTRADO EN MAESTRO'.
      Supuesto: los maestros tienen UNA fila por IdZona / IdProducto (lo
      garantiza la regla bloqueante D1-2). Si un maestro guardara la
      historia de nombres, este LEFT JOIN duplicaría ventas y presupuesto;
      esa historia se maneja en Gold con dim_zona SCD2.
   ===================================================================== */

WITH ventas_dedup AS (
    SELECT  v.*,
            ROW_NUMBER() OVER (
                PARTITION BY v.Fecha, v.IdCliente, v.IdProducto, v.IdZona,
                             v.CantidadKg, v.ValorSubtotal, v.CostoVariable
                ORDER BY (SELECT NULL)          -- filas idénticas: cualquiera sirve
            ) AS rn
    FROM    dbo.Ventas AS v
    WHERE   v.Fecha IS NOT NULL               -- sin fecha no hay periodo al cual asignar
),
ventas_mes AS (                               -- grano: Año-Mes-Zona-Producto
    SELECT  YEAR(Fecha)                AS Anio,
            MONTH(Fecha)               AS Mes,
            IdZona,
            IdProducto,
            SUM(CantidadKg)            AS KgVendidos,
            SUM(ValorSubtotal)         AS ValorVentas,
            SUM(CostoVariable)         AS CostoVariableTotal
    FROM    ventas_dedup
    WHERE   rn = 1
    GROUP BY YEAR(Fecha), MONTH(Fecha), IdZona, IdProducto
),
presupuesto_mes AS (                          -- mismo grano: una fila por llave (cruce 1:1).
    SELECT  [Año]                      AS Anio,  -- La UNICIDAD la garantiza la regla D1-9,
                                                 -- que bloquea la carga si hay llaves repetidas
            Mes,
            IdZona,
            IdProducto,
            SUM(PresupuestoKg)         AS PresupuestoKg,
            SUM(PresupuestoValor)      AS PresupuestoValor
    FROM    dbo.Presupuesto
    GROUP BY [Año], Mes, IdZona, IdProducto
),
base AS (
    SELECT  COALESCE(v.Anio, p.Anio)             AS Anio,
            COALESCE(v.Mes, p.Mes)               AS Mes,
            COALESCE(v.IdZona, p.IdZona)         AS IdZona,
            COALESCE(v.IdProducto, p.IdProducto) AS IdProducto,
            COALESCE(v.KgVendidos, 0)            AS KgVendidos,
            COALESCE(v.ValorVentas, 0)           AS ValorVentas,
            COALESCE(v.CostoVariableTotal, 0)    AS CostoVariableTotal,
            p.PresupuestoKg,
            p.PresupuestoValor
    FROM    ventas_mes AS v
    FULL OUTER JOIN presupuesto_mes AS p
           ON  p.Anio       = v.Anio
           AND p.Mes        = v.Mes
           AND p.IdZona     = v.IdZona
           AND p.IdProducto = v.IdProducto
)
SELECT  b.Anio,
        b.Mes,
        b.Anio * 100 + b.Mes                                    AS AnioMes,
        b.IdZona,
        COALESCE(z.Zona, 'NO ENCONTRADO EN MAESTRO')            AS Zona,
        b.IdProducto,
        COALESCE(pr.Producto, 'NO ENCONTRADO EN MAESTRO')       AS Producto,
        b.KgVendidos,
        b.ValorVentas,
        b.CostoVariableTotal,
        b.ValorVentas - b.CostoVariableTotal                    AS MargenValor,
        CAST((b.ValorVentas - b.CostoVariableTotal)
             / NULLIF(b.ValorVentas, 0) AS DECIMAL(18, 4))      AS MargenPct,
        b.PresupuestoKg,
        b.PresupuestoValor,
        CAST(b.KgVendidos  / NULLIF(b.PresupuestoKg, 0)
             AS DECIMAL(18, 4))                                 AS CumplimientoKgPct,
        CAST(b.ValorVentas / NULLIF(b.PresupuestoValor, 0)
             AS DECIMAL(18, 4))                                 AS CumplimientoValorPct
FROM    base AS b
LEFT JOIN dbo.Zonas     AS z  ON z.IdZona      = b.IdZona
LEFT JOIN dbo.Productos AS pr ON pr.IdProducto = b.IdProducto
ORDER BY b.Anio, b.Mes, b.IdZona, b.IdProducto;

/* Notas
   - Los porcentajes se entregan como fracción (0.9530 = 95.30 %); el
     formato de porcentaje se aplica en Power BI.
   - Si CantidadKg/ValorSubtotal fueran enteros en el origen, convertir a
     DECIMAL antes de dividir para evitar división entera.
   - Zonas es SCD tipo 1 en esta consulta (nombre vigente). En el modelo
     dimensional (B1) se maneja la historia con SCD tipo 2.
   - Fabric usa por defecto una intercalación sensible a mayúsculas
     (Latin1_General_100_BIN2_UTF8). Lo ideal es ejecutar sobre Silver,
     donde las llaves ya están estandarizadas (TRIM/UPPER). Sobre datos
     crudos, normalizar las llaves en los JOIN.
   - Control de cuadre sugerido: SUM(ValorVentas) de esta consulta debe ser
     igual al total de Ventas deduplicado del mismo periodo; si es mayor,
     el cruce está duplicando filas. */
