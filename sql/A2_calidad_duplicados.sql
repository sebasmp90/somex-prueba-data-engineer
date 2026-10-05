/* =====================================================================
   A2. Calidad: identificación de posibles duplicados en Ventas
   Motor objetivo: Microsoft Fabric Warehouse / SQL endpoint (T-SQL)

   Contexto: la tabla Ventas NO trae un identificador de transacción
   (número de factura / línea). Por eso se distinguen dos tipos:

   Tipo EXACTO (alta confianza)
     Todos los campos de negocio son iguales:
     Fecha, IdCliente, IdProducto, IdZona, CantidadKg, ValorSubtotal,
     CostoVariable.
     Causa típica: el mismo archivo/extracción cargado dos veces o un
     reproceso sin MERGE.  -> Se conserva 1 registro, el resto se descarta.

   Tipo PROBABLE (requiere revisión)
     Misma llave de negocio (Fecha, IdCliente, IdProducto, IdZona) pero
     medidas distintas. Puede ser (a) una corrección/re-emisión del ERP o
     (b) dos ventas legítimas el mismo día.  -> No se elimina
     automáticamente: se marca y se valida contra el ERP.

   Regla de conservación (cuál registro se queda)
     - Se conserva el registro de la carga MÁS RECIENTE (_fecha_carga DESC),
       porque refleja el último estado conocido del ERP.
     - Desempate determinístico por _archivo_origen / _fila_origen para que
       el resultado sea siempre el mismo al re-ejecutar (idempotencia).
     Las columnas _fecha_carga, _archivo_origen e _fila_origen son metadatos
     técnicos que agrega la ingesta en Bronze (ver Sección B/C). Por eso la
     consulta 2 corre sobre Bronze (lh_bronze.dbo.erp_ventas). Sobre una
     tabla sin esos metadatos se reemplaza el ORDER BY por (SELECT NULL):
     en duplicados exactos da igual cuál se conserve porque son idénticos.

   Recomendación: solicitar al dueño del ERP el número de documento y
   línea (p. ej. NumeroFactura + Linea). Con esa llave natural el
   duplicado deja de ser una inferencia y pasa a ser una regla exacta.
   ===================================================================== */

/* ---------- 1. Resumen: grupos de duplicados exactos ---------- */
SELECT  Fecha, IdCliente, IdProducto, IdZona,
        CantidadKg, ValorSubtotal, CostoVariable,
        COUNT(*)                         AS Ocurrencias,
        COUNT(*) - 1                     AS RegistrosSobrantes,
        (COUNT(*) - 1) * ValorSubtotal   AS ValorInflado
FROM    dbo.Ventas
GROUP BY Fecha, IdCliente, IdProducto, IdZona,
         CantidadKg, ValorSubtotal, CostoVariable
HAVING  COUNT(*) > 1
ORDER BY ValorInflado DESC;


/* ---------- 2. Marcado registro a registro + regla de conservación (sobre Bronze) ----------
   En Bronze todo es texto: '100' y '100.0' no se verían iguales. Por eso se
   tipan las medidas, la fecha y las claves ANTES de comparar, con los mismos
   formatos de fecha del notebook de C1. dd/MM/yyyy y yyyyMMdd se convierten
   con estilo explícito (TRY_CONVERT 103 / 112): un TRY_CAST de '05/08/2026'
   dependería del idioma de la sesión y podría leerlo como 8 de mayo. El
   formato ISO (con o sin hora, con 'T' o fracción de segundo) se lee como
   DATETIME2, que no depende del idioma y rechaza texto sobrante.
   Las filas cuya fecha o medidas no se pueden tipar NO entran al marcado:
   quedarían en NULL y dos fechas inválidas distintas parecerían iguales.
   Se listan aparte como NO_EVALUABLE (en Silver son rechazos ESTRUCTURAL). */
WITH tipado AS (
    SELECT  b._fecha_carga, b._archivo_origen, b._fila_origen,
            CASE WHEN SUBSTRING(TRIM(b.Fecha), 3, 1) = '/'           -- dd/MM/yyyy
                      THEN TRY_CONVERT(DATE, TRIM(b.Fecha), 103)
                 WHEN SUBSTRING(TRIM(b.Fecha), 5, 1) = '-'           -- yyyy-MM-dd[ |T]HH:mm:ss[.fffffff]
                      THEN CAST(TRY_CAST(TRIM(b.Fecha) AS DATETIME2) AS DATE)
                 WHEN LEN(TRIM(b.Fecha)) = 8                         -- yyyyMMdd
                      THEN TRY_CONVERT(DATE, TRIM(b.Fecha), 112)
            END                                        AS Fecha,
            UPPER(TRIM(b.IdCliente))                   AS IdCliente,
            UPPER(TRIM(b.IdProducto))                  AS IdProducto,
            UPPER(TRIM(b.IdZona))                      AS IdZona,
            TRY_CAST(b.CantidadKg    AS DECIMAL(18,3)) AS CantidadKg,
            TRY_CAST(b.ValorSubtotal AS DECIMAL(18,2)) AS ValorSubtotal,
            TRY_CAST(b.CostoVariable AS DECIMAL(18,2)) AS CostoVariable
    FROM    lh_bronze.dbo.erp_ventas AS b
),
comparable AS (
    SELECT  *
    FROM    tipado
    WHERE   Fecha IS NOT NULL AND CantidadKg IS NOT NULL
      AND   ValorSubtotal IS NOT NULL AND CostoVariable IS NOT NULL
),
marcado AS (
    SELECT  v.*,
            ROW_NUMBER() OVER (
                PARTITION BY v.Fecha, v.IdCliente, v.IdProducto, v.IdZona,
                             v.CantidadKg, v.ValorSubtotal, v.CostoVariable
                ORDER BY v._fecha_carga DESC, v._archivo_origen DESC, v._fila_origen ASC
            ) AS rn_exacto,
            COUNT(*) OVER (
                PARTITION BY v.Fecha, v.IdCliente, v.IdProducto, v.IdZona
            ) AS filas_misma_llave,
            COUNT(*) OVER (
                PARTITION BY v.Fecha, v.IdCliente, v.IdProducto, v.IdZona,
                             v.CantidadKg, v.ValorSubtotal, v.CostoVariable
            ) AS filas_identicas
    FROM    comparable AS v
)
SELECT  m._fecha_carga, m._archivo_origen, m._fila_origen, m.Fecha,
        m.IdCliente, m.IdProducto, m.IdZona,
        m.CantidadKg, m.ValorSubtotal, m.CostoVariable, m.rn_exacto,
        -- Acción automática: solo se descarta lo que es duplicado exacto
        CASE WHEN m.rn_exacto > 1 THEN 'DESCARTAR' ELSE 'CONSERVAR' END AS Accion,
        -- Bandera independiente: la llave tiene variantes con medidas distintas
        -- (posible corrección del ERP o venta legítima) -> revisión manual
        CASE WHEN m.filas_misma_llave > m.filas_identicas THEN 1 ELSE 0 END AS RequiereRevision
FROM    marcado AS m
WHERE   m.filas_misma_llave > 1          -- solo filas involucradas en algún duplicado
UNION ALL
SELECT  t._fecha_carga, t._archivo_origen, t._fila_origen, t.Fecha,
        t.IdCliente, t.IdProducto, t.IdZona,
        t.CantidadKg, t.ValorSubtotal, t.CostoVariable, NULL AS rn_exacto,
        'NO_EVALUABLE' AS Accion,        -- fecha o medida no tipable: se corrige en origen
        1              AS RequiereRevision
FROM    tipado AS t
WHERE   t.Fecha IS NULL OR t.CantidadKg IS NULL
   OR   t.ValorSubtotal IS NULL OR t.CostoVariable IS NULL
ORDER BY Fecha, IdCliente, IdProducto, IdZona, rn_exacto;   -- NO_EVALUABLE (Fecha NULL) primero


/* ---------- 3. Impacto en el total (sirve también para la Sección E) ---------- */
WITH dedup AS (
    SELECT  ValorSubtotal,
            ROW_NUMBER() OVER (
                PARTITION BY Fecha, IdCliente, IdProducto, IdZona,
                             CantidadKg, ValorSubtotal, CostoVariable
                ORDER BY (SELECT NULL)) AS rn
    FROM    dbo.Ventas
)
SELECT  SUM(ValorSubtotal)                                         AS ValorConDuplicados,
        SUM(CASE WHEN rn = 1 THEN ValorSubtotal ELSE 0 END)        AS ValorSinDuplicados,
        CAST(SUM(CASE WHEN rn > 1 THEN ValorSubtotal ELSE 0 END)
             / NULLIF(SUM(CASE WHEN rn = 1 THEN ValorSubtotal ELSE 0 END), 0)
             AS DECIMAL(18, 4))                                    AS PctInflado
FROM    dedup;
