/* =====================================================================
   E. Diagnóstico del incidente: ventas del tablero 8 % superiores a las
      del ERP en un mes cerrado (ejemplo: 202609)
   Motor objetivo: SQL analytics endpoint de Fabric (T-SQL)

   Se comparan totales en cada frontera entre capas; la primera frontera
   donde aparece la diferencia indica dónde está la causa.
   Convención de las dimensiones SCD2 (B1): la versión vigente cierra en
   9999-12-31, nunca en NULL; la primera versión abre en 1900-01-01.
   ===================================================================== */

/* ---------- 1. Fan-out: cada venta de Silver debe producir una fila en Gold ---------- */
WITH s AS (
    SELECT  periodo_proceso, COUNT(*) AS filas_silver
    FROM    lh_silver.dbo.ventas
    WHERE   periodo_proceso = 202609
    GROUP BY periodo_proceso
),
g AS (
    SELECT  f.anio_mes AS periodo_proceso, COUNT(*) AS filas_gold
    FROM    lh_gold.dbo.fct_ventas AS v
    JOIN    lh_gold.dbo.dim_fecha  AS f ON f.fecha_key = v.fecha_key
    WHERE   f.anio_mes = 202609
    GROUP BY f.anio_mes
)
SELECT  COALESCE(s.periodo_proceso, g.periodo_proceso) AS periodo,
        s.filas_silver, g.filas_gold,
        COALESCE(g.filas_gold, 0) - COALESCE(s.filas_silver, 0) AS filas_de_mas
FROM    s
FULL OUTER JOIN g ON g.periodo_proceso = s.periodo_proceso;


/* ---------- 2a. Llaves con más de una versión vigente (causa de fan-out) ---------- */
SELECT  id_zona, COUNT(*) AS versiones_vigentes
FROM    lh_gold.dbo.dim_zona
WHERE   es_actual = 1
GROUP BY id_zona
HAVING  COUNT(*) > 1;


/* ---------- 2b. Vigencias traslapadas de una misma llave ----------
   COALESCE por si alguna versión quedó abierta en NULL contra la convención. */
SELECT  a.id_zona, a.zona_sk, b.zona_sk AS zona_sk_traslapada
FROM    lh_gold.dbo.dim_zona AS a
JOIN    lh_gold.dbo.dim_zona AS b
        ON  a.id_zona = b.id_zona AND a.zona_sk < b.zona_sk
        AND a.valido_desde < COALESCE(b.valido_hasta, CAST('9999-12-31' AS DATE))
        AND b.valido_desde < COALESCE(a.valido_hasta, CAST('9999-12-31' AS DATE));


/* ---------- 3. Diferencia día a día contra el total de control del ERP ----------
   ctl_totales_erp: total diario que el pipeline extrae del ERP con la
   definición acordada. Cada lado se agrega por día antes de cruzar, y el
   FULL OUTER JOIN muestra también los días que existen en un solo lado
   (un día con ventas en Gold y sin total en el ERP es el más sospechoso). */
WITH dw AS (
    SELECT  f.fecha, SUM(v.valor_subtotal) AS valor_dw
    FROM    lh_gold.dbo.fct_ventas AS v
    JOIN    lh_gold.dbo.dim_fecha  AS f ON f.fecha_key = v.fecha_key
    WHERE   f.anio_mes = 202609
    GROUP BY f.fecha
),
erp AS (
    SELECT  fecha, valor_erp
    FROM    lh_silver.dbo.ctl_totales_erp
    WHERE   fecha >= CAST('2026-09-01' AS DATE) AND fecha < CAST('2026-10-01' AS DATE)
)
SELECT  COALESCE(d.fecha, e.fecha)                         AS fecha,
        d.valor_dw,
        e.valor_erp,                                       -- NULL = el ERP no reporta ese día
        COALESCE(d.valor_dw, 0) - COALESCE(e.valor_erp, 0) AS diferencia
FROM    dw AS d
FULL OUTER JOIN erp AS e ON e.fecha = d.fecha
WHERE   ABS(COALESCE(d.valor_dw, 0) - COALESCE(e.valor_erp, 0)) > 0.01
ORDER BY 1;
