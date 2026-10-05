# =============================================================================
# Notebook Fabric: nb_silver_ventas
# Sección C - Transformación (C1) y carga incremental idempotente (C2)
# Capa: Bronze (lh_bronze) -> Silver (lh_silver)
# Runtime objetivo: Microsoft Fabric Runtime 1.3 (Spark 3.5, Delta Lake 3.x)
# Autor: Sebastián Muñoz Palacio
#
# Estructura
#   1. Parámetros (celda de parámetros del notebook; la llena el pipeline)
#   2. Funciones puras de transformación  -> testeables sin Lakehouse
#   3. Funciones de E/S (Delta, watermark, bitácora)
#   4. Orquestación incremental (main)
#
# Supuestos sobre Bronze (lh_bronze.erp_ventas)
#   - Se guarda el dato tal cual llega del ERP, todo como texto, más metadatos
#     técnicos agregados por el pipeline de ingesta:
#       _id_lote        identificador de la extracción (una por ejecución)
#       _fecha_carga    timestamp de llegada a Bronze (base del watermark)
#       _archivo_origen archivo / consulta de origen
#       _fila_origen    número de fila dentro del lote
#   - Bronze es append-only: nunca se borra ni se corrige, es la evidencia.
# =============================================================================

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# ----------------------------------------------------------------------------
# 1. PARÁMETROS (celda "parameters" en Fabric)
# ----------------------------------------------------------------------------
TABLA_BRONZE        = "lh_bronze.erp_ventas"
TABLA_CLIENTES      = "lh_silver.clientes"
TABLA_PRODUCTOS     = "lh_silver.productos"
TABLA_ZONAS         = "lh_silver.zonas"
TABLA_SILVER        = "lh_silver.ventas"
TABLA_RECHAZOS      = "lh_silver.ventas_rechazos"
TABLA_WATERMARK     = "lh_silver.ctl_watermark"
TABLA_BITACORA      = "lh_silver.ctl_ejecuciones"

# "VENTANA": cada extracción del ERP trae la foto COMPLETA de los meses que
#            cubre (p. ej. mes actual + mes anterior). La carga más reciente
#            de un mes reemplaza a las anteriores -> captura correcciones y
#            anulaciones tardías.
# "APPEND":  cada extracción trae solo transacciones nuevas. Se consolidan
#            todas las cargas del mes y se quitan duplicados exactos.
MODO_EXTRACCION     = "VENTANA"
FECHA_MINIMA_VALIDA = "2015-01-01"     # ventas anteriores se consideran error
PERIODOS_FORZADOS   = ""               # reproceso manual: "202607,202608"
ID_EJECUCION        = "manual"         # el pipeline envía @pipeline().RunId
# Control bloqueante: si los rechazos (sin contar duplicados) superan este %
# de los registros vigentes, el notebook falla ANTES de escribir.
UMBRAL_RECHAZO      = 0.05

# Del más específico al menos específico
FORMATOS_FECHA = ["yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd", "dd/MM/yyyy", "yyyyMMdd"]
COLS_CLAVE     = ["IdCliente", "IdProducto", "IdZona"]
COLS_NEGOCIO   = ["Fecha", "IdCliente", "IdProducto", "IdZona",
                  "CantidadKg", "ValorSubtotal", "CostoVariable"]


# ----------------------------------------------------------------------------
# 2. FUNCIONES PURAS DE TRANSFORMACIÓN (C1)
# ----------------------------------------------------------------------------
def configurar_sesion(spark: SparkSession) -> None:
    """Spark 3.5 usa timeParserPolicy=EXCEPTION por defecto (valor de Spark
    open source; se fija explícitamente para no depender del runtime): si un texto lo acepta el parser antiguo pero no el nuevo, lanza
    SparkUpgradeException, que try_to_timestamp NO atrapa y tumba el job.
    Con CORRECTED, un formato que no aplica devuelve NULL y se prueba el
    siguiente.
    Además se fija la zona horaria de Colombia: Fabric usa UTC por defecto y
    una carga a las 9 p. m. del último día del mes quedaría en el mes
    siguiente (riesgo de corte de mes, ver Sección E - H4)."""
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    spark.conf.set("spark.sql.session.timeZone", "America/Bogota")


def _anio_mes(col_fecha):
    return (F.year(col_fecha) * 100 + F.month(col_fecha)).cast("int")


def tipar(df: DataFrame) -> DataFrame:
    """Valida y convierte tipos de forma segura.
    try_cast / try_to_timestamp devuelven NULL en vez de fallar, y se
    conserva el valor crudo (_raw) para poder explicar el rechazo."""
    fecha_parseada = F.coalesce(*[
        F.expr(f"try_to_timestamp(trim(Fecha), '{fmt}')") for fmt in FORMATOS_FECHA
    ])
    out = df
    for c in COLS_NEGOCIO:
        out = out.withColumn(f"{c}_raw", F.col(c).cast("string"))
    out = (out
        .withColumn("Fecha", F.to_date(fecha_parseada))
        .withColumn("CantidadKg",    F.expr("try_cast(trim(CantidadKg)    AS DECIMAL(18,3))"))
        .withColumn("ValorSubtotal", F.expr("try_cast(trim(ValorSubtotal) AS DECIMAL(18,2))"))
        .withColumn("CostoVariable", F.expr("try_cast(trim(CostoVariable) AS DECIMAL(18,2))")))
    for c in COLS_CLAVE:                       # claves: sin espacios, vacío = NULL
        out = out.withColumn(c, F.nullif(F.upper(F.trim(F.col(c))), F.lit("")))
    # Periodo de proceso: mes de la venta; si la fecha es inválida, mes de
    # carga. Es la unidad de reproceso idempotente (ver C2).
    return out.withColumn(
        "periodo_proceso",
        F.coalesce(_anio_mes(F.col("Fecha")), _anio_mes(F.col("_fecha_carga"))))


def seleccionar_carga_vigente(df: DataFrame, modo: str) -> DataFrame:
    """Regla previa de vigencia por lote (entre cargas).
    VENTANA: por cada periodo solo cuenta el LOTE (extracción) más reciente.
             La vigencia se decide por _id_lote y no por fila, porque un lote
             puede traer varios archivos con _fecha_carga distintas.
    APPEND : se conservan todas las cargas (el duplicado exacto quita repetidos)."""
    if modo == "APPEND":
        return df
    w_lote = Window.partitionBy("_id_lote")
    w_periodo = Window.partitionBy("periodo_proceso")
    return (df.withColumn("_ts_lote", F.max("_fecha_carga").over(w_lote))
              .withColumn("_ts_vigente", F.max("_ts_lote").over(w_periodo))
              # Filas sin fecha válida no pertenecen a ningún mes de negocio:
              # no pueden ser reemplazadas, se conservan para que queden en
              # rechazos como evidencia hasta que se corrijan en origen.
              .filter((F.col("_ts_lote") == F.col("_ts_vigente")) | F.col("Fecha").isNull())
              .drop("_ts_lote", "_ts_vigente"))


def marcar_duplicados(df: DataFrame) -> DataFrame:
    """Duplicado EXACTO (misma regla de A2).
    Mismos valores tipados en los 7 campos de negocio -> se conserva el de
    la carga más reciente; desempate determinístico por archivo y fila."""
    w = (Window.partitionBy(*COLS_NEGOCIO)
               .orderBy(F.col("_fecha_carga").desc(),
                        F.col("_archivo_origen").desc(),
                        F.col("_fila_origen").asc()))
    return df.withColumn("_es_duplicado", F.row_number().over(w) > 1)


def validar(df: DataFrame, clientes: DataFrame, productos: DataFrame,
            zonas: DataFrame, fecha_minima: str = FECHA_MINIMA_VALIDA) -> DataFrame:
    """Agrega 'motivos_rechazo' (array). Vacío = registro válido.
    Un registro puede fallar varias reglas a la vez y se reportan todas."""
    def llaves(m, col):
        return (m.select(F.upper(F.trim(F.col(col))).alias(col))
                 .dropna().distinct()
                 .withColumn(f"_existe_{col}", F.lit(True)))

    df = (df.join(F.broadcast(llaves(clientes,  "IdCliente")),  "IdCliente",  "left")
            .join(F.broadcast(llaves(productos, "IdProducto")), "IdProducto", "left")
            .join(F.broadcast(llaves(zonas,     "IdZona")),     "IdZona",     "left"))

    reglas = [
        # (condición de falla, motivo)
        (F.col("_es_duplicado"),                                          "DUPLICADO_EXACTO"),
        (F.col("Fecha_raw").isNull() | (F.trim("Fecha_raw") == ""),       "FECHA_NULA"),
        (F.col("Fecha").isNull() & F.col("Fecha_raw").isNotNull()
            & (F.trim("Fecha_raw") != ""),                                "FECHA_FORMATO_INVALIDO"),
        (F.col("Fecha") > F.to_date("_fecha_carga"),                      "FECHA_FUTURA"),
        (F.col("Fecha") < F.lit(fecha_minima).cast("date"),               "FECHA_FUERA_DE_RANGO"),
        (F.col("CantidadKg").isNull(),                                    "CANTIDAD_NO_NUMERICA"),
        (F.col("ValorSubtotal").isNull(),                                 "VALOR_NO_NUMERICO"),
        (F.col("CostoVariable").isNull(),                                 "COSTO_NO_NUMERICO"),
        (F.col("CantidadKg") < 0,                                         "CANTIDAD_NEGATIVA"),
        (F.col("ValorSubtotal") < 0,                                      "VALOR_NEGATIVO"),
        (F.col("CostoVariable") < 0,                                      "COSTO_NEGATIVO"),
        (F.col("IdCliente").isNull() | F.col("IdProducto").isNull()
            | F.col("IdZona").isNull(),                                   "CLAVE_NULA"),
        (F.col("IdCliente").isNotNull()  & F.col("_existe_IdCliente").isNull(),  "CLIENTE_NO_EXISTE"),
        (F.col("IdProducto").isNotNull() & F.col("_existe_IdProducto").isNull(), "PRODUCTO_NO_EXISTE"),
        (F.col("IdZona").isNotNull()     & F.col("_existe_IdZona").isNull(),     "ZONA_NO_EXISTE"),
    ]
    motivos = F.array(*[F.when(cond, F.lit(m)) for cond, m in reglas])
    df = df.withColumn("motivos_rechazo", F.filter(motivos, lambda x: x.isNotNull()))

    # Tipo de rechazo: orienta la acción del equipo
    estructurales = F.array(*[F.lit(m) for m in [
        "FECHA_NULA", "FECHA_FORMATO_INVALIDO", "FECHA_FUTURA", "FECHA_FUERA_DE_RANGO",
        "CANTIDAD_NO_NUMERICA", "VALOR_NO_NUMERICO", "COSTO_NO_NUMERICO",
        "CANTIDAD_NEGATIVA", "VALOR_NEGATIVO", "COSTO_NEGATIVO", "CLAVE_NULA"]])
    return (df
        .withColumn("tipo_rechazo", F.when(F.size("motivos_rechazo") == 0, F.lit(None))
            .when(F.array_contains("motivos_rechazo", "DUPLICADO_EXACTO"), F.lit("DUPLICADO"))
            .when(F.size(F.array_intersect("motivos_rechazo", estructurales)) > 0,
                  F.lit("ESTRUCTURAL"))           # se corrige en el ERP
            .otherwise(F.lit("INTEGRIDAD_REFERENCIAL")))  # se recupera al llegar el maestro
        .drop("_existe_IdCliente", "_existe_IdProducto", "_existe_IdZona"))


def calcular_metricas(df: DataFrame) -> DataFrame:
    """Margen calculado de forma segura y columna AñoMes."""
    return (df
        .withColumn("MargenValor", (F.col("ValorSubtotal") - F.col("CostoVariable")).cast("decimal(18,2)"))
        .withColumn("MargenPct",
            F.when(F.col("ValorSubtotal") != 0,
                   (F.col("MargenValor") / F.col("ValorSubtotal")).cast("decimal(9,4)"))
             .otherwise(F.lit(None).cast("decimal(9,4)")))     # sin ventas: no calculable
        .withColumn("AnioMes", _anio_mes(F.col("Fecha"))))


def transformar_ventas(bronze: DataFrame, clientes: DataFrame, productos: DataFrame,
                       zonas: DataFrame, modo: str = MODO_EXTRACCION,
                       id_ejecucion: str = ID_EJECUCION):
    """Pipeline C1 completo sobre datos crudos de Bronze. Devuelve (validos, rechazados)."""
    return transformar_tipado(tipar(bronze), clientes, productos, zonas, modo, id_ejecucion)


def transformar_tipado(tipado: DataFrame, clientes: DataFrame, productos: DataFrame,
                       zonas: DataFrame, modo: str = MODO_EXTRACCION,
                       id_ejecucion: str = ID_EJECUCION):
    """Igual que transformar_ventas pero recibe datos ya tipados (tipar se
    aplica una sola vez para no perder el valor crudo *_raw)."""
    base = validar(marcar_duplicados(seleccionar_carga_vigente(tipado, modo)),
                   clientes, productos, zonas)
    base = (base.withColumn("_id_ejecucion", F.lit(id_ejecucion))
                .withColumn("_fecha_proceso", F.current_timestamp())
                .withColumn("_hash_negocio", F.sha2(F.concat_ws("|", *[
                    F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")) for c in COLS_NEGOCIO]), 256)))

    lineage = ["_id_lote", "_fecha_carga", "_archivo_origen", "_fila_origen",
               "_hash_negocio", "_id_ejecucion", "_fecha_proceso"]

    validos = (calcular_metricas(base.filter(F.size("motivos_rechazo") == 0))
               .select("periodo_proceso", "AnioMes", *COLS_NEGOCIO,
                       "MargenValor", "MargenPct", *lineage))

    rechazados = (base.filter(F.size("motivos_rechazo") > 0)
                  .select("periodo_proceso", "tipo_rechazo",
                          F.concat_ws(",", "motivos_rechazo").alias("motivos_rechazo"),
                          *[f"{c}_raw" for c in COLS_NEGOCIO],      # dato tal cual llegó
                          *lineage))
    return validos, rechazados


# ----------------------------------------------------------------------------
# 3. FUNCIONES DE E/S (Delta Lake en OneLake)
# ----------------------------------------------------------------------------
def escribir_reemplazando_periodos(df: DataFrame, tabla: str, periodos: list) -> None:
    """Escritura idempotente: borra y reescribe SOLO los periodos procesados,
    en una transacción Delta atómica por tabla. Re-ejecutar con la misma
    entrada deja el mismo resultado de negocio (solo cambian las columnas de
    auditoría _id_ejecucion y _fecha_proceso)."""
    lista = ",".join(str(int(p)) for p in periodos)
    (df.write.format("delta")
       .mode("overwrite")
       .option("replaceWhere", f"periodo_proceso IN ({lista})")
       .partitionBy("periodo_proceso")
       .saveAsTable(tabla))


def leer_watermark(spark: SparkSession, tabla_origen: str):
    if not spark.catalog.tableExists(TABLA_WATERMARK):
        return None
    fila = (spark.read.table(TABLA_WATERMARK)
                 .filter(F.col("tabla_origen") == tabla_origen)
                 .select("ultimo_valor").first())
    return fila["ultimo_valor"] if fila else None


def guardar_watermark(spark: SparkSession, tabla_origen: str, valor) -> None:
    nuevo = spark.createDataFrame([(tabla_origen, valor)],
                                  "tabla_origen string, ultimo_valor timestamp") \
                 .withColumn("actualizado", F.current_timestamp())
    if not spark.catalog.tableExists(TABLA_WATERMARK):
        nuevo.write.format("delta").saveAsTable(TABLA_WATERMARK)
        return
    from delta.tables import DeltaTable
    (DeltaTable.forName(spark, TABLA_WATERMARK).alias("t")
        .merge(nuevo.alias("s"), "t.tabla_origen = s.tabla_origen")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


# ----------------------------------------------------------------------------
# 4. ORQUESTACIÓN INCREMENTAL (C2)
# ----------------------------------------------------------------------------
def periodos_afectados(bronze_tipado: DataFrame, wm_anterior, wm_nuevo, forzados: str) -> list:
    """Periodos que tocan las cargas nuevas (_fecha_carga en (wm_anterior, wm_nuevo])
    más los forzados manualmente. Si una extracción nueva vuelve a traer un
    mes anterior (p. ej. agosto en la carga del 15-sep), ese mes se reabre
    automáticamente. Un mes FUERA de la ventana de extracción solo se corrige
    re-extrayéndolo (se amplía la ventana en la tabla de control de la
    ingesta) y luego reprocesándolo con PERIODOS_FORZADOS."""
    nuevas = bronze_tipado.filter(F.col("_fecha_carga") <= F.lit(wm_nuevo))
    if wm_anterior is not None:
        nuevas = nuevas.filter(F.col("_fecha_carga") > F.lit(wm_anterior))
    periodos = {r[0] for r in nuevas.select("periodo_proceso").distinct().collect()}
    periodos |= {int(p) for p in forzados.split(",") if p.strip()}
    return sorted(periodos)


def procesar_incremental(spark: SparkSession, escribir=escribir_reemplazando_periodos,
                         modo: str = MODO_EXTRACCION, forzados: str = PERIODOS_FORZADOS,
                         id_ejecucion: str = ID_EJECUCION,
                         umbral_rechazo: float = UMBRAL_RECHAZO) -> dict:
    configurar_sesion(spark)
    bronze = spark.read.table(TABLA_BRONZE)

    # Foto fija del watermark al inicio: lo que llegue durante la ejecución
    # se procesa en la siguiente corrida (evita perder registros).
    wm_anterior = leer_watermark(spark, TABLA_BRONZE)
    wm_nuevo = bronze.agg(F.max("_fecha_carga")).first()[0]
    if wm_nuevo is None or (wm_anterior is not None and wm_nuevo <= wm_anterior and not forzados):
        return {"estado": "SIN_CAMBIOS", "periodos": []}

    tipado = tipar(bronze.filter(F.col("_fecha_carga") <= F.lit(wm_nuevo)))
    periodos = periodos_afectados(tipado, wm_anterior, wm_nuevo, forzados)

    # Se recalcula el periodo COMPLETO (todas sus cargas en Bronze), no solo
    # las filas nuevas: así la deduplicación ve todas las versiones.
    alcance = tipado.filter(F.col("periodo_proceso").isin(periodos))
    validos, rechazados = transformar_tipado(
        alcance,
        spark.read.table(TABLA_CLIENTES),
        spark.read.table(TABLA_PRODUCTOS),
        spark.read.table(TABLA_ZONAS),
        modo=modo, id_ejecucion=id_ejecucion)

    validos.cache(); rechazados.cache()
    n_alcance, n_val, n_rech = alcance.count(), validos.count(), rechazados.count()
    n_dup = rechazados.filter(F.col("tipo_rechazo") == "DUPLICADO").count()

    # Control de calidad bloqueante ANTES de escribir (ver D1): el denominador
    # son los registros vigentes (válidos + rechazados), no el histórico de
    # cargas reemplazadas. Si falla, no se escribe nada ni se mueve el
    # watermark: la siguiente ejecución vuelve a fallar hasta que alguien lo
    # revise (y el pipeline no llega a Gold ni al refresco del modelo).
    tasa = (n_rech - n_dup) / (n_val + n_rech) if (n_val + n_rech) else 0.0
    metricas = {"periodos": periodos, "filas_alcance": n_alcance, "validos": n_val,
                "rechazados": n_rech, "duplicados": n_dup, "tasa_rechazo": round(tasa, 4),
                # en VENTANA, las filas de cargas anteriores quedan reemplazadas
                "reemplazadas_por_carga_posterior": n_alcance - n_val - n_rech,
                "watermark_anterior": str(wm_anterior), "watermark_nuevo": str(wm_nuevo)}
    if tasa > umbral_rechazo:
        raise ValueError(f"BLOQUEADO: tasa de rechazo {tasa:.2%} > umbral {umbral_rechazo:.0%}. {metricas}")

    escribir(validos, TABLA_SILVER, periodos)
    escribir(rechazados, TABLA_RECHAZOS, periodos)
    # El watermark se mueve SOLO si ambas escrituras terminaron. Si algo falla
    # antes, la re-ejecución vuelve a tomar los mismos periodos (idempotente).
    guardar_watermark(spark, TABLA_BRONZE, wm_nuevo)

    return {"estado": "OK", **metricas}


if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()       # en Fabric ya existe
    def bitacora(estado, detalle):
        (spark.createDataFrame([(ID_EJECUCION, estado, detalle)],
                               "id_ejecucion string, estado string, detalle string")
              .withColumn("fecha", F.current_timestamp())
              .write.format("delta").mode("append").saveAsTable(TABLA_BITACORA))
    try:
        resultado = procesar_incremental(spark)
        print(resultado)
        bitacora(resultado["estado"], str(resultado))
    except Exception as e:
        bitacora("FALLIDO", str(e)[:4000])
        raise          # la actividad del pipeline falla -> alerta y no sigue a Gold
