# %%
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
# Cada sección empieza con una marca "# %%" (una celda del notebook, formato
# percent de Jupytext / VS Code). La celda de parámetros lleva la etiqueta
# "parameters": `jupytext --to ipynb nb_silver_ventas.py` la deja marcada.
# Al importarla en Fabric se confirma con "Toggle parameter cell".
#
# Supuestos sobre Bronze (lh_bronze.erp_ventas)
#   - Se guarda el dato tal cual llega del ERP, todo como texto, más metadatos
#     técnicos agregados por el pipeline de ingesta:
#       _id_lote        identificador de la extracción (una por ejecución)
#       _fecha_carga    timestamp de llegada a Bronze (base del watermark)
#       _archivo_origen archivo / consulta de origen
#       _fila_origen    número de fila dentro del lote
#       _periodo_desde  ventana DECLARADA del lote (AAAAMM), tomada de la
#       _periodo_hasta  tabla de control de la ingesta (modo VENTANA)
#   - Bronze es append-only: nunca se borra ni se corrige, es la evidencia.
# =============================================================================

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# %% tags=["parameters"]
# ----------------------------------------------------------------------------
# 1. PARÁMETROS (celda de parámetros: el pipeline sobrescribe estos valores)
# ----------------------------------------------------------------------------
TABLA_BRONZE        = "lh_bronze.erp_ventas"
TABLA_CLIENTES      = "lh_silver.clientes"
TABLA_PRODUCTOS     = "lh_silver.productos"
TABLA_ZONAS         = "lh_silver.zonas"
TABLA_SILVER        = "lh_silver.ventas"
TABLA_RECHAZOS      = "lh_silver.ventas_rechazos"
TABLA_WATERMARK     = "lh_silver.ctl_watermark"
TABLA_BITACORA      = "lh_silver.ctl_ejecuciones"
# Rechazos de una ejecución BLOQUEADA (append, con _id_ejecucion): Silver no
# cambia, pero queda la evidencia de qué registros y motivos causaron el bloqueo.
TABLA_RECHAZOS_BLOQUEO = "lh_silver.ctl_rechazos_bloqueados"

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
# Los umbrales son valores iniciales: se calibran con el histórico de
# dq_resultados en las primeras semanas de operación.
UMBRAL_RECHAZO      = 0.05
# Guarda de volumen (modo VENTANA): si el lote nuevo trae para un mes menos
# filas que el lote publicado en Silver en más de este %, falla antes de escribir.
UMBRAL_CAIDA_VOLUMEN = 0.30

# %%
# Constantes del formato de origen (no las envía el pipeline)
# Formato numérico acordado con el ERP: punto decimal y sin separador de
# miles ("1234.56"). Un valor como "1.234,56" se rechaza como no numérico.
# Formatos de fecha aceptados, del más específico al menos específico. El
# primero cubre las fechas con hora como las serializa SQL Server:
# "2026-08-15 10:30:00", "2026-08-15T10:30:00" y con fracción de segundo
# (hasta 7 dígitos). Un texto con basura al final no se acepta.
FORMATOS_FECHA = ["yyyy-MM-dd[ ]['T']HH:mm:ss[.SSSSSSS]", "yyyy-MM-dd", "dd/MM/yyyy", "yyyyMMdd"]
COLS_CLAVE     = ["IdCliente", "IdProducto", "IdZona"]
COLS_NEGOCIO   = ["Fecha", "IdCliente", "IdProducto", "IdZona",
                  "CantidadKg", "ValorSubtotal", "CostoVariable"]


# %%
# ----------------------------------------------------------------------------
# 2. FUNCIONES PURAS DE TRANSFORMACIÓN (C1)
# ----------------------------------------------------------------------------
def configurar_sesion(spark: SparkSession) -> None:
    """Spark 3.5 usa timeParserPolicy=EXCEPTION por defecto (valor de Spark
    open source; se fija explícitamente para no depender del runtime).
    Si el parser antiguo acepta un texto que el nuevo no, Spark lanza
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
        F.expr(f'try_to_timestamp(trim(Fecha), "{fmt}")') for fmt in FORMATOS_FECHA   # comillas dobles: el patrón lleva 'T'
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


def _lotes(df: DataFrame) -> DataFrame:
    """Una fila por lote: su momento de carga y la ventana de meses que declara."""
    return (df.groupBy("_id_lote")
              .agg(F.max("_fecha_carga").alias("_ts_lote"),
                   F.min("_periodo_desde").alias("_desde"),
                   F.max("_periodo_hasta").alias("_hasta")))


def _cobertura(df: DataFrame, lotes: DataFrame = None) -> DataFrame:
    """(periodo, lote) para cada lote cuya ventana DECLARADA cubre el periodo.
    Un lote cubre un mes aunque no traiga filas de ese mes (mes anulado).
    'lotes' debe calcularse sobre TODO Bronze: si se calcula solo sobre las
    filas del alcance, un lote que anuló el mes por completo no aparece y la
    foto anterior volvería a quedar vigente en un reproceso forzado."""
    lotes = lotes if lotes is not None else _lotes(df)
    return (df.select("periodo_proceso").distinct()
              .join(F.broadcast(lotes),
                    F.col("periodo_proceso").between(F.col("_desde"), F.col("_hasta"))))


def seleccionar_carga_vigente(df: DataFrame, modo: str, lotes: DataFrame = None) -> DataFrame:
    """Regla previa de vigencia por lote (entre cargas).
    VENTANA: el lote vigente de un mes es el más reciente cuya ventana
             DECLARADA (tabla de control) cubre ese mes. Se decide por lote y
             no por fila: una fila de julio colada en la extracción de
             agosto-septiembre no convierte a ese lote en la foto de julio;
             esa fila se marca FUERA_DE_VENTANA y se rechaza.
    APPEND : se conservan todas las cargas (el duplicado exacto quita repetidos)."""
    if modo == "APPEND":
        return df.withColumn("_fuera_de_ventana", F.lit(False))
    lotes = lotes if lotes is not None else _lotes(df)
    # Lote vigente por mes: el de carga más reciente; si dos lotes tienen la
    # misma _fecha_carga, desempate determinístico por _id_lote.
    vigente = (_cobertura(df, lotes).groupBy("periodo_proceso")
                 .agg(F.max(F.struct("_ts_lote", "_id_lote"))["_id_lote"].alias("_lote_vigente")))
    en_ventana = F.coalesce(
        F.col("periodo_proceso").between(F.col("_desde"), F.col("_hasta")), F.lit(False))
    out = (df.join(F.broadcast(lotes), "_id_lote")
             .join(vigente, "periodo_proceso", "left")
             .withColumn("_fuera_de_ventana", F.col("Fecha").isNotNull() & ~en_ventana))
    # Se conservan: filas del lote vigente; filas fuera de ventana (irán a
    # rechazos); y filas sin fecha válida, que no pertenecen a ningún mes de
    # negocio y quedan en rechazos como evidencia hasta corregirse en origen.
    return (out.filter(F.col("Fecha").isNull() | F.col("_fuera_de_ventana")
                       | (F.col("_id_lote") == F.col("_lote_vigente")))
               .drop("_ts_lote", "_lote_vigente", "_desde", "_hasta"))


def caidas_de_volumen(df: DataFrame, umbral: float, wm_anterior=None,
                      lotes: DataFrame = None) -> list:
    """Guarda de volumen por mes (modo VENTANA). Compara las filas que trae el
    lote vigente NUEVO de cada mes contra las del lote vigente ANTERIOR, es
    decir, el más reciente ya procesado (_fecha_carga <= watermark), que es
    el que hoy está en Silver. Si llegan dos lotes nuevos, el nuevo se compara
    contra lo publicado y no contra el otro lote nuevo. Si las filas caen más
    que el umbral (p. ej. una extracción incompleta), devuelve el mes para
    bloquear antes de escribir. Un mes anulado por completo también bloquea:
    se aprueba relanzando con un umbral mayor, y queda en bitácora."""
    if wm_anterior is None:
        return []            # primera carga: no hay foto publicada que proteger
    lotes = lotes if lotes is not None else _lotes(df)
    conteos = (df.filter(F.col("Fecha").isNotNull())
                 .join(F.broadcast(lotes), "_id_lote")
                 .filter(F.col("periodo_proceso").between(F.col("_desde"), F.col("_hasta")))
                 .groupBy("periodo_proceso", "_id_lote").count())
    filas = (_cobertura(df, lotes).select("periodo_proceso", "_id_lote", "_ts_lote")
               .join(conteos, ["periodo_proceso", "_id_lote"], "left")
               .withColumn("n", F.coalesce(F.col("count"), F.lit(0)))
               .withColumn("es_nuevo", F.col("_ts_lote") > F.lit(wm_anterior))
               # el lote más reciente de cada grupo (nuevos / ya procesados)
               .groupBy("periodo_proceso", "es_nuevo")
               .agg(F.max_by("n", F.struct("_ts_lote", "_id_lote")).alias("n"))
               .collect())
    por_mes = {}
    for r in filas:
        por_mes.setdefault(r["periodo_proceso"], {})[r["es_nuevo"]] = r["n"]
    caidas = []
    for mes, g in sorted(por_mes.items()):
        nuevo, anterior = g.get(True), g.get(False)
        if nuevo is not None and anterior and nuevo < anterior * (1 - umbral):
            caidas.append({"periodo": mes, "filas_lote_anterior": anterior,
                           "filas_lote_nuevo": nuevo})
    return caidas


def marcar_duplicados(df: DataFrame) -> DataFrame:
    """Duplicado EXACTO (misma regla de A2).
    Mismos valores tipados en los 7 campos de negocio -> se conserva el de
    la carga más reciente; desempate determinístico por archivo y fila.
    Solo compiten filas con fecha y medidas válidas: si no se pudieron tipar
    quedan en NULL, y dos fechas inválidas DISTINTAS parecerían iguales. Esas
    filas no se marcan como duplicado; se rechazan como ESTRUCTURAL."""
    comparable = (F.col("Fecha").isNotNull() & F.col("CantidadKg").isNotNull()
                  & F.col("ValorSubtotal").isNotNull() & F.col("CostoVariable").isNotNull())
    # _fuera_de_ventana separa los grupos: una fila colada fuera de su ventana
    # nunca debe "ganarle" a la fila legítima idéntica del lote vigente.
    w = (Window.partitionBy(*COLS_NEGOCIO, "_fuera_de_ventana")
               .orderBy(F.col("_fecha_carga").desc(),
                        F.col("_archivo_origen").desc(),
                        F.col("_fila_origen").asc()))
    return df.withColumn("_es_duplicado", comparable & (F.row_number().over(w) > 1))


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
        # Devoluciones y notas crédito llegan en negativo (supuesto S5): son
        # válidas si kilos, valor y costo no tienen signos opuestos.
        ((F.greatest("CantidadKg", "ValorSubtotal", "CostoVariable") > 0)
            & (F.least("CantidadKg", "ValorSubtotal", "CostoVariable") < 0), "SIGNO_INCOHERENTE"),
        (F.col("IdCliente").isNull() | F.col("IdProducto").isNull()
            | F.col("IdZona").isNull(),                                   "CLAVE_NULA"),
        (F.col("IdCliente").isNotNull()
            & F.col("_existe_IdCliente").isNull(),                        "CLIENTE_NO_EXISTE"),
        (F.col("IdProducto").isNotNull()
            & F.col("_existe_IdProducto").isNull(),                       "PRODUCTO_NO_EXISTE"),
        (F.col("IdZona").isNotNull()
            & F.col("_existe_IdZona").isNull(),                           "ZONA_NO_EXISTE"),
        (F.col("_fuera_de_ventana"),                                      "FUERA_DE_VENTANA"),
    ]
    motivos = F.array(*[F.when(cond, F.lit(m)) for cond, m in reglas])
    df = df.withColumn("motivos_rechazo", F.filter(motivos, lambda x: x.isNotNull()))

    # Tipo de rechazo: orienta la acción del equipo. ESTRUCTURAL tiene
    # prioridad: un registro con error estructural cuenta en la tasa del
    # control bloqueante aunque además esté repetido.
    estructurales = F.array(*[F.lit(m) for m in [
        "FECHA_NULA", "FECHA_FORMATO_INVALIDO", "FECHA_FUTURA", "FECHA_FUERA_DE_RANGO",
        "CANTIDAD_NO_NUMERICA", "VALOR_NO_NUMERICO", "COSTO_NO_NUMERICO",
        "SIGNO_INCOHERENTE", "CLAVE_NULA", "FUERA_DE_VENTANA"]])
    return (df
        .withColumn("tipo_rechazo", F.when(F.size("motivos_rechazo") == 0, F.lit(None))
            .when(F.size(F.array_intersect("motivos_rechazo", estructurales)) > 0,
                  F.lit("ESTRUCTURAL"))           # se corrige en el ERP
            .when(F.array_contains("motivos_rechazo", "DUPLICADO_EXACTO"), F.lit("DUPLICADO"))
            .otherwise(F.lit("INTEGRIDAD_REFERENCIAL")))  # se recupera al llegar el maestro
        .drop("_existe_IdCliente", "_existe_IdProducto", "_existe_IdZona"))


def calcular_metricas(df: DataFrame) -> DataFrame:
    """Margen calculado de forma segura y columna AñoMes."""
    return (df
        .withColumn("MargenValor",
                    (F.col("ValorSubtotal") - F.col("CostoVariable")).cast("decimal(18,2)"))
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
                       id_ejecucion: str = ID_EJECUCION, lotes: DataFrame = None):
    """Igual que transformar_ventas pero recibe datos ya tipados (tipar se
    aplica una sola vez para no perder el valor crudo *_raw)."""
    base = validar(marcar_duplicados(seleccionar_carga_vigente(tipado, modo, lotes)),
                   clientes, productos, zonas)
    base = (base.withColumn("_id_ejecucion", F.lit(id_ejecucion))
                .withColumn("_fecha_proceso", F.current_timestamp())
                .withColumn("_hash_negocio", F.sha2(F.concat_ws("|", *[
                    F.coalesce(F.col(c).cast("string"), F.lit("<NULL>"))
                    for c in COLS_NEGOCIO]), 256)))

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


# %%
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


def guardar_diagnostico(df: DataFrame, tabla: str) -> None:
    """Rechazos de una ejecución bloqueada: se agregan (append) con su
    _id_ejecucion, sin tocar Silver ni el watermark."""
    df.write.format("delta").mode("append").saveAsTable(tabla)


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


# %%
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
    # También los meses de la ventana DECLARADA de los lotes nuevos: un mes que
    # se anuló por completo no trae filas, pero el lote dice que lo cubre.
    if "_periodo_desde" in nuevas.columns:
        for d, h in nuevas.select("_periodo_desde", "_periodo_hasta").distinct().collect():
            if d is not None and h is not None:
                periodos |= set(_meses_entre(int(d), int(h)))
    periodos |= {int(p) for p in forzados.split(",") if p.strip()}
    return sorted(periodos)


def _meses_entre(desde: int, hasta: int) -> list:
    """[202607, 202608, ...] entre dos meses AAAAMM, inclusive."""
    meses, a, m = [], desde // 100, desde % 100
    while a * 100 + m <= hasta:
        meses.append(a * 100 + m)
        a, m = (a + 1, 1) if m == 12 else (a, m + 1)
    return meses


def procesar_incremental(spark: SparkSession, escribir=escribir_reemplazando_periodos,
                         modo: str = MODO_EXTRACCION, forzados: str = PERIODOS_FORZADOS,
                         id_ejecucion: str = ID_EJECUCION,
                         umbral_rechazo: float = UMBRAL_RECHAZO,
                         umbral_caida: float = UMBRAL_CAIDA_VOLUMEN) -> dict:
    configurar_sesion(spark)
    bronze = spark.read.table(TABLA_BRONZE)

    # Foto fija del watermark al inicio: lo que llegue durante la ejecución
    # se procesa en la siguiente corrida (evita perder registros).
    wm_anterior = leer_watermark(spark, TABLA_BRONZE)
    wm_nuevo = bronze.agg(F.max("_fecha_carga")).first()[0]
    sin_nuevos = wm_anterior is not None and wm_nuevo <= wm_anterior
    if wm_nuevo is None or (sin_nuevos and not forzados):
        return {"estado": "SIN_CAMBIOS", "periodos": []}

    bronze = bronze.filter(F.col("_fecha_carga") <= F.lit(wm_nuevo))
    # Lotes de TODO Bronze (solo metadatos, una fila por lote): la vigencia de
    # un mes depende de todos los lotes que lo declaran, traigan o no filas.
    lotes = _lotes(bronze).cache()
    if modo == "VENTANA":
        nuevos = lotes if wm_anterior is None else lotes.filter(F.col("_ts_lote") > F.lit(wm_anterior))
        sin_ventana = [r[0] for r in nuevos.filter(F.col("_desde").isNull()
                                                   | F.col("_hasta").isNull()).select("_id_lote").collect()]
        if sin_ventana:      # sin ventana no se sabe qué meses reemplaza el lote
            raise ValueError(f"BLOQUEADO: lotes sin ventana declarada {sin_ventana}")

    tipado = tipar(bronze)
    periodos = periodos_afectados(tipado, wm_anterior, wm_nuevo, forzados)

    # Se recalcula el periodo COMPLETO (todas sus cargas en Bronze), no solo
    # las filas nuevas: así la deduplicación ve todas las versiones.
    alcance = tipado.filter(F.col("periodo_proceso").isin(periodos))

    # Guarda de volumen ANTES de transformar y escribir (D1 regla 8).
    if modo == "VENTANA":
        caidas = caidas_de_volumen(alcance, umbral_caida, wm_anterior, lotes)
        if caidas:
            raise ValueError(f"BLOQUEADO: caída de volumen por mes {caidas}")

    validos, rechazados = transformar_tipado(
        alcance,
        spark.read.table(TABLA_CLIENTES),
        spark.read.table(TABLA_PRODUCTOS),
        spark.read.table(TABLA_ZONAS),
        modo=modo, id_ejecucion=id_ejecucion, lotes=lotes)

    validos.cache(); rechazados.cache()
    n_alcance, n_val, n_rech = alcance.count(), validos.count(), rechazados.count()
    n_dup = rechazados.filter(F.col("tipo_rechazo") == "DUPLICADO").count()

    # Control de calidad bloqueante ANTES de escribir (ver D1): el denominador
    # son los registros vigentes (válidos + rechazados), no el histórico de
    # cargas reemplazadas. Si falla, no se escribe Silver ni se mueve el
    # watermark: la siguiente ejecución vuelve a fallar hasta que alguien lo
    # revise (y el pipeline no llega a Gold ni al refresco del modelo). Los
    # rechazos sí quedan en la tabla de diagnóstico para saber qué falló.
    tasa = (n_rech - n_dup) / (n_val + n_rech) if (n_val + n_rech) else 0.0
    metricas = {"periodos": periodos, "filas_alcance": n_alcance, "validos": n_val,
                "rechazados": n_rech, "duplicados": n_dup, "tasa_rechazo": round(tasa, 4),
                # en VENTANA, las filas de cargas anteriores quedan reemplazadas
                "reemplazadas_por_carga_posterior": n_alcance - n_val - n_rech,
                # tendencia por mes para el monitoreo de volumen (D1 regla 8)
                "validos_por_periodo": {r[0]: r[1] for r in
                                        validos.groupBy("periodo_proceso").count().collect()},
                "watermark_anterior": str(wm_anterior), "watermark_nuevo": str(wm_nuevo)}
    if tasa > umbral_rechazo:
        guardar_diagnostico(rechazados.withColumn("_tasa_rechazo", F.lit(round(tasa, 4))),
                            TABLA_RECHAZOS_BLOQUEO)
        raise ValueError(f"BLOQUEADO: tasa de rechazo {tasa:.2%} > umbral "
                         f"{umbral_rechazo:.0%}. {metricas}")

    escribir(validos, TABLA_SILVER, periodos)
    escribir(rechazados, TABLA_RECHAZOS, periodos)
    # El watermark se mueve SOLO si ambas escrituras terminaron. Si algo falla
    # antes, la re-ejecución vuelve a tomar los mismos periodos (idempotente).
    guardar_watermark(spark, TABLA_BRONZE, wm_nuevo)

    return {"estado": "OK", **metricas}


# %%
# Ejecución (en Fabric __name__ == "__main__"; al importarlo en las pruebas no corre)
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
        bitacora("BLOQUEADO" if str(e).startswith("BLOQUEADO") else "FALLIDO", str(e)[:4000])
        raise          # la actividad del pipeline falla -> alerta y no sigue a Gold
