"""Pruebas de nb_silver_ventas.py con Spark local.
Delta Lake no está disponible en este entorno de prueba, así que la escritura
`replaceWhere` se emula en memoria con la MISMA semántica (borra los periodos
indicados y escribe los nuevos). La lógica de transformación e
incrementalidad es exactamente la del notebook."""
import os, sys, time, datetime as dt
# Zona horaria fija ANTES de iniciar Spark: las fechas de carga de prueba se
# crean sin zona horaria y deben interpretarse igual en cualquier servidor
# (GitHub Actions corre en UTC).
os.environ["TZ"] = "America/Bogota"
time.tzset()
from pathlib import Path
from decimal import Decimal
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "pyspark"))
import nb_silver_ventas as nb

spark = (SparkSession.builder.master("local[2]").appName("test")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "America/Bogota")
         # Simula los valores por defecto de Spark 3.5 / Fabric Runtime 1.3
         .config("spark.sql.legacy.timeParserPolicy", "EXCEPTION")
         .config("spark.sql.ansi.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# ---------- Emulación de Lakehouse ----------
for k in ["BRONZE", "CLIENTES", "PRODUCTOS", "ZONAS", "SILVER", "RECHAZOS", "RECHAZOS_BLOQUEO"]:
    setattr(nb, f"TABLA_{k}", k.lower())
STORE, WM = {}, {}
nb.leer_watermark = lambda s, t: WM.get(t)
nb.guardar_watermark = lambda s, t, v: WM.__setitem__(t, v)
nb.guardar_diagnostico = lambda df, t: STORE.setdefault(t, []).extend(r.asDict() for r in df.collect())

def escribir_emulado(df, tabla, periodos):
    nuevos = [r.asDict() for r in df.collect()]
    viejos = [r for r in STORE.get(tabla, []) if r["periodo_proceso"] not in periodos]
    STORE[tabla] = viejos + nuevos

BRONZE_COLS = ["Fecha","IdCliente","IdProducto","IdZona","CantidadKg","ValorSubtotal",
               "CostoVariable","_id_lote","_fecha_carga","_archivo_origen","_fila_origen",
               "_periodo_desde","_periodo_hasta"]
INT_COLS = {"_fila_origen", "_periodo_desde", "_periodo_hasta"}
BRONZE = []
def refrescar_bronze():
    spark.createDataFrame(BRONZE, ",".join(
        f"{c} {'timestamp' if c == '_fecha_carga' else 'int' if c in INT_COLS else 'string'}"
        for c in BRONZE_COLS)).createOrReplaceTempView("bronze")

def cargar_lote(lote, fecha_carga, filas, ventana=(None, None)):
    """ventana = (AAAAMM desde, AAAAMM hasta) declarada en la tabla de control."""
    ts = dt.datetime.fromisoformat(fecha_carga)
    for i, f in enumerate(filas, 1):
        BRONZE.append((*f, lote, ts, f"{lote}.csv", i, *ventana))
    refrescar_bronze()

def maestros(clientes):
    spark.createDataFrame([(c, "Activo") for c in clientes], "IdCliente string, Estado string").createOrReplaceTempView("clientes")
    spark.createDataFrame([("P1",), ("P2",)], "IdProducto string").createOrReplaceTempView("productos")
    spark.createDataFrame([("Z1",), ("Z2",)], "IdZona string").createOrReplaceTempView("zonas")

def run(**kw):
    kw.setdefault("umbral_rechazo", 1.0)   # los escenarios prueban lógica con muchos errores a propósito
    kw.setdefault("umbral_caida", 1.0)     # la guarda de volumen se prueba aparte (escenario 8)
    r = nb.procesar_incremental(spark, escribir=escribir_emulado, id_ejecucion="test", **kw)
    print("  ->", {k: r[k] for k in r if k in ("estado","periodos","filas_alcance","validos","rechazados","reemplazadas_por_carga_posterior")})
    return r

def silver():   return sorted(STORE.get("silver", []),   key=lambda r: (str(r["Fecha"]), r["IdCliente"], r["_hash_negocio"]))
def rechazos(): return sorted(STORE.get("rechazos", []), key=lambda r: (r["_id_lote"], r["_fila_origen"]))
def snapshot(): return ([(r["_hash_negocio"], r["periodo_proceso"]) for r in silver()],
                        [(r["_id_lote"], r["_fila_origen"], r["motivos_rechazo"]) for r in rechazos()])

maestros(["C1", "C2", "C3"])

# ======================= Escenario 1: primera carga =======================
print("Escenario 1: primera carga (julio y agosto)")
cargar_lote("L1", "2026-09-01 02:00:00", ventana=(202607, 202609), filas=[
    ("2026-07-10", "C1", "P1", "Z1", "100", "1000", "600"),
    ("2026-08-05", "C1", "P1", "Z1", "100", "1000", "600"),
    ("2026-08-05", "C1", "P1", "Z1", "100.0", "1000.00", "600"),   # duplicado exacto (tras tipar)
    ("05/08/2026", "c2 ", "P2", "Z1", "10", "0", "5"),             # otro formato, clave sucia, valor 0
    ("2026-08-07", "C9", "P1", "Z2", "20", "400", "100"),          # cliente no existe
    ("2026-13-45", "C1", "P1", "Z1", "5", "50", "20"),             # fecha inválida
    ("2026-08-09", "C1", "P2", "Z1", "abc", "50", "20"),           # cantidad no numérica
    ("2026-08-10", "",   "P2", "Z1", "5", "-50", "20"),            # clave nula + signos opuestos
    ("2026-09-20", "C1", "P1", "Z1", "5", "50", "20"),             # fecha futura vs carga
    ("2026-14-01", "C1", "P1", "Z1", "5", "50", "20"),             # otra fecha inválida, mismas medidas que la fila 6
    ("2026-08-12", "C1", "P1", "Z1", "-2", "-20", "-12"),          # devolución: todo en negativo, es válida
])
r = run()
assert r["periodos"] == [202607, 202608, 202609]
s = silver(); rj = {(x["_fila_origen"]): x for x in rechazos()}
assert len(s) == 4, len(s)
assert {x["_fila_origen"] for x in rechazos()} == {3, 5, 6, 7, 8, 9, 10}   # dentro del mismo archivo se conserva la primera fila
assert rj[3]["motivos_rechazo"] == "DUPLICADO_EXACTO" and rj[3]["tipo_rechazo"] == "DUPLICADO"
assert rj[5]["tipo_rechazo"] == "INTEGRIDAD_REFERENCIAL"
assert rj[6]["motivos_rechazo"] == "FECHA_FORMATO_INVALIDO" and rj[6]["periodo_proceso"] == 202609
# dos fechas inválidas distintas quedan en NULL pero NO se agrupan como duplicado
assert rj[10]["motivos_rechazo"] == "FECHA_FORMATO_INVALIDO" and rj[6]["tipo_rechazo"] == rj[10]["tipo_rechazo"] == "ESTRUCTURAL"
assert rj[7]["motivos_rechazo"] == "CANTIDAD_NO_NUMERICA"
assert set(rj[8]["motivos_rechazo"].split(",")) == {"SIGNO_INCOHERENTE", "CLAVE_NULA"}
assert rj[9]["motivos_rechazo"] == "FECHA_FUTURA"
c2 = [x for x in s if x["IdCliente"] == "C2"][0]
assert c2["Fecha"] == dt.date(2026, 8, 5) and c2["MargenPct"] is None and c2["MargenValor"] == Decimal("-5.00")
c1 = [x for x in s if x["Fecha"] == dt.date(2026, 8, 5) and x["IdCliente"] == "C1"][0]
assert c1["MargenPct"] == Decimal("0.4000") and c1["AnioMes"] == 202608
dev = [x for x in s if x["CantidadKg"] < 0][0]
assert dev["MargenValor"] == Decimal("-8.00") and dev["MargenPct"] == Decimal("0.4000")
assert r["filas_alcance"] == r["validos"] + r["rechazados"]
print("  OK: tipos, fechas multi-formato, claves sucias, duplicados, huérfanos, devoluciones, margen seguro, AñoMes")

# ======================= Escenario 2: idempotencia =======================
print("Escenario 2: re-ejecución sin datos nuevos y reproceso forzado")
antes = snapshot()
assert run()["estado"] == "SIN_CAMBIOS"
run(forzados="202607,202608,202609")
assert snapshot() == antes
WM.clear()                     # simula falla DESPUÉS de escribir y ANTES del watermark
run()
assert snapshot() == antes
print("  OK: re-ejecutar no duplica ni cambia el resultado")

# ======================= Escenario 3: actualización tardía =======================
print("Escenario 3: re-extracción de agosto con corrección y anulación + septiembre nuevo")
cargar_lote("L2", "2026-09-15 02:00:00", ventana=(202608, 202609), filas=[
    ("2026-08-05", "C1", "P1", "Z1", "100", "1100", "600"),  # corrección de valor (1000 -> 1100)
    ("2026-08-05", "C2", "P2", "Z1", "10", "0", "5"),
    # la venta de C9 del 7-ago ya no viene: fue anulada en el ERP
    ("2026-09-12", "C3", "P2", "Z2", "8", "80", "40"),
])
julio_antes = [x["_hash_negocio"] for x in silver() if x["periodo_proceso"] == 202607]
r = run()
assert r["periodos"] == [202608, 202609]          # julio NO se toca
ago = [x for x in silver() if x["periodo_proceso"] == 202608]
assert sum(x["ValorSubtotal"] for x in ago) == Decimal("1100.00") and len(ago) == 2
assert all(x["_id_lote"] == "L2" for x in ago)
assert [x["_hash_negocio"] for x in silver() if x["periodo_proceso"] == 202607] == julio_antes
assert not [x for x in rechazos() if x["periodo_proceso"] == 202608]   # el huérfano anulado desaparece
sep_rech = [(x["_id_lote"], x["motivos_rechazo"]) for x in rechazos() if x["periodo_proceso"] == 202609]
# la fila sin fecha válida de L1 se conserva como evidencia; la de fecha futura
# de L1 queda reemplazada por la foto de septiembre que trae L2
assert sep_rech == [("L1", "FECHA_FORMATO_INVALIDO")] * 2, sep_rech
print("  OK: la carga más reciente del mes manda; meses no afectados quedan intactos")

# ======================= Escenario 4: maestro que llega tarde =======================
print("Escenario 4: cliente huérfano que luego aparece en el maestro")
# En modo VENTANA cada extracción trae la foto completa del mes: L3 repite la venta de C3
cargar_lote("L3", "2026-09-16 02:00:00", ventana=(202609, 202609), filas=[("2026-09-12", "C3", "P2", "Z2", "8", "80", "40"),
                                          ("2026-09-14", "C10", "P1", "Z1", "3", "30", "10")])
run()
assert any(x["IdCliente_raw"] == "C10" and x["motivos_rechazo"] == "CLIENTE_NO_EXISTE" for x in rechazos())
assert any(x["IdCliente"] == "C3" and x["_id_lote"] == "L3" for x in silver())
maestros(["C1", "C2", "C3", "C10"])
run(forzados="202609")
assert any(x["IdCliente"] == "C10" for x in silver())
assert not any(x["IdCliente_raw"] == "C10" for x in rechazos())
print("  OK: reprocesar el periodo recupera el registro y limpia el rechazo")

# ======================= Escenario 5: modo APPEND =======================
print("Escenario 5: modo APPEND consolida todas las cargas")
STORE.clear(); WM.clear(); BRONZE.clear()
cargar_lote("A1", "2026-09-01 02:00:00", [("2026-08-01", "C1", "P1", "Z1", "1", "10", "5")])
cargar_lote("A2", "2026-09-02 02:00:00", [("2026-08-02", "C1", "P1", "Z1", "2", "20", "5"),
                                          ("2026-08-01", "C1", "P1", "Z1", "1", "10", "5")])  # reenvío
run(modo="APPEND")
assert len(silver()) == 2 and [x["_id_lote"] for x in rechazos()] == ["A1"]  # se queda la carga más reciente
print("  OK")

# ===== Escenario 6: fecha con hora (Spark 3.5), lote en varios archivos y control bloqueante =====
print("Escenario 6: compatibilidad Spark 3.5, lote multi-archivo y control bloqueante")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "EXCEPTION")
try:
    spark.sql("SELECT try_to_timestamp('2026-08-15 10:30:00', 'yyyy-MM-dd') AS t").collect()
    print("  (este Spark no lanza la excepción de Spark 3.5; igual se verifica la configuración)")
except Exception as e:
    print("  Sin configurar_sesion, Spark lanza:", type(e).__name__, "-> por eso el notebook fija CORRECTED")
STORE.clear(); WM.clear(); BRONZE.clear()
ts1, ts2 = dt.datetime(2026, 9, 1, 2, 0), dt.datetime(2026, 9, 1, 2, 7)    # mismo lote, 2 archivos
BRONZE.extend([
    ("2026-08-15 10:30:00", "C1", "P1", "Z1", "1", "10", "5", "M1", ts1, "M1_a.csv", 1, 202608, 202608),
    ("2026-08-16",          "C2", "P1", "Z1", "2", "20", "5", "M1", ts2, "M1_b.csv", 1, 202608, 202608),
])
cargar_lote("M0", "2026-08-31 02:00:00", [])   # solo refresca la vista
r = run()
assert spark.conf.get("spark.sql.legacy.timeParserPolicy") == "CORRECTED"
assert spark.conf.get("spark.sql.session.timeZone") == "America/Bogota"
assert len(silver()) == 2, "el lote M1 completo debe quedar vigente aunque sus archivos tengan horas distintas"
assert {x["Fecha"] for x in silver()} == {dt.date(2026, 8, 15), dt.date(2026, 8, 16)}
# Formatos de fecha como los serializa SQL Server; con basura al final no se acepta
fechas = ["2026-08-15T10:30:00", "2026-08-15 10:30:00.000", "2026-08-15 10:30:00.0000000",
          "2026-08-15", "15/08/2026", "20260815", "2026-08-15 basura"]
prueba = spark.createDataFrame(
    [(i, f, "C1", "P1", "Z1", "1", "1", "1", dt.datetime(2026, 9, 1)) for i, f in enumerate(fechas)],
    "i int, Fecha string, IdCliente string, IdProducto string, IdZona string, CantidadKg string, "
    "ValorSubtotal string, CostoVariable string, _fecha_carga timestamp")
leidas = [r["Fecha"] for r in nb.tipar(prueba).orderBy("i").collect()]
assert leidas == [dt.date(2026, 8, 15)] * 6 + [None], leidas
wm_antes, silver_antes = dict(WM), silver()
cargar_lote("M2", "2026-09-02 02:00:00", ventana=(202608, 202608), filas=[("2026-08-15", "C1", "P1", "Z1", "1", "10", "5"),
                                          ("2026-08-16", "C9", "P1", "Z1", "x", "20", "5")])  # 50 % malo
try:
    run(umbral_rechazo=0.05); raise AssertionError("debió bloquear")
except ValueError as e:
    assert "BLOQUEADO" in str(e)
assert WM == wm_antes and silver() == silver_antes   # Silver intacto, watermark intacto
diag = STORE.get("rechazos_bloqueo", [])           # pero los rechazos quedan para diagnóstico
assert [(x["_id_lote"], x["motivos_rechazo"]) for x in diag] == [("M2", "CANTIDAD_NO_NUMERICA,CLIENTE_NO_EXISTE")], diag
print("  OK: fechas con hora (también con 'T' y fracción) en Spark 3.5, vigencia por lote, el control bloquea antes de escribir y deja diagnóstico")

# ===== Escenario 7: fila de julio colada en la extracción de agosto-septiembre =====
print("Escenario 7: una fila fuera de la ventana declarada no reemplaza el mes")
STORE.clear(); WM.clear(); BRONZE.clear()
julio = [(f"2026-07-{d:02d}", "C1", "P1", "Z1", "1", "10", "5") for d in range(1, 21)]
cargar_lote("J1", "2026-08-01 02:00:00", ventana=(202607, 202607), filas=julio)
run()
cargar_lote("J2", "2026-09-01 02:00:00", ventana=(202608, 202609), filas=[
    ("2026-08-10", "C2", "P1", "Z1", "1", "10", "5"),
    ("2026-07-05", "C1", "P1", "Z1", "1", "10", "5"),   # colada: idéntica a una de J1
])
run()
jul = [x for x in silver() if x["periodo_proceso"] == 202607]
assert len(jul) == 20 and all(x["_id_lote"] == "J1" for x in jul), len(jul)
fuera = [x for x in rechazos() if x["motivos_rechazo"] == "FUERA_DE_VENTANA"]
assert len(fuera) == 1 and fuera[0]["_id_lote"] == "J2" and fuera[0]["tipo_rechazo"] == "ESTRUCTURAL"
print("  OK: julio conserva sus 20 filas; la fila colada se rechaza como FUERA_DE_VENTANA")

# ===== Escenario 8: mes anulado por completo y guarda de volumen =====
print("Escenario 8: lote que deja un mes vacío -> la guarda bloquea; aprobado, el mes queda vacío")
STORE.clear(); WM.clear(); BRONZE.clear()
cargar_lote("K1", "2026-09-01 02:00:00", ventana=(202608, 202608), filas=[
    (f"2026-08-{d:02d}", "C1", "P1", "Z1", "1", "10", "5") for d in range(1, 4)])
run()
cargar_lote("K2", "2026-10-01 02:00:00", ventana=(202608, 202609), filas=[
    ("2026-09-03", "C1", "P1", "Z1", "1", "10", "5")])   # agosto ya no trae filas
wm_antes, silver_antes = dict(WM), silver()
try:
    run(umbral_caida=0.30); raise AssertionError("debió bloquear por caída de volumen")
except ValueError as e:
    assert "caída de volumen" in str(e) and "202608" in str(e)
assert WM == wm_antes and silver() == silver_antes
r = run()          # relanzado con aprobación (umbral_caida = 1.0)
assert 202608 in r["periodos"]                      # el mes vacío se reprocesa por la ventana declarada
assert not [x for x in silver() if x["periodo_proceso"] == 202608]
assert len([x for x in silver() if x["periodo_proceso"] == 202609]) == 1
run(forzados="202608")                              # reproceso forzado del mes anulado
assert not [x for x in silver() if x["periodo_proceso"] == 202608], "el mes anulado no debe reaparecer"
print("  OK: caída de volumen bloqueada antes de escribir; con aprobación, agosto queda vacío, también al forzarlo")

# ===== Escenario 9: dos lotes nuevos incompletos y lote sin ventana =====
print("Escenario 9: la guarda compara contra lo publicado en Silver; lote sin ventana; dos lotes con la misma hora")
STORE.clear(); WM.clear(); BRONZE.clear()
cargar_lote("G1", "2026-09-01 02:00:00", ventana=(202608, 202608), filas=[
    (f"2026-08-{d:02d}", "C1", "P1", "Z1", "1", "10", "5") for d in range(1, 11)])
run()
cargar_lote("G2", "2026-09-02 02:00:00", ventana=(202608, 202608), filas=[("2026-08-01", "C1", "P1", "Z1", "1", "10", "5")])
cargar_lote("G3", "2026-09-03 02:00:00", ventana=(202608, 202608), filas=[("2026-08-01", "C1", "P1", "Z1", "1", "10", "5")])
try:      # G3 (1 fila) frente a G1 (10 filas, lo publicado), no frente a G2
    run(umbral_caida=0.30); raise AssertionError("debió bloquear por caída de volumen")
except ValueError as e:
    assert "'filas_lote_anterior': 10" in str(e), str(e)
STORE.clear(); WM.clear(); BRONZE.clear()
cargar_lote("S1", "2026-09-01 02:00:00", filas=[("2026-08-01", "C1", "P1", "Z1", "1", "10", "5")])
try:
    run(); raise AssertionError("debió bloquear: lote sin ventana declarada")
except ValueError as e:
    assert "sin ventana" in str(e)
assert not STORE and not WM
STORE.clear(); WM.clear(); BRONZE.clear()        # dos lotes con la misma _fecha_carga para agosto
cargar_lote("T1", "2026-09-01 02:00:00", ventana=(202608, 202608), filas=[
    ("2026-08-01", "C1", "P1", "Z1", "1", "10", "5"), ("2026-08-02", "C1", "P1", "Z1", "1", "10", "5")])
cargar_lote("T2", "2026-09-01 02:00:00", ventana=(202608, 202608), filas=[
    ("2026-08-01", "C1", "P1", "Z1", "1", "10", "5"), ("2026-08-03", "C1", "P1", "Z1", "1", "10", "5")])
run()
ago = silver()
assert len(ago) == 2 and all(x["_id_lote"] == "T2" for x in ago), [(x["Fecha"], x["_id_lote"]) for x in ago]
print("  OK: lotes nuevos incompletos contra lo publicado; lote sin ventana bloqueado; empate de hora resuelto por lote")
print("\nTODAS LAS PRUEBAS PYSPARK PASARON")
spark.stop()
