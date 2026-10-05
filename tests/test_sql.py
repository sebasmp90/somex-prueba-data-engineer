"""Prueba de las consultas T-SQL (A1, A2, A3) con datos sintéticos.
Las consultas se traducen T-SQL -> DuckDB con sqlglot y se ejecutan en DuckDB.
Los resultados se comparan contra un cálculo independiente en pandas."""
import re, datetime as dt
import duckdb, sqlglot, pandas as pd
from pathlib import Path

SQL = Path(__file__).resolve().parent.parent / "sql"
D = dt.date

ventas = pd.DataFrame([
    # Fecha,        Cli,  Prod, Zona, Kg,   Valor, Costo, _fecha_carga, _Archivo, _Id
    (D(2026,8,5),  "C1", "P1", "Z1", 100.0, 1000.0, 600.0, "2026-09-01", "f1", 1),
    (D(2026,8,5),  "C1", "P1", "Z1", 100.0, 1000.0, 600.0, "2026-09-02", "f2", 2),  # dup exacto
    (D(2026,8,5),  "C1", "P1", "Z1", 100.0, 1000.0, 600.0, "2026-09-03", "f3", 3),  # dup exacto (3a copia)
    (D(2026,8,5),  "C1", "P1", "Z1",  50.0,  500.0, 300.0, "2026-09-01", "f1", 4),  # dup probable
    (D(2026,8,20), "C2", "P2", "Z1",  10.0,    0.0,   5.0, "2026-09-01", "f1", 5),  # valor 0 -> margen% NULL
    (D(2026,8,21), "C9", "P99","Z2",  20.0,  400.0, 100.0, "2026-09-01", "f1", 6),  # cliente y producto huérfanos
    (D(2026,9,30), "C2", "P1", "Z1",  30.0,  300.0, 200.0, "2026-10-01", "f4", 7),  # fecha máxima
    (D(2026,6,22), "C3", "P1", "Z1",   5.0,   50.0,  20.0, "2026-07-01", "f0", 8),  # C3 100 días antes
    (D(2026,3,14), "C5", "P2", "Z2",   5.0,   70.0,  20.0, "2026-04-01", "f0", 9),  # C5 200 días antes
    (D(2025,8,26), "C4", "P2", "Z2",   5.0,   70.0,  20.0, "2025-09-01", "f0", 10), # C4 400 días antes
    (D(2026,6,1),  "C6", "P1", "Z1",   5.0,   50.0,  20.0, "2026-07-01", "f0", 11), # C6 inactivo
    (D(2026,9,1),  "C7", "P1", "Z1",   5.0,   50.0,  20.0, "2026-09-02", "f0", 12), # C7 29 días antes
    (D(2026,7,2),  "C8", "P1", "Z1",   5.0,   50.0,  20.0, "2026-07-03", "f0", 13), # C8 exactamente 90 días
], columns=["Fecha","IdCliente","IdProducto","IdZona","CantidadKg","ValorSubtotal",
            "CostoVariable","_fecha_carga","_archivo_origen","_fila_origen"])

clientes = pd.DataFrame([
    ("C1","Cliente 1","Retail","Medellín","Antioquia","Activo"),
    ("C2","Cliente 2",None,None,"Antioquia","Activo"),
    ("C3","Cliente 3","Mayorista","Envigado","Antioquia","Activo"),
    ("C4","Cliente 4","Retail","Bello","Antioquia","Activo"),
    ("C5","Cliente 5","Retail","Itagüí","Antioquia"," activo "),
    ("C6","Cliente 6","Retail","Medellín","Antioquia","Inactivo"),
    ("C7","Cliente 7","Retail","Medellín","Antioquia","Activo"),
    ("C8","Cliente 8","Retail","Medellín","Antioquia","Activo"),
], columns=["IdCliente","NombreCliente","Segmento","Municipio","Departamento","Estado"])

productos = pd.DataFrame([("P1","Prod 1","Cat A","Fam X","Activo"),("P2","Prod 2","Cat B","Fam Y","Activo")],
                         columns=["IdProducto","Producto","Categoria","Familia","Estado"])
zonas = pd.DataFrame([("Z1","Norte","Antioquia","Ana"),("Z2","Sur","Antioquia","Luis")],
                     columns=["IdZona","Zona","Macrozona","GerenteZona"])
presupuesto = pd.DataFrame([
    (2026,8,"Z1","P1", 200.0, 2000.0),
    (2026,8,"Z1","P2",   0.0,    0.0),   # presupuesto en cero -> cumplimiento NULL
    (2026,8,"Z2","P1",  50.0,  500.0),   # presupuesto sin ventas
], columns=["Año","Mes","IdZona","IdProducto","PresupuestoKg","PresupuestoValor"])

con = duckdb.connect()
con.execute("CREATE SCHEMA dbo")
con.execute("ATTACH ':memory:' AS lh_bronze"); con.execute("CREATE SCHEMA lh_bronze.dbo")
# Bronze guarda todo como texto: se simula, y una copia escribe "1000.00" en vez de "1000.0"
bronze = ventas.astype(str)
bronze.loc[bronze["_fila_origen"] == "2", "ValorSubtotal"] = "1000.00"
bronze["_fila_origen"] = bronze["_fila_origen"].astype(int)
con.register("tmp", bronze); con.execute("CREATE TABLE lh_bronze.dbo.erp_ventas AS SELECT * FROM tmp"); con.unregister("tmp")
for name, df in dict(Ventas=ventas, Clientes=clientes, Productos=productos,
                     Zonas=zonas, Presupuesto=presupuesto).items():
    con.register("tmp", df); con.execute(f"CREATE TABLE dbo.{name} AS SELECT * FROM tmp"); con.unregister("tmp")

def run(file):
    text = (SQL / file).read_text(encoding="utf-8")
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
    text = re.sub(r"--[^\n]*", "", text)
    out = []
    for stmt in [s for s in text.split(";") if s.strip()]:
        duck = sqlglot.transpile(stmt, read="tsql", write="duckdb")[0]
        out.append(con.execute(duck).df())
    return out

# ---------------- A1 ----------------
a1 = run("A1_consulta_comercial.sql")[0]
print("A1\n", a1.to_string(), "\n")
# Esperado independiente (pandas)
v = ventas.drop_duplicates(subset=list(ventas.columns[:7]))
v = v.assign(Anio=pd.to_datetime(v.Fecha).dt.year, Mes=pd.to_datetime(v.Fecha).dt.month)
g = v.groupby(["Anio","Mes","IdZona","IdProducto"], as_index=False)[["CantidadKg","ValorSubtotal","CostoVariable"]].sum()
p = presupuesto.rename(columns={"Año":"Anio"})
exp = g.merge(p, on=["Anio","Mes","IdZona","IdProducto"], how="outer")
assert len(a1) == len(exp), (len(a1), len(exp))
r = a1.set_index(["Anio","Mes","IdZona","IdProducto"])
z1p1 = r.loc[(2026,8,"Z1","P1")]
assert z1p1.KgVendidos == 150 and z1p1.ValorVentas == 1500          # dup exacto removido, probable conservado
assert z1p1.PresupuestoValor == 2000                                  # presupuesto NO duplicado
assert abs(float(z1p1.CumplimientoValorPct) - 0.75) < 1e-9
assert abs(float(z1p1.MargenPct) - 0.4) < 1e-9
z1p2 = r.loc[(2026,8,"Z1","P2")]
assert pd.isna(z1p2.MargenPct) and pd.isna(z1p2.CumplimientoKgPct)  # divisiones por cero -> NULL
z2p1 = r.loc[(2026,8,"Z2","P1")]
assert z2p1.ValorVentas == 0 and float(z2p1.CumplimientoValorPct) == 0  # presupuesto sin ventas
z2p99 = r.loc[(2026,8,"Z2","P99")]
assert z2p99.Producto == "NO ENCONTRADO EN MAESTRO" and pd.isna(z2p99.PresupuestoValor)
assert a1.ValorVentas.sum() == v.ValorSubtotal.sum()                 # cuadre total
assert a1.PresupuestoValor.sum() == presupuesto.PresupuestoValor.sum()
print("A1 OK: grano, no duplicación de presupuesto, nulls/ceros, huérfanos y cuadre de totales\n")

# ---------------- A2 ----------------
resumen, marcado, impacto = run("A2_calidad_duplicados.sql")
print("A2 resumen\n", resumen.to_string(), "\n\nA2 marcado\n",
      marcado[["_fila_origen","Fecha","IdCliente","CantidadKg","_fecha_carga","Accion","RequiereRevision"]].to_string(),
      "\n\nA2 impacto\n", impacto.to_string(), "\n")
assert len(resumen) == 1 and resumen.Ocurrencias[0] == 3 and resumen.ValorInflado[0] == 2000
m = marcado.set_index("_fila_origen")
assert m.Accion[3] == "CONSERVAR"           # se conserva la carga más reciente
assert m.Accion[1] == m.Accion[2] == "DESCARTAR"
assert m.Accion[4] == "CONSERVAR" and m.RequiereRevision[4] == 1   # probable: no se borra, se revisa
assert m.RequiereRevision.eq(1).all()        # toda la llave queda marcada para revisión
assert impacto.ValorConDuplicados[0] - impacto.ValorSinDuplicados[0] == 2000
print("A2 OK: detecta exactos, conserva la carga más reciente, separa probables\n")

# ---------------- A3 ----------------
a3 = run("A3_clientes_sin_ventas_recientes.sql")[0]
print("A3\n", a3.to_string(), "\n")
assert sorted(a3.IdCliente) == ["C3","C5","C8"], sorted(a3.IdCliente)
# C3 100 días, C5 200 días, C8 exactamente 90 días (fuera de la ventana (ref-90, ref])
# C4 >12 meses, C6 inactivo, C7 venta reciente, C1/C2 venta reciente -> excluidos
print("A3 OK: ventana 12m/90d, estado normalizado, bordes correctos")
print("\nTODAS LAS PRUEBAS SQL PASARON")
