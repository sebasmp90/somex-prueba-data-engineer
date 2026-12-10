# Prueba técnica · Ingeniero/a de Datos – Somex S.A.S.

[![Pruebas](https://github.com/sebasmp90/somex-prueba-data-engineer/actions/workflows/tests.yml/badge.svg)](https://github.com/sebasmp90/somex-prueba-data-engineer/actions/workflows/tests.yml)

> **English:** Data Engineer technical assessment for Somex: a commercial data warehouse on Microsoft Fabric with a medallion architecture, idempotent incremental PySpark, a star schema with SCD2 dimensions, data-quality SQL and ERP reconciliation, tested automatically with GitHub Actions.

**Candidato:** Sebastián Muñoz Palacio · **Entrega:** octubre de 2026

Solución al caso de Data Warehouse comercial en **Microsoft Fabric**. Las respuestas completas, los supuestos y la justificación de cada decisión están en el documento:

📄 **[docs/Prueba_Tecnica_Ingeniero_Datos_Sebastian_Munoz.pdf](docs/Prueba_Tecnica_Ingeniero_Datos_Sebastian_Munoz.pdf)** (también en [Word](docs/Prueba_Tecnica_Ingeniero_Datos_Sebastian_Munoz.docx))

---

## Resumen de la solución

Arquitectura medallón (Bronze → Silver → Gold) sobre Lakehouses Delta en OneLake, transformaciones en PySpark, un modelo estrella con dimensiones históricas (SCD2) y un modelo semántico Direct Lake para Power BI.

- **Cada número se puede explicar:** Bronze es inmutable y cada fila conserva su lote, archivo y fila de origen.
- **Re-ejecutar no daña nada:** las cargas reemplazan periodos completos (`replaceWhere`) y el watermark se mueve solo al final.
- **Se agrega antes de cruzar:** ventas y presupuesto se comparan a la misma granularidad y por dimensiones compartidas.
- **Un pipeline "exitoso" no garantiza un dato correcto:** reglas de calidad bloqueantes y una conciliación contra el ERP deciden si se refresca el modelo.

### Arquitectura (B2)

![Arquitectura](diagramas/arquitectura.png)

### Modelo dimensional (B1)

![Modelo dimensional](diagramas/modelo_dimensional.png)

---

## Contenido del repositorio

| Ruta | Sección | Contenido |
|---|---|---|
| [`sql/A1_consulta_comercial.sql`](sql/A1_consulta_comercial.sql) | A1 | Ventas vs. presupuesto por Año-Mes-Zona-Producto, sin duplicar el presupuesto |
| [`sql/A2_calidad_duplicados.sql`](sql/A2_calidad_duplicados.sql) | A2 | Duplicados exactos y probables, y regla de conservación |
| [`sql/A3_clientes_sin_ventas_recientes.sql`](sql/A3_clientes_sin_ventas_recientes.sql) | A3 | Clientes activos sin ventas en los últimos 90 días |
| [`sql/E_consultas_diagnostico.sql`](sql/E_consultas_diagnostico.sql) | E | Consultas de diagnóstico del incidente: fan-out, versiones vigentes y diferencia diaria contra el ERP |
| [`pyspark/nb_silver_ventas.py`](pyspark/nb_silver_ventas.py) | C1, C2 | Notebook Fabric: transformación a Silver e incremental idempotente |
| [`diagramas/`](diagramas) | B1, B2 | Diagramas en PNG y SVG |
| [`tests/`](tests) | — | Pruebas automatizadas con datos sintéticos que reproducen los problemas del caso |
| [`docs/`](docs) | A–E | Documento de respuestas |

## Pruebas

Las consultas y el notebook se prueban con datos sintéticos que incluyen duplicados, claves huérfanas, fechas inválidas, devoluciones, divisiones por cero, correcciones tardías del ERP y re-ejecuciones. **GitHub Actions las corre en cada cambio** con Spark 3.5, la misma versión mayor del runtime de Fabric 1.3 (ver la pestaña *Actions*).

| Prueba | Qué verifica |
|---|---|
| `tests/test_sql.py` | A1: no duplicación del presupuesto, divisiones por cero y cuadre de totales · A2: detección, regla de conservación, fechas dd/MM/yyyy e ISO con hora, y fechas inválidas que no se agrupan · A3: ventanas de 12 meses / 90 días, casos de borde y notas crédito · E: fan-out, versiones vigentes, traslapes y diferencia diaria |
| `tests/test_pyspark.py` | 9 escenarios: primera carga (con devoluciones y fechas inválidas) · idempotencia (re-ejecución, reproceso forzado, falla antes del watermark) · corrección y anulación tardías · maestro que llega tarde · modo APPEND · compatibilidad Spark 3.5 y control bloqueante con diagnóstico · fila fuera de la ventana del lote · mes anulado y guarda de volumen · dos lotes nuevos incompletos, lote sin ventana y lotes con la misma hora de carga |

Para ejecutarlas localmente (Python 3.11 y Java 17):

```bash
pip install -r requirements.txt
python tests/test_sql.py
python tests/test_pyspark.py
```

**Uso en Fabric:** `pyspark/nb_silver_ventas.py` está dividido en celdas con marcas `# %%`, y la celda de parámetros lleva la etiqueta `parameters`. Para importarlo como notebook: `jupytext --to ipynb pyspark/nb_silver_ventas.py`; en Fabric se confirma la celda con *Toggle parameter cell*.

> Las consultas T-SQL se ejecutan en las pruebas traduciéndolas automáticamente a DuckDB con `sqlglot`. Delta Lake no está disponible en el entorno de pruebas, así que la escritura `replaceWhere` y el `MERGE` del watermark se emulan con la misma semántica; son lo primero por validar en Fabric, donde se usa Delta nativo.

---

Los iconos de productos de la Figura 2 son los iconos oficiales de Microsoft Fabric del paquete [`@fabric-msft/svg-icons`](https://www.npmjs.com/package/@fabric-msft/svg-icons) (Microsoft, licencia MIT).
