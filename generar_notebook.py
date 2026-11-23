import nbformat as nbf
nb = nbf.v4.new_notebook()
C=[]
def md(s): C.append(nbf.v4.new_markdown_cell(s.strip()))
def code(s): C.append(nbf.v4.new_code_cell(s.strip()))

md("""# Entrega RDD: Ejercicios Prácticos, Proyecto y Reflexión
**Tema:** Fundamentos de RDD en Spark (PySpark)

Contenido: 8 ejercicios prácticos, el proyecto *Análisis de Calificaciones* y la pregunta de reflexión RDD vs DataFrame.""")
code("""from pyspark.sql import SparkSession
import os, shutil

spark = SparkSession.builder.master("local[4]").appName("EntregaRDD").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext
print("Spark", spark.version)""")

md("## Checkpoint 3 (ejercicios de completar código)")
code("""precios_usd = sc.parallelize([10, 25, 40, 5, 100, 15])
precios_altos = precios_usd.filter(lambda x: x >= 20)
precios_eur = precios_altos.map(lambda x: x * 0.9)
print(precios_eur.collect())  # [22.5, 36.0, 90.0]""")
md("> Nota: con los datos de la página (`[10, 25, 40, 5, 100, 15]`) y el filtro ≥ 20 salen 3 valores (25, 40, 100). El `13.5` del comentario original corresponde a 15, que no cumple ≥ 20.")
code("""compras = sc.parallelize(['Leche,Huevos,Pan', 'Manzanas,Peras'])
productos = compras.flatMap(lambda linea: linea.split(","))
print(productos.collect())""")

md("## Ejercicio 1: Word Count básico")
code("""texto = ["hola mundo", "hola spark", "mundo spark"]
conteo = (sc.parallelize(texto)
            .flatMap(lambda l: l.split(" "))
            .map(lambda p: (p, 1))
            .reduceByKey(lambda a, b: a + b))
print(sorted(conteo.collect()))""")

md("## Ejercicio 2: Análisis de ventas")
code("""ventas = sc.parallelize([("Madrid", 100), ("Barcelona", 200), ("Madrid", 50)])

# 1. Suma por ciudad
suma = ventas.reduceByKey(lambda a, b: a + b)
print("1. Suma por ciudad:", suma.collect())

# 2. Ciudades con ventas > 100
mayores = suma.filter(lambda kv: kv[1] > 100)
print("2. Ventas > 100:", mayores.collect())

# 3. Orden de mayor a menor
orden = mayores.sortBy(lambda kv: kv[1], ascending=False)
print("3. Ordenado:", orden.collect())""")

md("## Ejercicio 3: Filtrado y transformación")
code("""usd = sc.parallelize([10, 25, 40, 5, 100, 15])
eur = usd.filter(lambda x: x >= 20).map(lambda x: x * 0.9)
print(eur.collect())""")

md("## Ejercicio 4: Procesamiento de CSV")
code("""lineas = sc.parallelize(["Leche,Huevos,Pan", "Manzanas,Peras", "Leche,Chocolate"])
productos = lineas.flatMap(lambda l: l.split(","))
print("Aplanado :", productos.collect())
unicos = productos.distinct()
print("Únicos   :", sorted(unicos.collect()))
print("Cantidad de productos únicos:", unicos.count())""")

md("## Ejercicio 5: Análisis de logs")
code("""log = \"\"\"192.168.1.1,10:00,GET,/index
192.168.1.2,10:01,POST,/login
192.168.1.1,10:02,GET,/imagen.jpg
\"\"\"
os.makedirs("datos", exist_ok=True)
with open("datos/access.log", "w") as f:
    f.write(log)

# 1. Cargar el archivo
rdd_log = sc.textFile("datos/access.log")
print("1. Líneas:", rdd_log.collect())

# 2. Peticiones por IP
por_ip = (rdd_log.map(lambda l: (l.split(",")[0], 1))
                 .reduceByKey(lambda a, b: a + b))
print("2. Peticiones por IP:", por_ip.collect())

# 3. IPs con más de 1 petición
repetidas = por_ip.filter(lambda kv: kv[1] > 1)
print("3. IPs con >1 petición:", repetidas.collect())

# 4. Guardar en texto
salida = "datos/salida_ips"
shutil.rmtree(salida, ignore_errors=True)
repetidas.coalesce(1).saveAsTextFile(salida)
print("4. Archivos:", sorted(os.listdir(salida)))
print("   Contenido:", open(os.path.join(salida, "part-00000")).read().strip())""")

md("## Ejercicio 6: Pipeline y shuffle")
code("""ventas = sc.parallelize([("Madrid", 100), ("Barcelona", 200), ("Madrid", 50), ("Valencia", 50)])
resultado = (ventas
    .filter(lambda kv: kv[1] >= 60)              # 1. descarta ventas < 60
    .reduceByKey(lambda a, b: a + b)             # 2. suma por ciudad (wide: shuffle)
    .sortBy(lambda kv: kv[1], ascending=False))  # 3. orden descendente (wide: shuffle)
print(resultado.collect())""")
md("""**Análisis:** `filter` es *narrow* (sin shuffle). `reduceByKey` y `sortBy` son *wide* y provocan shuffle. Valencia (50) y la venta de Madrid de 50 se descartan por ser < 60, por eso Madrid queda con 100.""")
code("""print(resultado.toDebugString().decode())""")

md("## Ejercicio 7: map vs flatMap")
code("""frases = sc.parallelize(["Hola mundo", "Apache Spark es guay"])
m = frases.map(lambda f: f.split(" "))
fm = frases.flatMap(lambda f: f.split(" "))
print("map     :", m.collect())
print("flatMap :", fm.collect())
print("Elementos -> map:", m.count(), "| flatMap:", fm.count())""")
md("""1. `map` devuelve **una lista por frase** (RDD de listas, 2 elementos): relación 1→1.
2. `flatMap` **aplana** el resultado: un RDD de palabras sueltas (6 elementos): relación 1→N.""")

md("## Ejercicio 8: Optimización")
md("""Si un RDD se reutiliza 5 veces, cada acción recalcula todo su linaje desde cero (lazy evaluation). Se debe **persistirlo** con `cache()` / `persist()` para calcularlo una sola vez y reutilizarlo desde memoria. Al terminar, `unpersist()` libera memoria.""")
code("""from pyspark import StorageLevel
import time

base = sc.parallelize(range(1, 2_000_001), 8).map(lambda x: (x % 100, x * 2)).filter(lambda kv: kv[1] % 3 == 0)

def cinco_usos(r):
    t = time.time()
    r1 = r.count(); r2 = r.map(lambda kv: kv[1]).sum()
    r3 = r.keys().distinct().count(); r4 = r.values().max(); r5 = r.values().min()
    return (r1, r2, r3, r4, r5), time.time() - t

res_sin, t_sin = cinco_usos(base)
base.cache()
res_con, t_con = cinco_usos(base)
print("Resultados iguales:", res_sin == res_con, res_con)
print(f"Sin cache: {t_sin:.2f}s | Con cache: {t_con:.2f}s")
base.unpersist();""")

md("""# Proyecto Práctico: Análisis de Calificaciones

Se unifican tres archivos sucios (`nombre,nota`) y se genera un informe estadístico solo con RDDs (parseo, tuplas, `reduceByKey`, operaciones de conjuntos). Los datos de la página son los de los tres archivos; añadimos además algunas líneas "sucias" (espacios, mayúsculas, notas con coma, líneas vacías o inválidas) para demostrar la limpieza.""")
code("""os.makedirs("datos", exist_ok=True)
archivos = {
 "notas_mates.txt":  "Angel,6\\nMaria,2\\nRamon,4.5\\n",
 "notas_fisica.txt": "Angel,9\\nMaria,3\\n",
 "notas_ingles.txt": "Angel,4\\nMaria,6\\n",
}
for n, c in archivos.items():
    open(f"datos/{n}", "w").write(c)

# Archivo sucio de demostración (no entra en el informe principal)
sucio = "  angel , 7,5 \\n\\nMARIA;8\\nLuis,abc\\nRamon,11\\nSara,5\\n"
open("datos/notas_sucias_demo.txt", "w").write(sucio)
print("Archivos:", sorted(os.listdir("datos")))""")

md("### 1. Carga y limpieza")
code("""import re

def parsear(linea):
    \"\"\"Devuelve [(Nombre, nota)] o [] si la línea es inválida (se usa con flatMap).\"\"\"
    l = linea.strip()
    if not l:
        return []
    partes = re.split(r"[;,]", l, maxsplit=1)   # separa por el 1er separador; "7,5" queda como nota decimal
    if len(partes) != 2:
        return []
    nombre, nota = partes[0].strip().title(), partes[1].strip().replace(",", ".")
    try:
        n = float(nota)
    except ValueError:
        return []
    if not 0 <= n <= 10:
        return []
    return [(nombre, n)]

# Demostración con el archivo sucio
print("Limpieza demo:", sc.textFile("datos/notas_sucias_demo.txt").flatMap(parsear).collect())""")

code("""def cargar(nombre):
    return sc.textFile(f"datos/{nombre}").flatMap(parsear)

mates, fisica, ingles = cargar("notas_mates.txt"), cargar("notas_fisica.txt"), cargar("notas_ingles.txt")
for n, r in [("Mates", mates), ("Física", fisica), ("Inglés", ingles)]:
    print(n, r.collect())""")

md("### 2. Unificación y estadísticas por alumno")
code("""todas = mates.union(fisica).union(ingles)
print("Total de notas:", todas.count())

# (nombre) -> (suma, n)
acum = todas.mapValues(lambda n: (n, 1)).reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
medias = acum.mapValues(lambda t: round(t[0] / t[1], 2)).sortBy(lambda kv: kv[1], ascending=False)
print("Nota media por alumno:")
for nombre, m in medias.collect():
    print(f"  {nombre:<6} {m}")""")
code("""maxs = todas.reduceByKey(max); mins = todas.reduceByKey(min)
print("Máxima por alumno:", sorted(maxs.collect()))
print("Mínima por alumno:", sorted(mins.collect()))""")

md("### 3. Operaciones de conjuntos")
code("""a_m, a_f, a_i = (r.keys().distinct() for r in (mates, fisica, ingles))
en_todas = a_m.intersection(a_f).intersection(a_i)
en_alguna = a_m.union(a_f).union(a_i).distinct()
solo_mates = a_m.subtract(a_f.union(a_i))
print("Alumnos en alguna asignatura :", sorted(en_alguna.collect()))
print("Alumnos en las tres          :", sorted(en_todas.collect()))
print("Alumnos solo en Matemáticas  :", sorted(solo_mates.collect()))""")

md("### 4. Estadísticas por asignatura y aprobados")
code("""for n, r in [("Mates", mates), ("Física", fisica), ("Inglés", ingles)]:
    v = r.values()
    print(f"{n:<7} n={v.count()}  media={v.mean():.2f}  max={v.max()}  min={v.min()}  "
          f"aprobados={v.filter(lambda x: x >= 5).count()}")

aprob = todas.map(lambda kv: (kv[0], 1 if kv[1] >= 5 else 0)).reduceByKey(lambda a, b: a + b)
total = todas.map(lambda kv: (kv[0], 1)).reduceByKey(lambda a, b: a + b)
print("\\nAsignaturas aprobadas por alumno (aprobadas, total):")
for nombre, t in sorted(aprob.join(total).collect()):
    print(f"  {nombre:<6} {t}")""")

md("### 5. Informe final")
code("""print("=" * 44); print(" INFORME DE CALIFICACIONES"); print("=" * 44)
for nombre, m in medias.collect():
    estado = "APROBADO" if m >= 5 else "SUSPENSO"
    print(f"{nombre:<8} media {m:>5}  {estado}")
glob = todas.values()
print("-" * 44)
print(f"Media global: {glob.mean():.2f} | Desv. típica: {glob.stdev():.2f} | Notas: {glob.count()}")""")
md("""**Interpretación:** Angel (6.33) es el único alumno con media aprobada; Maria (3.67) y Ramon (4.5, solo una nota) quedan suspensos. Ramon solo aparece en Matemáticas, por lo que no figura en la intersección de las tres asignaturas.""")

md("""# Pregunta de reflexión: ¿RDD o DataFrame?

Usaría un RDD cuando los datos no tienen estructura tabular, por ejemplo al procesar logs de texto libre de un servidor con formatos mezclados, donde cada línea requiere un parseo con lógica propia (expresiones regulares, descartar líneas corruptas) antes de tener columnas. Un RDD con `flatMap` y funciones Python arbitrarias da control total a bajo nivel, algo que SQL/DataFrame no permite con facilidad. Una vez limpiado y con esquema claro, pasaría a DataFrame para aprovechar el optimizador Catalyst y obtener mejor rendimiento. Para CSV, JSON, Parquet o tablas SQL, usaría directamente DataFrames.""")
code("spark.stop()")
nb.cells = C
nb.metadata = {"kernelspec":{"name":"python3","display_name":"Python 3","language":"python"}}
nbf.write(nb, "/home/chris/git_clone/rdd/entrega_rdd.ipynb")
