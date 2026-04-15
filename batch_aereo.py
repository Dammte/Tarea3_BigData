from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import col, count, sum as spark_sum, avg, desc, when
from pyspark.sql.types import IntegerType

# ============================================================
# CONFIGURACION DE SPARK
# ============================================================
spark = SparkSession.builder \
    .appName("AnalisisBatchOperacionesAereas") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n" + "="*60)
print("  ANALISIS BATCH - OPERACIONES AEREAS COLOMBIA (AEROCIVIL)")
print("="*60)

# ============================================================
# 1. CARGA DEL DATASET
# ============================================================
print("\n[1] CARGA DEL DATASET")
print("-"*40)

file_path = 'hdfs://localhost:9000/Tarea3/operaciones_aereas.csv'

df = spark.read.format('csv') \
    .option('header', 'true') \
    .option('inferSchema', 'true') \
    .option('quote', '"') \
    .option('escape', '"') \
    .load(file_path)

print(f"Filas cargadas: {df.count()}")
print(f"Columnas: {len(df.columns)}")
print("\nEsquema del dataset:")
df.printSchema()
print("\nMuestra de los primeros 5 registros:")
df.show(5, truncate=False)

# ============================================================
# 2. LIMPIEZA Y TRANSFORMACION
# ============================================================
print("\n[2] LIMPIEZA Y TRANSFORMACION")
print("-"*40)

print("Valores nulos por columna:")
nulos = df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in df.columns
])
nulos.show()

df_limpio = df.dropna(subset=["anio", "mes", "aeropuerto_operacion",
                               "origen", "destino", "totaloperaciones"])

df_limpio = df_limpio.withColumn(
    "totaloperaciones", col("totaloperaciones").cast(IntegerType())
)

df_limpio = df_limpio.filter(col("totaloperaciones") > 0)

filas_originales = df.count()
filas_limpias = df_limpio.count()
print(f"Filas originales:    {filas_originales}")
print(f"Filas tras limpieza: {filas_limpias}")
print(f"Filas eliminadas:    {filas_originales - filas_limpias}")

# ============================================================
# 3. ANALISIS CON RDDs
# ============================================================
print("\n[3] ANALISIS CON RDDs")
print("-"*40)

rdd = df_limpio.rdd

total = rdd.count()
print(f"Total registros (count): {total}")

print("\nPrimeros 3 registros (take):")
for r in rdd.take(3):
    print(f"  {r}")

rdd_rutas = rdd.map(lambda r: (
    f"{r['origen']}-{r['destino']}",
    int(r['totaloperaciones']) if r['totaloperaciones'] else 0
))

rdd_filtrado = rdd_rutas.filter(lambda x: x[1] > 10)
print(f"\nRutas con mas de 10 operaciones (filter): {rdd_filtrado.count()}")

total_ops = rdd_rutas.map(lambda x: x[1]).reduce(lambda a, b: a + b)
print(f"Total operaciones acumuladas (reduce): {total_ops:,}")

rdd_por_ruta = rdd_rutas.reduceByKey(lambda a, b: a + b)
top_rutas_rdd = rdd_por_ruta.sortBy(lambda x: x[1], ascending=False).take(10)
print("\nTop 10 rutas por operaciones (reduceByKey):")
for ruta, ops in top_rutas_rdd:
    print(f"  {ruta:<30} {ops:>8,} operaciones")

rdd_tipo = rdd.map(lambda r: (
    r['tipo_vuelo'],
    int(r['totaloperaciones']) if r['totaloperaciones'] else 0
))
rdd_agrupado = rdd_tipo.groupByKey()
print("\nOperaciones por tipo de vuelo (groupByKey):")
for tipo, valores in rdd_agrupado.collect():
    total_tipo = sum(valores)
    print(f"  Tipo {tipo:<5} {total_tipo:>10,} operaciones")

rdd_aeropuertos = rdd.flatMap(lambda r: [r['origen'], r['destino']])
print(f"\nTotal menciones de aeropuertos (flatMap): {rdd_aeropuertos.count():,}")

top_aeropuertos = rdd_aeropuertos \
    .map(lambda a: (a, 1)) \
    .reduceByKey(lambda a, b: a + b) \
    .sortBy(lambda x: x[1], ascending=False) \
    .take(10)
print("\nTop 10 aeropuertos mas activos:")
for aeropuerto, menciones in top_aeropuertos:
    print(f"  {aeropuerto:<10} {menciones:>8,} menciones")

# ============================================================
# 4. ANALISIS CON DATAFRAMES
# ============================================================
print("\n[4] ANALISIS CON DATAFRAMES")
print("-"*40)

print("Operaciones totales por año:")
df_limpio.groupBy("anio") \
    .agg(spark_sum("totaloperaciones").alias("total_ops"),
         count("*").alias("registros")) \
    .orderBy("anio") \
    .show()

print("Operaciones por mes:")
df_limpio.groupBy("mes") \
    .agg(spark_sum("totaloperaciones").alias("total_ops")) \
    .orderBy("mes") \
    .show(12)

print("Top 10 empresas por operaciones:")
df_limpio.groupBy("empresa") \
    .agg(spark_sum("totaloperaciones").alias("total_ops")) \
    .orderBy(desc("total_ops")) \
    .show(10, truncate=False)

print("Distribución por tipo de tráfico:")
df_limpio.groupBy("trafico") \
    .agg(spark_sum("totaloperaciones").alias("total_ops"),
         count("*").alias("registros")) \
    .orderBy(desc("total_ops")) \
    .show()

print("Distribución por tipo de operación:")
df_limpio.groupBy("tipo_operacion") \
    .agg(spark_sum("totaloperaciones").alias("total_ops")) \
    .orderBy(desc("total_ops")) \
    .show()

print("Top 10 aeropuertos de operación:")
df_limpio.groupBy("aeropuerto_operacion") \
    .agg(spark_sum("totaloperaciones").alias("total_ops")) \
    .orderBy(desc("total_ops")) \
    .show(10)

print("Estadísticas descriptivas de totaloperaciones:")
df_limpio.select("totaloperaciones").describe().show()

# ============================================================
# 5. RESUMEN FINAL
# ============================================================
print("\n[5] RESUMEN FINAL")
print("="*60)
print(f"Dataset:           Operaciones Aereas Colombia - Aerocivil")
print(f"Fuente:            https://www.datos.gov.co/resource/jh8x-n6h6.csv")
print(f"Filas procesadas:  {filas_limpias:,}")
print(f"Columnas:          {len(df_limpio.columns)}")
print(f"Total operaciones: {total_ops:,}")
anios = [r['anio'] for r in df_limpio.select("anio").distinct().orderBy("anio").collect()]
print(f"Período cubierto:  {min(anios)} - {max(anios)}")
print("="*60)
print("\nProcesamiento batch completado exitosamente.")

spark.stop()