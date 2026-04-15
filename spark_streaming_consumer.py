from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum as spark_sum, count, desc
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType

spark = SparkSession.builder \
    .appName("StreamingOperacionesAereas") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("\n" + "="*60)
print("  SPARK STREAMING - OPERACIONES AEREAS EN TIEMPO REAL")
print("="*60)

schema = StructType([
    StructField("anio", IntegerType()),
    StructField("mes", IntegerType()),
    StructField("aeropuerto_operacion", StringType()),
    StructField("origen", StringType()),
    StructField("destino", StringType()),
    StructField("empresa", StringType()),
    StructField("explotador", StringType()),
    StructField("tipo_vuelo", StringType()),
    StructField("trafico", StringType()),
    StructField("tipo_operacion", StringType()),
    StructField("totaloperaciones", IntegerType()),
    StructField("timestamp", TimestampType())
])

df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "operaciones_aereas") \
    .load()

parsed_df = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

stats_empresa = parsed_df \
    .groupBy("empresa") \
    .agg(
        spark_sum("totaloperaciones").alias("total_ops"),
        count("*").alias("vuelos")
    )

stats_tipo = parsed_df \
    .groupBy("tipo_operacion") \
    .agg(
        spark_sum("totaloperaciones").alias("total_ops"),
        count("*").alias("registros")
    )

query1 = stats_empresa \
    .writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option("numRows", 10) \
    .queryName("Operaciones por Empresa") \
    .start()

query2 = stats_tipo \
    .writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .queryName("Operaciones por Tipo") \
    .start()

print("Streaming iniciado. Esperando datos de Kafka...")
print("Presiona Ctrl+C para detener.")

query1.awaitTermination()