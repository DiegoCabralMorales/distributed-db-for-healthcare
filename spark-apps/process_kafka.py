from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, concat_ws, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, LongType, MapType

# Schema
message_schema = StructType([
    StructField("action", StringType(), True),
    StructField("entity", StringType(), True),
    StructField("topic", StringType(), True),
    StructField("payload", MapType(StringType(), StringType()), True),
    StructField("correlationId", StringType(), True),
    StructField("timestamp", LongType(), True)
])

# Configurações do Postgres
PG_URL = "jdbc:postgresql://pg-master:5432/hospital"
PG_PROPERTIES = {
    "user": "replicator",
    "password": "rep_pass",
    "driver": "org.postgresql.Driver"
}
PG_TABLE = "spark_action_counts"

# Função para escrever cada micro-lote no Postgres (UPSERT)
def write_counts_to_postgres(df, epoch_id):
    print(f"--- Processando Batch ID: {epoch_id} ---")

    if df.count() == 0:
        print("Batch vazio, pulando escrita.")
        return

    # Renomeia 'count' para 'new_count' para evitar ambiguidade
    df = df.withColumnRenamed("count", "new_count")

    # SQL para fazer UPSERT (Update se existir, Insert se não existir)
    # ATENÇÃO: Esta é uma forma genérica, pode precisar de ajustes
    # e não é a mais performática para altíssimos volumes, mas funciona.
    upsert_sql = f"""
        INSERT INTO {PG_TABLE} (entity_action, count, last_update)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (entity_action)
        DO UPDATE SET count = {PG_TABLE}.count + EXCLUDED.count, last_update = CURRENT_TIMESTAMP;
    """
    # Usar .collect() aqui é ok para *contagens*, pois o resultado deve ser pequeno.
    # CUIDADO: Não use .collect() em DataFrames muito grandes!
    rows_to_write = df.collect()

    # Escreve linha por linha usando psycopg2 (requer instalação no ambiente ou driver)
    # Abordagem MAIS SIMPLES: Usar df.write.jdbc - mas requer modo 'overwrite' ou 'append'
    # Vamos usar df.write.jdbc com modo 'overwrite' - isso vai sobrescrever a tabela toda
    # vez, o que é mais simples de implementar que UPSERT, mas menos ideal.
    # Para um resultado melhor, precisaríamos de uma lógica UPSERT mais complexa.
    # VAMOS USAR OVERWRITE PARA DEMONSTRAR A ESCRITA:
    print("Escrevendo contagens (modo OVERWRITE)...")
    df.write \
        .format("jdbc") \
        .option("url", PG_URL) \
        .option("dbtable", PG_TABLE) \
        .option("user", "replicator") \
        .option("password", "rep_pass") \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite") \
        .save()
    print("Escrita concluída.")


# Cria a sessão Spark
spark = SparkSession \
    .builder \
    .appName("KafkaToPostgresProcessor") \
    .getOrCreate()

print("Sessão Spark criada!")
spark.sparkContext.setLogLevel("WARN")

# Define o DataFrame de Streaming lendo do Kafka (mantém o mesmo)
kafka_df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "stock-events") \
    .option("startingOffsets", "earliest") \
    .load()

print("Lendo stream do Kafka...")

# Processa JSON (mantém o mesmo)
processed_df = kafka_df \
    .selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), message_schema).alias("data")) \
    .select("data.*")

# --- NOVA LÓGICA: Contagem ---
# Cria uma coluna 'entity_action' para agrupar
counts_df = processed_df \
    .withColumn("entity_action", concat_ws(":", col("entity"), col("action"))) \
    .groupBy("entity_action") \
    .count()

# --- NOVO SINK: Usando foreachBatch para escrever no JDBC ---
query = counts_df \
    .writeStream \
    .outputMode("complete") \
    .foreachBatch(write_counts_to_postgres) \
    .start()

print("Query de streaming iniciada! Aguardando mensagens para escrever no Postgres...")

query.awaitTermination()