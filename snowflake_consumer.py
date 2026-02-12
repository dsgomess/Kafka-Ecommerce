import json
from kafka import KafkaConsumer
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import pandas as pd

BOOTSTRAP_SERVERS = "host.docker.internal:29092"
TOPIC_NAME = "clean_events"
GROUP_ID = "snowflake-loader"

SNOWFLAKE_CONFIG = {
    "user" : "seu_usuario_aqui",
    "password" : "sua senha_aqui", 
    "account" : "seu_account_aqui",
    "warehouse" : "COMPUTE_WH",
    "database" : "KAFKA_BASE",
    "schema" : "STREAMING",
    "role": "ACCOUNTADMIN"


}   

BATCH_SIZE = 10

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id = GROUP_ID,
    auto_offset_reset = "earliest",
    enable_auto_commit = False,
    key_deserializer = lambda k: k.decode('utf-8') if k else None,
    value_deserializer = lambda v: json.loads(v.decode('utf-8'))
)

sf_conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)

cursor = sf_conn.cursor()
cursor.execute("USE DATABASE KAFKA_BASE")
cursor.execute("USE SCHEMA STREAMING")

print("Iniciando conexão com Snowflake...")
print("Iniciando kafka com o carregamento de eventos para Snowflake...")

buffer = []

def flush_to_snowflake(records):
    df = pd.DataFrame(records)
    df.columns = [c.upper() for c in df.columns]

    success, nchunks, nrows, _ = write_pandas(
        conn = sf_conn, 
        df = df, 
        table_name = "KAFKA_EVENTS_SILVER"
    )

    if not success:
        raise Exception("Falha ao carregar dados para Snowflake")
    print(f"Batch de {nrows} registros carregados para Snowflake com sucesso.")

for message in consumer:
    event = message.value
    buffer.append({
        "event_id": event["event_id"],
        "customer_id": event["customer_id"],
        "event_type": event["event_type"],
        "amount": event["amount"],
        "currency": event["currency"],
        "event_timestamp": event["event_timestamp"]
    })
        
    if len(buffer) >= BATCH_SIZE:
        try:
            flush_to_snowflake(buffer)
            buffer.clear()
            consumer.commit()
        except Exception as e:
            print(f"Erro ao carregar dados para Snowflake: {e}")
               

