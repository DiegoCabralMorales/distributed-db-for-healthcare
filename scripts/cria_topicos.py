from kafka.admin import KafkaAdminClient, NewTopic
from kafka import KafkaConsumer
from kafka.errors import TopicAlreadyExistsError
import logging

KAFKA_BROKER = 'localhost:9092'
TOPICOS = ['stock-events', 'responses']

def criar_topicos(broker: str, nomes: list[str]):
    admin = KafkaAdminClient(bootstrap_servers=broker, client_id='admin-python')
    
    topicos_novos = [
        NewTopic(name=nome, num_partitions=1, replication_factor=1)
        for nome in nomes
    ]
    
    try:
        admin.create_topics(new_topics=topicos_novos, validate_only=False)
        print(f'Tópicos criados: {", ".join(nomes)}')
    except TopicAlreadyExistsError:
        print('Alguns tópicos já existem. Ignorando.')
    finally:
        admin.close()

def listar_topicos(broker: str):
    consumer = KafkaConsumer(bootstrap_servers=broker)
    topicos = consumer.topics()
    consumer.close()
    return topicos

if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    criar_topicos(KAFKA_BROKER, TOPICOS)

    print("\nTópicos no Kafka:")
    for t in listar_topicos(KAFKA_BROKER):
        print(f" - {t}")
