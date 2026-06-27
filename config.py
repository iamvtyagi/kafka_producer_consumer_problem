from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'throughput-test'
CSV_FILE_PATH = 'throughput_logs.csv'

def setup_topic():
    """Create the Kafka topic if it doesn't already exist."""
    admin_client = KafkaAdminClient(
        bootstrap_servers=KAFKA_BROKER, 
        client_id='setup_admin'
    )

    topic_list = []
    topic_list.append(NewTopic(name=TOPIC_NAME, num_partitions=3, replication_factor=1))
    try:
        admin_client.create_topics(new_topics=topic_list, validate_only=False)
        print(f"Topic '{TOPIC_NAME}' created successfully.")
    except TopicAlreadyExistsError:
        print(f"Topic '{TOPIC_NAME}' already exists.")
    except Exception as e:
        print(f"Failed to create topic: {e}")
    finally:
        admin_client.close()

if __name__ == '__main__':
    setup_topic()
