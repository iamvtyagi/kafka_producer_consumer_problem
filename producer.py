import json
import threading
import time
import datetime
import itertools
from kafka import KafkaProducer

from config import KAFKA_BROKER, TOPIC_NAME

# Thread-safe counter for message IDs
class Counter:
    def __init__(self):
        self._id = itertools.count(1)
        self._lock = threading.Lock()
    
    def get_next(self):
        with self._lock:
            return next(self._id)

message_counter = Counter()
shutdown_flag = threading.Event()

def delivery_report(err, msg):
    """ Optional callback if we were using confluent_kafka, but we are using kafka-python. """
    pass

def producer_worker(worker_id):
    """ Continuously publishes messages to the Kafka topic. """
    print(f"Worker {worker_id} started...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks=1, # Wait for leader to acknowledge
            retries=3
        )
        
        while not shutdown_flag.is_set():
            msg_id = message_counter.get_next()
            current_time = datetime.datetime.now().isoformat()
            
            message_data = {
                "id": msg_id,
                "message": f"Kafka Throughput Test - Worker {worker_id}",
                "timestamp": current_time
            }
            
            # Publish message
            producer.send(TOPIC_NAME, message_data)
            
            # Print for the first few messages to avoid spamming the console
            if msg_id <= 3:
                print(f"Sent Message #{msg_id} from Worker {worker_id}")
            
            # Optional: Sleep to prevent overwhelming local broker completely and maxing CPU
            # Remove or adjust for actual stress testing
            # time.sleep(0.001) 

    except Exception as e:
        print(f"Worker {worker_id} encountered an error: {e}")
    finally:
        print(f"Worker {worker_id} stopping...")
        if 'producer' in locals():
            producer.flush()
            producer.close()

if __name__ == '__main__':
    print("Producer Started...")
    
    NUM_THREADS = 3
    threads = []
    
    for i in range(NUM_THREADS):
        t = threading.Thread(target=producer_worker, args=(i+1,))
        t.start()
        threads.append(t)
        
    try:
        # Keep main thread alive to catch KeyboardInterrupt
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping producers...")
        shutdown_flag.set()
        for t in threads:
            t.join()
        print("All producers stopped.")
