import json
import time
import datetime
from kafka import KafkaConsumer

from config import KAFKA_BROKER, TOPIC_NAME
from logger import init_csv_log, log_throughput

def format_output(timestamp, msg_per_sec, total_messages, avg_throughput):
    print("---")
    print(f"Timestamp: {timestamp}")
    print(f"Messages/sec: {msg_per_sec}")
    print(f"Total Messages: {total_messages}")
    print(f"Average Throughput: {avg_throughput}")
    print("------------------------\n")

if __name__ == '__main__':
    init_csv_log()
    print("Consumer Started...")
    
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset='latest',  # Start reading at the latest message
        enable_auto_commit=True,
        group_id='throughput-monitor-group',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    
    total_messages = 0
    messages_this_second = 0
    start_time = None
    last_print_time = None
    
    try:
        for message in consumer:
            current_time = time.time()
            if start_time is None:
                start_time = current_time
                last_print_time = current_time
                
            messages_this_second += 1
            total_messages += 1
            
            elapsed_since_last_print = current_time - last_print_time
            
            # Check if ~1 second has passed
            if elapsed_since_last_print >= 1.0:
                # Calculate throughput
                msg_per_sec = int(messages_this_second / elapsed_since_last_print)
                
                # Calculate average throughput since start
                total_elapsed_time = current_time - start_time
                avg_throughput = int(total_messages / total_elapsed_time) if total_elapsed_time > 0 else 0
                
                # Get human-readable timestamp
                ts_str = datetime.datetime.now().strftime("%H:%M:%S")
                
                # Log to CSV
                log_throughput(ts_str, msg_per_sec, total_messages, avg_throughput)
                
                # Print to terminal
                format_output(ts_str, msg_per_sec, total_messages, avg_throughput)
                
                # Reset counters and timer
                messages_this_second = 0
                last_print_time = current_time
                
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.close()
        print("Consumer stopped.")
