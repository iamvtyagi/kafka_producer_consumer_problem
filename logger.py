import csv
import os

from config import CSV_FILE_PATH

def init_csv_log():
    """Initialize the CSV log file with headers if it doesn't exist."""
    file_exists = os.path.isfile(CSV_FILE_PATH)
    if not file_exists:
        with open(CSV_FILE_PATH, mode='w', newline='') as file:
            writer = csv.writer(file)
            writer.writerow(['Timestamp', 'Messages_Per_Second', 'Total_Messages', 'Average_Throughput'])

def log_throughput(timestamp, messages_per_sec, total_messages, average_throughput):
    """Append a throughput log entry to the CSV file."""
    with open(CSV_FILE_PATH, mode='a', newline='') as file:
        writer = csv.writer(file)
        writer.writerow([timestamp, messages_per_sec, total_messages, average_throughput])
