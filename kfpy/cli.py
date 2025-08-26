import time
import random
from kfpy.utils import *
import argparse

def consume_kafka_topic(topic: str, log_messages: bool, start_time: Optional[int], save_to_csv: bool, csv_append_interval: int, csv_file_path: Optional[str]) -> None:
    creds = load_creds_from_file()
    if creds is None:
        print("No credentials found. Please enter your Kafka credentials.")
        creds = prompt_user_for_creds()

        print("Saving credentials to file...")
        save_creds_to_file(creds)

    creds = load_creds_from_file()
    if creds is None:
        print("Failed to load credentials.")
        return

    print("Successfully loaded credentials.")

    group_id = f"my_group-{random.randint(100000, 999999)}"
    
    c = create_consumer(creds, group_id)

    c.assign(create_topic_partitions(c, topic, start_time))
    
    if not csv_file_path:
        init_timestamp = int(time.time() * 1000)
        csv_file_path = f"{topic}-{group_id}-{init_timestamp}.csv"

    consumer_loop(c, log_messages, save_to_csv, csv_append_interval, csv_file_path)


def main():
    parser = argparse.ArgumentParser(description="Process Confluent Kafka topics")
    parser.add_argument("--topic", type=str, required=True, help="Kafka topic to consume")
    parser.add_argument("--start-time", type=int, help="Start time in milliseconds")
    parser.add_argument("--log-messages", action="store_true", help="Log messages to stderr")
    parser.add_argument("--save-to-csv", action="store_true", help="Save messages to CSV")
    parser.add_argument("--csv-append-interval", type=int, default=1000, help="CSV append interval (default: 1000)")
    parser.add_argument("--csv-file-path", type=str, help="Path to save the CSV file")
    args = parser.parse_args()

    consume_kafka_topic(args.topic, args.log_messages, args.start_time, args.save_to_csv, args.csv_append_interval, args.csv_file_path)


if __name__ == "__main__":
    main()
