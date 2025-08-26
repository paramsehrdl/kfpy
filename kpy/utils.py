import sys
import pandas as pd
import threading
from typing import Dict
from confluent_kafka import Consumer
from confluent_kafka import TopicPartition, KafkaException
import json
import os
from pathlib import Path
from typing import Dict, Optional

# ANSI escape codes
RESET = "\033[0m"
RED = "\033[91m"
GREEN = "\033[92m"
YELLOW = "\033[93m"
BLUE = "\033[94m"
MAGENTA = "\033[95m"
CYAN = "\033[96m"


def sync_subscribe(c: Consumer, topic: str, timeout: int = 10):
    """
    Synchronous wrapper around Consumer.subscribe.
    Blocks until partitions are assigned or timeout is reached.
    """
    assigned_event = threading.Event()

    def on_assign(consumer, partitions):
        print('Assignment:', partitions)
        assigned_event.set()
    
    c.subscribe([topic], on_assign=on_assign)

    if not assigned_event.wait(timeout):
        raise TimeoutError(f"Timeout waiting for partitions assignment on topic {topic}")

    assignments = c.assignment()
    return assignments

def get_topic_partition_count(c: Consumer, topic: str) -> int:
    """
    Get the number of partitions for a given topic.
    """
    md = c.list_topics(topic=topic, timeout=10)
    if topic not in md.topics:
        raise ValueError(f"Topic {topic} not found in metadata")
    return len(md.topics[topic].partitions)

def create_topic_partitions(c: Consumer, topic: str, start_time: Optional[int] = None) -> list[TopicPartition]:
    """
    Create TopicPartition list for all partitions of a topic.
    If start_time is provided, set offsets to the earliest offset after that time.
    """
    partition_count = get_topic_partition_count(c, topic)

    partitions = [TopicPartition(topic, p) for p in range(partition_count)] if start_time is None else c.offsets_for_times([TopicPartition(topic, p, start_time) for p in range(partition_count)])

    return partitions


CREDENTIALS_DIR = Path(os.getenv("HOME", "")) / ".kpy"
CREDENTIALS_FILE = CREDENTIALS_DIR / ".credentials"

REQUIRED_FIELDS = [
    "server",
    "username",
    "password",
    "schema_registry_server_url",
    "schema_registry_basic_auth_user",
]


def load_creds_from_file() -> Optional[Dict[str, str]]:
    """
    Load Kafka credentials from $HOME/.kpy/.credentials (JSON file).
    Ensures all required fields are present.
    Returns dict if valid, else None.
    """
    if not CREDENTIALS_FILE.exists():
        return None

    try:
        with open(CREDENTIALS_FILE, "r", encoding="utf-8") as f:
            creds = json.load(f)

        if not isinstance(creds, dict):
            return None

        # Validate required fields
        if all(field in creds for field in REQUIRED_FIELDS):
            return creds
        else:
            missing = [f for f in REQUIRED_FIELDS if f not in creds]
            raise ValueError(f"Missing fields in credentials file: {missing}")

    except (json.JSONDecodeError, OSError, ValueError) as e:
        print(f"⚠️ Error reading credentials: {e}")
        return None

def save_creds_to_file(creds: Dict[str, str]) -> None:
    """
    Write credentials to $HOME/.kpy/.credentials.
    Creates directory if needed. Overwrites existing file.
    """
    # Ensure required fields exist
    for field in REQUIRED_FIELDS:
        if field not in creds:
            raise ValueError(f"Missing required credential field: {field}")

    CREDENTIALS_DIR.mkdir(parents=True, exist_ok=True)

    with open(CREDENTIALS_FILE, "w", encoding="utf-8") as f:
        json.dump(creds, f, indent=2)

def prompt_user_for_creds() -> Dict[str, str]:
    """
    Prompt user interactively for credentials.
    Returns dict with all required fields.
    """
    import getpass

    creds = {}
    creds["server"] = input("Kafka bootstrap server: ").strip()
    creds["username"] = input("Kafka username: ").strip()
    creds["password"] = getpass.getpass("Kafka password: ").strip()
    creds["schema_registry_server_url"] = input("Schema registry URL: ").strip()
    creds["schema_registry_basic_auth_user"] = input("Schema registry user: ").strip()

    return creds


def create_consumer(creds: Dict[str, str], group_id: str) -> Consumer:
    return Consumer({
        'bootstrap.servers': creds["server"],
        'security.protocol': 'SASL_SSL',
        'sasl.mechanism': 'PLAIN',
        'sasl.username': creds["username"],
        'sasl.password': creds["password"],
        'group.id': group_id,
        'session.timeout.ms': 6000,
        'auto.offset.reset': 'earliest',
        'enable.auto.offset.store': False
    })


def log_message(msg):
    sys.stderr.write(
        f"{CYAN}%%{RESET} "
        f"|{GREEN}{msg.topic()}{RESET}| "
        f"[{YELLOW}{msg.partition()}{RESET}] "
        f"{{{MAGENTA}{msg.offset()}{RESET}}} "
        f"({BLUE}{msg.key()}{RESET}) "
        f"|{RED}{msg.value()}{RESET}|\n"
    )


def consumer_loop(c: Consumer, log_messages: bool, save_to_csv: bool, csv_append_interval: int, csv_file_path: str) -> None:
    data = []
    current_file_part = 1
    total_rows_written = 0
    max_rows_per_file = 500000

    if csv_append_interval > max_rows_per_file:
        print(f"⚠️ Warning: csv_append_interval {csv_append_interval} exceeds max rows per file {max_rows_per_file}. Setting to {max_rows_per_file}.")
        csv_append_interval = max_rows_per_file
    
    # Create directory if it doesn't exist
    if save_to_csv:
        os.makedirs(csv_file_path, exist_ok=True)
    
    def get_csv_filename(part: int) -> str:
        return os.path.join(csv_file_path, f'kafka_messages_part_{part:04d}.csv')
    
    def write_data_to_csv(data_batch: list, part: int, include_header: bool = False) -> int:
        if not data_batch:
            return 0
        
        df = pd.DataFrame(data_batch)
        filename = get_csv_filename(part)
        
        # Check if file exists to determine if we need header
        file_exists = os.path.exists(filename)
        write_header = include_header and not file_exists
        
        df.to_csv(filename, mode='a', header=write_header, index=False)
        return len(data_batch)
    
    # Read messages from Kafka, print to stdout
    try:
        count = 0
        while True:
            msg = c.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            else:
                count += 1
                if log_messages:
                    log_message(msg)
                else:
                    if count % csv_append_interval == 0:
                        sys.stderr.write('%% Processed %d messages\r' % count)

                if save_to_csv:
                    data.append({
                        'topic': msg.topic(),
                        'partition': msg.partition(),
                        'offset': msg.offset(),
                        'key': msg.key(),
                        'value': msg.value()
                    })
                    
                    # Check if we need to write data
                    if len(data) >= csv_append_interval:
                        # Check if current file would exceed max rows
                        current_file = get_csv_filename(current_file_part)
                        current_file_rows = 0
                        if os.path.exists(current_file):
                            # Count existing rows (subtract 1 for header if present)
                            with open(current_file, 'r') as f:
                                current_file_rows = sum(1 for _ in f)
                                if current_file_rows > 0:
                                    current_file_rows -= 1  # Subtract header row
                        
                        # If adding this batch would exceed limit, move to next file
                        if current_file_rows + len(data) > max_rows_per_file:
                            current_file_part += 1
                            current_file_rows = 0
                        
                        # Write data with header only for the first write to a new file
                        include_header = current_file_rows == 0
                        rows_written = write_data_to_csv(data, current_file_part, include_header)
                        total_rows_written += rows_written
                        data = []

                c.store_offsets(msg)
    except KeyboardInterrupt:
        print('%% Aborted by user\n')

    finally:
        # Close down consumer to commit final offsets.
        c.close()

    # Write any remaining data
    if save_to_csv and data:
        # Check if current file would exceed max rows
        current_file = get_csv_filename(current_file_part)
        current_file_rows = 0
        if os.path.exists(current_file):
            with open(current_file, 'r') as f:
                current_file_rows = sum(1 for _ in f)
                if current_file_rows > 0:
                    current_file_rows -= 1  # Subtract header row
        
        # If adding remaining data would exceed limit, move to next file
        if current_file_rows + len(data) > max_rows_per_file:
            current_file_part += 1
            current_file_rows = 0
        
        include_header = current_file_rows == 0
        rows_written = write_data_to_csv(data, current_file_part, include_header)
        total_rows_written += rows_written
        
        print(f'%% Total rows written: {total_rows_written} across {current_file_part} files')

    data = []
    # Read messages from Kafka, print to stdout
    try:
        count = 0
        while True:
            msg = c.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            else:
                count += 1
                if log_messages:
                    sys.stderr.write('%% |%s| [%d] {%d} (%s) |%s|\n' % (msg.topic(), msg.partition(), msg.offset(), msg.key(), msg.value()))
                else:
                    if count % csv_append_interval == 0:
                        sys.stderr.write('%% Processed %d messages\r' % count)

                if save_to_csv:
                    data.append({
                        'topic': msg.topic(),
                        'partition': msg.partition(),
                        'offset': msg.offset(),
                        'key': msg.key(),
                        'value': msg.value()
                    })
                    if len(data) >= csv_append_interval:
                        df = pd.DataFrame(data)
                        df.to_csv(csv_file_path, mode='a', header=False, index=False)
                        data = []

                c.store_offsets(msg)
    except KeyboardInterrupt:
        print('%% Aborted by user\n')

    finally:
        # Close down consumer to commit final offsets.
        c.close()

    if save_to_csv:
        df = pd.DataFrame(data)
        df.to_csv(csv_file_path, mode='a', header=False, index=False)