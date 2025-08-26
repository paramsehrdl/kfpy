# kpy — Kafka Consumer CLI

`kpy` is a lightweight CLI tool for consuming messages from Confluent Kafka topics.
It supports logging, CSV persistence, and flexible offset control via timestamps.

---

## ✨ Features

* 🔑 Automatic credentials handling (stored in `~/.kpy/.credentials`)
* 📥 Consume from any Kafka topic with ease
* 🕒 Start consuming from a given timestamp (in ms since epoch)
* 📜 Log messages to `stderr` for real-time debugging
* 💾 Persist messages to CSV with configurable append intervals

---

## 🚀 Installation

Clone this repo and install dependencies:

```bash
git clone https://github.com/your-org/kpy.git
cd kpy
pip install -r requirements.txt
```

---

## 🔑 Credentials

When run for the first time, `kpy` will prompt you for Kafka + Schema Registry credentials and save them at:

```
~/.kpy/.credentials
```

The file is JSON-formatted and includes:

```json
{
  "server": "your-broker-url",
  "username": "your-username",
  "password": "your-password",
  "schema_registry_server_url": "https://...",
  "schema_registry_basic_auth_user": "user:pass"
}
```

---

## 📖 Usage

```bash
kpy --topic <topic-name> [options]
```

### Options

| Flag                    | Type   | Description                                                                          |
| ----------------------- | ------ | ------------------------------------------------------------------------------------ |
| `--topic`               | string | **Required.** Kafka topic to consume                                                 |
| `--start-time`          | int    | Start time in **milliseconds since epoch**                                           |
| `--log-messages`        | flag   | Log consumed messages to `stderr`                                                    |
| `--save-to-csv`         | flag   | Save consumed messages to CSV                                                        |
| `--csv-append-interval` | int    | Flush messages to CSV after N messages (default: `1000`)                             |
| `--csv-file-path`       | string | Path to the CSV file (default auto-generated as `<topic>-<groupId>-<timestamp>.csv`) |

---

## 🧑‍💻 Examples

Consume from a topic and just log messages:

```bash
python kpy.py --topic my-topic --log-messages
```

Consume from a specific timestamp and save to CSV:

```bash
python kpy.py --topic my-topic --start-time 1724656000000 --save-to-csv
```

Consume and log, flushing CSV every 500 messages:

```bash
python kpy.py --topic my-topic --log-messages --save-to-csv --csv-append-interval 500
```

---

## 📂 Output

* **Logs** → written to `stderr`
* **CSV files** → written to current directory (or path you specify)

CSV format includes Kafka metadata + message value.

---

## ⚙️ Requirements

* Python 3.9+
* `confluent-kafka`
* `pandas` (if CSV saving enabled)

Install with:

```bash
pip install confluent-kafka pandas
```

---

## 🛠️ Development

* Code lives in `kpy.py`
* Helper functions in `utils.py` (credentials, consumer creation, etc.)
* Contributions welcome 🚀

---

## 📜 License

MIT License © 2025 Your Name
