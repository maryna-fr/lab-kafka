
import argparse
import json
import logging
import os
import signal
import sys
import time
from collections import namedtuple
from datetime import datetime, timezone

import psycopg
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable
from psycopg.rows import dict_row

log = logging.getLogger("producer")


# ---------------------------------------------------------------------------------------
# 1. Водяний знак
# ---------------------------------------------------------------------------------------

# updated_at + id: пара потрібна, бо кілька записів можуть мати однаковий updated_at
Watermark = namedtuple("Watermark", ["updated_at", "id"])
EPOCH_WATERMARK = Watermark(datetime(1970, 1, 1, tzinfo=timezone.utc), 0)


class StateStore:
    """Зберігає Watermark у JSON-файлі (у Docker - у окремому томі).

    Якщо файл втрачено, Producer просто передасть усе ще раз: Consumer робить upsert,
    тому повторна передача безпечна.
    """

    def __init__(self, path):
        self._path = path

    def load(self):
        try:
            with open(self._path, encoding="utf-8") as file:
                data = json.load(file)
            updated_at = datetime.fromisoformat(data["updated_at"])
            if updated_at.tzinfo is None:
                raise ValueError("updated_at without timezone")
            return Watermark(updated_at, int(data["id"]))
        except FileNotFoundError:
            return EPOCH_WATERMARK
        except (ValueError, KeyError, TypeError) as error:
            log.warning("Файл стану пошкоджено (%s) - починаю синхронізацію з початку", error)
            return EPOCH_WATERMARK

    def save(self, watermark):
        directory = os.path.dirname(self._path) or "."
        os.makedirs(directory, exist_ok=True)
        temporary = self._path + ".tmp"
        with open(temporary, "w", encoding="utf-8") as file:
            json.dump({"updated_at": watermark.updated_at.isoformat(), "id": watermark.id}, file)
        os.replace(temporary, self._path)  # атомарна заміна: файл ніколи не буде напівзаписаним


# ---------------------------------------------------------------------------------------
# 2. Доступ до SQL-бази даних (PostgreSQL)
# ---------------------------------------------------------------------------------------

# Keyset-пагінація за (updated_at, id): не пропускає записи з однаковим updated_at
# навіть тоді, коли пачка обривається посередині такої групи.
CHANGED_BOOKS_SQL = """
    SELECT id, title, author, copies, updated_at
    FROM books
    WHERE (updated_at, id) > (%s, %s)
    ORDER BY updated_at, id
    LIMIT %s
"""


class BookRepository:
    def __init__(self, dsn):
        self._dsn = dsn
        self._connection = None

    def fetch_changed(self, after_updated_at, after_id, limit):
        """Нові або змінені записи, що йдуть після вказаного водяного знака."""
        with self._get_connection().cursor() as cursor:
            cursor.execute(CHANGED_BOOKS_SQL, (after_updated_at, after_id, limit))
            return cursor.fetchall()

    def close(self):
        if self._connection is not None:
            try:
                self._connection.close()
            except psycopg.Error:
                pass
            self._connection = None

    def _get_connection(self):
        if self._connection is None or self._connection.closed:
            # autocommit: кожен запит бачить свіжий стан бази
            self._connection = psycopg.connect(self._dsn, autocommit=True, row_factory=dict_row,
                                               connect_timeout=5)
        return self._connection


# ---------------------------------------------------------------------------------------
# 3. Повідомлення та синхронізація
# ---------------------------------------------------------------------------------------

def format_timestamp(value):
    """datetime -> '2026-09-10T08:30:00.123456Z' (UTC, завжди з мікросекундами)."""
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def to_message(row):
    """Рядок таблиці -> (ключ повідомлення, значення). Ключ - стабільний id запису."""
    value = {
        "id": row["id"],
        "title": row["title"],
        "author": row["author"],
        "copies": row["copies"],
        "updatedAt": format_timestamp(row["updated_at"]),
    }
    return row["id"], value


def sync_once(repository, publish_batch, state, batch_size, resend_all=False):
    """Передає в Kafka все, що змінилося після останньої обробки. Повертає кількість записів.

    Водяний знак зберігається лише ПІСЛЯ підтвердження Kafka: якщо передача обірветься,
    наступна спроба надішле пачку ще раз (Consumer це переживе завдяки upsert).
    """
    watermark = EPOCH_WATERMARK if resend_all else state.load()
    sent = 0
    while True:
        rows = repository.fetch_changed(watermark.updated_at, watermark.id, batch_size)
        if not rows:
            return sent
        publish_batch([to_message(row) for row in rows])
        watermark = Watermark(rows[-1]["updated_at"], rows[-1]["id"])
        state.save(watermark)
        sent += len(rows)


def make_publisher(kafka_producer, topic):
    """Функція, що надсилає пачку повідомлень і повертається, лише коли Kafka підтвердила всі."""

    def publish_batch(messages):
        futures = [(value, kafka_producer.send(topic, key=key, value=value)) for key, value in messages]
        kafka_producer.flush(timeout=30)
        for value, future in futures:
            metadata = future.get(timeout=1)  # кидає KafkaError, якщо доставка не вдалася
            log.info("Надіслано id=%s updatedAt=%s -> %s[partition=%d, offset=%d]",
                     value["id"], value["updatedAt"], metadata.topic, metadata.partition, metadata.offset)

    return publish_batch


def connect_kafka(bootstrap_servers, attempts=30):
    for attempt in range(1, attempts + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=bootstrap_servers.split(","),
                key_serializer=lambda key: str(key).encode("utf-8"),
                value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
                acks="all",
                retries=5,
            )
        except NoBrokersAvailable:
            log.warning("Kafka ще недоступна (спроба %d/%d)", attempt, attempts)
            time.sleep(2)
    raise NoBrokersAvailable()


# ---------------------------------------------------------------------------------------
# 4. Запуск
# ---------------------------------------------------------------------------------------

def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bootstrap-servers", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "books"))
    parser.add_argument("--database-url", default=os.environ.get(
        "DATABASE_URL", "postgresql://library:library@localhost:5432/library"))
    parser.add_argument("--state-file", default=os.environ.get("STATE_FILE", "state/watermark.json"))
    parser.add_argument("--poll-interval", type=float, default=2.0, help="пауза між перевірками бази, секунд")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--once", action="store_true", help="виконати одну синхронізацію й завершитись")
    parser.add_argument("--resend-all", action="store_true",
                        help="ігнорувати збережений стан і передати всі записи заново (перевірка дублювання)")
    args = parser.parse_args(argv)
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")
    if args.poll_interval < 0:
        parser.error("--poll-interval must be non-negative")
    return args


def stop(_signum, _frame):
    raise KeyboardInterrupt


def main():
    args = parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    signal.signal(signal.SIGTERM, stop)

    repository = BookRepository(args.database_url)
    state = StateStore(args.state_file)
    kafka_producer = None
    resend_all = args.resend_all
    try:
        kafka_producer = connect_kafka(args.bootstrap_servers)
        publish_batch = make_publisher(kafka_producer, args.topic)
        log.info("Producer запущено: topic=%s, перевірка бази кожні %.1f с", args.topic, args.poll_interval)
        while True:
            try:
                sent = sync_once(repository, publish_batch, state, args.batch_size, resend_all)
                resend_all = False  # повну пересилку робимо лише в першому циклі
                if sent:
                    log.info("Синхронізовано записів: %d", sent)
            except (psycopg.Error, KafkaError) as error:
                log.error("Помилка синхронізації (повторю наступного разу): %s", error)
                repository.close()
                if args.once:
                    return 1
            if args.once:
                return 0
            time.sleep(args.poll_interval)
    except KeyboardInterrupt:
        log.info("Producer зупинено")
        return 0
    except NoBrokersAvailable:
        log.error("Не вдалося підключитися до Kafka (%s)", args.bootstrap_servers)
        return 1
    finally:
        repository.close()
        if kafka_producer is not None:
            kafka_producer.close(timeout=5)


if __name__ == "__main__":
    sys.exit(main())
