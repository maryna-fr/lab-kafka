
import argparse
import json
import logging
import os
import re
import signal
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable
from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError, PyMongoError

log = logging.getLogger("consumer")

CREATED, UPDATED, IGNORED = "created", "updated", "ignored"
MAX_RETRY_DELAY = 30

REQUIRED_FIELDS = {"id": int, "title": str, "author": str, "copies": int, "updatedAt": str}


# ---------------------------------------------------------------------------------------
# 1. Розбір і перевірка повідомлень
# ---------------------------------------------------------------------------------------

class InvalidMessage(ValueError):
    """Повідомлення неможливо обробити - повторна спроба нічого не змінить."""


def normalize_timestamp(text):
    """Будь-який ISO-8601 з часовим поясом -> '2026-09-10T08:30:00.000000Z'.

    Зберігаємо час рядком, а не BSON Date: Date має точність лише до мілісекунди, а
    рядок фіксованого формату в UTC порівнюється лексикографічно так само, як за часом.
    """
    if not re.search(r"(Z|[+-]\d{2}:?\d{2})$", text):
        raise InvalidMessage("updatedAt без часового поясу")
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as error:
        raise InvalidMessage(f"некоректний updatedAt: {error}") from error
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def decode_book(raw_value):
    """Байти повідомлення -> словник із перевіреними й нормалізованими полями."""
    if raw_value is None:
        raise InvalidMessage("порожнє повідомлення")
    try:
        data = json.loads(raw_value.decode("utf-8") if isinstance(raw_value, bytes) else raw_value)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise InvalidMessage(f"некоректний JSON: {error}") from error
    if not isinstance(data, dict):
        raise InvalidMessage("повідомлення має бути JSON-об'єктом")

    missing = [name for name in REQUIRED_FIELDS if name not in data]
    if missing:
        raise InvalidMessage("відсутні поля: " + ", ".join(missing))
    for name, expected in REQUIRED_FIELDS.items():
        value = data[name]
        # bool у Python є підкласом int - окремо відсікаємо true/false
        if not isinstance(value, expected) or isinstance(value, bool):
            raise InvalidMessage(f"поле {name} має бути типу {expected.__name__}")
    if data["copies"] < 0:
        raise InvalidMessage("copies не може бути від'ємним")

    return {
        "id": data["id"],
        "title": data["title"],
        "author": data["author"],
        "copies": data["copies"],
        "updatedAt": normalize_timestamp(data["updatedAt"]),
    }


# ---------------------------------------------------------------------------------------
# 2. Збереження в MongoDB
# ---------------------------------------------------------------------------------------

class BookStore:
    """Колекція books у MongoDB: _id документа дорівнює id запису в SQL."""

    def __init__(self, books_collection, rejected_collection):
        self._books = books_collection
        self._rejected = rejected_collection

    def upsert(self, book):
        """Створює документ або оновлює наявний. Повертає CREATED, UPDATED або IGNORED.

        Фільтр {_id, updatedAt < нового} робить операцію атомарною та ідемпотентною:
          - документа немає             -> вставляється (upsert);
          - документ старіший           -> оновлюється;
          - той самий або новіший запис -> фільтр не збігається, upsert намагається
            вставити дубль _id і отримує DuplicateKeyError. Це і є "вже оброблено":
            повторна доставка та запізніле старе повідомлення нічого не псують.
        """
        fields = {key: book[key] for key in ("title", "author", "copies", "updatedAt")}
        fields["syncedAt"] = datetime.now(timezone.utc)
        try:
            result = self._books.update_one(
                {"_id": book["id"], "updatedAt": {"$lt": book["updatedAt"]}},
                {"$set": fields},
                upsert=True,
            )
        except DuplicateKeyError:
            return IGNORED
        return CREATED if result.upserted_id is not None else UPDATED

    def reject(self, message, reason):
        """Зберігає непридатне повідомлення, щоб потік не зупинявся, а причину можна було переглянути."""
        self._rejected.update_one(
            {"_id": f"{message.topic}:{message.partition}:{message.offset}"},
            {"$set": {
                "reason": reason,
                "key": message.key.decode("utf-8", errors="replace") if message.key else None,
                "raw_value": message.value.decode("utf-8", errors="replace") if message.value else None,
                "rejectedAt": datetime.now(timezone.utc),
            }},
            upsert=True,
        )


# ---------------------------------------------------------------------------------------
# 3. Обробка повідомлення
# ---------------------------------------------------------------------------------------

def handle_message(store, message):
    """Обробляє одне повідомлення. Повертає результат: created/updated/ignored/rejected."""
    try:
        book = decode_book(message.value)
    except InvalidMessage as error:
        store.reject(message, str(error))
        log.warning("Відхилено %s[%d]@%d: %s", message.topic, message.partition, message.offset, error)
        return "rejected"
    result = store.upsert(book)
    log.info("%s id=%d updatedAt=%s (%s[%d]@%d)", result, book["id"], book["updatedAt"],
             message.topic, message.partition, message.offset)
    return result


def handle_with_retry(store, message, sleep=time.sleep):
    """Якщо MongoDB тимчасово недоступна - чекаємо й пробуємо те саме повідомлення знову.

    Зсув (offset) у Kafka ще не зафіксовано, тому нічого не губиться: повідомлення
    або буде записане, або після перезапуску прийде знову.
    """
    delay = 1
    while True:
        try:
            return handle_message(store, message)
        except PyMongoError as error:
            log.error("MongoDB недоступна (%s). Повторю через %d с", error, delay)
            sleep(delay)
            delay = min(delay * 2, MAX_RETRY_DELAY)


def connect_kafka(args, attempts=30):
    for attempt in range(1, attempts + 1):
        try:
            return KafkaConsumer(
                args.topic,
                bootstrap_servers=args.bootstrap_servers.split(","),
                group_id=args.group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=False,  # зсув фіксуємо вручну, лише після запису в MongoDB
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
    parser.add_argument("--group-id", default=os.environ.get("KAFKA_GROUP_ID", "books-consumer"))
    parser.add_argument("--mongo-uri", default=os.environ.get("MONGO_URI", "mongodb://localhost:27017"))
    parser.add_argument("--mongo-database", default=os.environ.get("MONGO_DATABASE", "library"))
    parser.add_argument("--max-messages", type=int, default=0, help="завершитись після N повідомлень; 0 - працювати постійно")
    args = parser.parse_args(argv)
    if args.max_messages < 0:
        parser.error("--max-messages must be non-negative")
    return args


def stop(_signum, _frame):
    raise KeyboardInterrupt


def main():
    args = parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    signal.signal(signal.SIGTERM, stop)

    mongo = MongoClient(args.mongo_uri, tz_aware=True, serverSelectionTimeoutMS=5000)
    database = mongo[args.mongo_database]
    store = BookStore(database["books"], database["rejected_messages"])
    consumer = None
    try:
        consumer = connect_kafka(args)
        log.info("Consumer запущено: topic=%s, group=%s, MongoDB=%s.%s",
                 args.topic, args.group_id, args.mongo_uri, args.mongo_database)
        for count, message in enumerate(consumer, start=1):
            handle_with_retry(store, message)
            consumer.commit()  # лише після успішного збереження
            if args.max_messages and count >= args.max_messages:
                break
        return 0
    except KeyboardInterrupt:
        log.info("Consumer зупинено")
        return 0
    except (KafkaError, NoBrokersAvailable) as error:
        log.error("Помилка Kafka: %s", error)
        return 1
    finally:
        if consumer is not None:
            consumer.close(autocommit=False)
        mongo.close()


if __name__ == "__main__":
    sys.exit(main())
