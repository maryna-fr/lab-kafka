# Лабораторна: синхронізація даних між PostgreSQL та MongoDB через Apache Kafka

Предметна область: **книги в бібліотеці**. Стек: Python 3.12, PostgreSQL 16, Apache Kafka 4.1 (KRaft), MongoDB 8, Docker Compose.

```
PostgreSQL ──► Producer ──► Kafka (topic "books") ──► Consumer ──► MongoDB
 books           │             key = id, value = JSON     │          books (_id = id)
 updated_at      └ водяний знак                           └ upsert за id
```

## Запуск

```bash
docker compose up --build        # піднімає 5 сервісів + одноразове створення топіка
```

Сервіси: `postgres`, `kafka` (+ `kafka-init`, що створює topic `books` з 3 партиціями), `mongodb`, `producer`, `consumer`.
Producer кожні 2 секунди перевіряє базу; Consumer працює постійно. Три стартові книги з `db/init.sql` потрапляють у MongoDB одразу.

Зручно мати відкритими чотири термінали: `docker compose logs -f producer`, `docker compose logs -f consumer` і два для команд нижче.

## Демонстрація

**Операція 1: додавання запису**

```bash
docker compose exec postgres psql -U library -d library -c \
  "INSERT INTO books (title, author, copies) VALUES ('Тіні забутих предків', 'Михайло Коцюбинський', 3);"
```
Що показати:
1. У логу `producer`: `Надіслано id=4 ... -> books[partition=.., offset=..]`.
2. Повідомлення в Kafka Topic:
   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 \
     --topic books --from-beginning --timeout-ms 5000 --property print.key=true --property print.partition=true
   ```
3. У логу `consumer`: `created id=4 ...`.
4. Документ у MongoDB:
   ```bash
   docker compose exec mongodb mongosh library --quiet --eval 'db.books.find().sort({_id:1}).forEach(printjson)'
   ```

**Операція 2: зміна запису** (`updated_at` оновлює тригер у базі, вручну його міняти не потрібно)

```bash
docker compose exec postgres psql -U library -d library -c "UPDATE books SET copies = 1 WHERE id = 1;"
docker compose exec postgres psql -U library -d library -c "SELECT id, title, copies, updated_at FROM books ORDER BY id;"
```
У логу `consumer` з'явиться `updated id=1`, а `db.books.find({_id: 1})` покаже `copies: 1`. Кількість документів не змінилась.

**Перевірка відсутності дублювання**: Producer передає всі записи ще раз

```bash
docker compose run --rm producer python producer/producer.py --once --resend-all
docker compose exec mongodb mongosh library --quiet --eval 'db.books.countDocuments()'
```
Consumer напише `ignored id=...` для кожного повідомлення, кількість документів не зміниться.

**Додатково: MongoDB тимчасово недоступна**

```bash
docker compose stop mongodb
docker compose exec postgres psql -U library -d library -c "UPDATE books SET copies = 7 WHERE id = 2;"
# consumer пише "MongoDB недоступна... Повторю через N с"
docker compose start mongodb   # consumer дообробляє повідомлення, дані не втрачено
```

Зупинка: `docker compose down` (з `-v` видаляє також дані всіх баз).

## Демонстрація через браузер (без терміналу)

```bash
docker compose --profile ui up -d
```
Запускає додатково три веб-інтерфейси (основні сервіси при цьому не перезапускаються):

| Що | Адреса | Як користуватися |
|---|---|---|
| PostgreSQL (Adminer) | http://localhost:8085/?pgsql=postgres&username=library&db=library | пароль `library`; "SQL command" - виконати INSERT/UPDATE; "books" -> "Select data" - таблиця |
| Kafka (Kafka UI) | http://localhost:8086 | Topics -> books -> Messages (ключ, партиція, offset, JSON); Consumers -> books-consumer |
| MongoDB (mongo-express) | http://localhost:8087 | library -> books |

Логи Producer і Consumer: Docker Desktop -> Containers -> kafka_books_sync -> producer / consumer -> Logs.
Якщо якийсь порт (8085-8087) зайнятий, змініть число зліва в `ports` у `docker-compose.yml`.
Вимкнути інтерфейси: `docker compose --profile ui down`.

## Як це працює

**Виявлення нових і змінених записів.** У таблиці `books` є `updated_at`, який тригер ставить при кожному `INSERT`/`UPDATE`. Producer запам'ятовує «водяний знак» `(updated_at, id)` останнього переданого запису (файл `state/watermark.json` у томі) і запитує лише те, що після нього:

```sql
SELECT ... FROM books WHERE (updated_at, id) > (:last_updated_at, :last_id) ORDER BY updated_at, id LIMIT :n
```
Пара `(updated_at, id)` потрібна, щоб не втратити записи з однаковим часом на межі пачок. Водяний знак зберігається **після** підтвердження від Kafka (`acks=all`), тому збій не губить дані: пачку просто надішлють ще раз.

**Повідомлення.** Ключ: `id` книги (однаковий `id` завжди потрапляє в ту саму партицію, тож зміни одного запису не переставляються). Значення: JSON.
```json
{"id": 101, "title": "Кобзар", "author": "Тарас Шевченко", "copies": 5, "updatedAt": "2026-09-10T08:30:00.123456Z"}
```

**Upsert без дублів.** `_id` документа в MongoDB дорівнює `id` з SQL, тому дубль фізично неможливий. Операція `update_one({_id, updatedAt: {$lt: новий}}, ..., upsert=True)` атомарна:
- документа немає, тоді створюється;
- документ старіший, тоді оновлюється;
- повторна доставка або запізніле старе повідомлення: фільтр не збігається, MongoDB повертає `DuplicateKeyError`, і Consumer рахує це як «вже застосовано» (`ignored`).

Зсув Kafka фіксується вручну, **лише після** запису в MongoDB. Якщо MongoDB недоступна, Consumer чекає з експоненційною паузою (1, 2, 4... до 30 с) і повторює те саме повідомлення. Некоректні повідомлення потрапляють у колекцію `rejected_messages` з причиною, і потік не зупиняється.

## Структура проєкту

| Шлях | Призначення |
|---|---|
| `db/init.sql` | таблиця `books`, індекс, тригер `updated_at`, стартові дані |
| `producer/producer.py` | цикл синхронізації, формування повідомлень, публікація в Kafka |
| `producer/repository.py` | SQL-запити до PostgreSQL |
| `producer/state.py` | збереження водяного знака |
| `consumer/consumer.py` | читання з Kafka, повторні спроби, фіксація зсуву |
| `consumer/store.py` | валідація повідомлень, upsert у MongoDB |
| `docker-compose.yml`, `Dockerfile` | середовище |
| `tests/` | автоматичні тести |

## Тести

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
pytest                                   # 33 тести без жодних сервісів
TEST_POSTGRES_ADMIN_URL=postgresql://postgres:postgres@localhost:5432/postgres pytest   # + 3 тести зі справжнім PostgreSQL
```
Тести без брокерів перевіряють логіку Producer і Consumer (MongoDB імітує `mongomock`, Kafka замінена списком у пам'яті). Це не заміна запуску через Docker Compose: демонстрацію викладачеві треба показувати саме на ньому.

