-- Предметна область: книги в бібліотеці.
-- Скрипт виконується один раз, при першому створенні бази контейнером postgres.

CREATE TABLE IF NOT EXISTS books (
    id         SERIAL       PRIMARY KEY,                       -- стабільний унікальний ідентифікатор
    title      VARCHAR(255) NOT NULL,
    author     VARCHAR(255) NOT NULL,
    copies     INTEGER      NOT NULL DEFAULT 1 CHECK (copies >= 0),
    updated_at TIMESTAMPTZ  NOT NULL DEFAULT clock_timestamp() -- час останньої зміни
);

-- Producer шукає змінені записи за парою (updated_at, id)
CREATE INDEX IF NOT EXISTS idx_books_updated_at_id ON books (updated_at, id);

-- updated_at оновлюється автоматично при кожному INSERT/UPDATE,

CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_books_updated_at ON books;
CREATE TRIGGER trg_books_updated_at
    BEFORE INSERT OR UPDATE ON books
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

INSERT INTO books (id, title, author, copies) VALUES
    (1, 'Кобзар',               'Тарас Шевченко',       5),
    (2, 'Лісова пісня',         'Леся Українка',        3),
    (3, 'Intermezzo',           'Михайло Коцюбинський', 2);

-- після вставки з явними id вирівнюємо лічильник SERIAL
SELECT setval('books_id_seq', (SELECT MAX(id) FROM books));
