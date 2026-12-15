-- Web ЛР6, О6.1. Допоміжний частковий індекс для заповнення порціями: рядки без типу знаходяться без
-- повного перегляду таблиці. CONCURRENTLY не блокує записів, тому файл виконується поза транзакцією
-- (.notx.sql). Індекс видаляє крок скорочення 013: після NOT NULL він завжди порожній.
CREATE INDEX CONCURRENTLY IF NOT EXISTS booking_visit_type_missing ON booking (id) WHERE visit_type IS NULL;
