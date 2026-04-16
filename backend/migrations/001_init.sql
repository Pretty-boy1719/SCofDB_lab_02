-- ============================================
-- Схема базы данных маркетплейса для lab_02
-- База совместима с lab_01, но запрет двойной оплаты
-- НЕ выносится в DB-trigger: его нужно показать и решить
-- на уровне транзакций приложения.
-- ============================================

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";


-- ============================================
-- Справочник статусов заказа
-- ============================================
CREATE TABLE IF NOT EXISTS order_statuses (
    status VARCHAR(20) PRIMARY KEY,
    description TEXT
);

INSERT INTO order_statuses (status, description) VALUES
    ('created', 'Order has been created'),
    ('paid', 'Order has been paid'),
    ('cancelled', 'Order has been cancelled'),
    ('shipped', 'Order has been shipped'),
    ('completed', 'Order has been completed')
ON CONFLICT (status) DO NOTHING;


-- ============================================
-- Пользователи
-- ============================================
CREATE TABLE IF NOT EXISTS users (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    email VARCHAR(255) NOT NULL,
    name VARCHAR(255) NOT NULL DEFAULT '',
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),

    CONSTRAINT users_email_unique UNIQUE (email),
    CONSTRAINT users_email_not_empty CHECK (btrim(email) <> ''),
    CONSTRAINT users_email_format CHECK (
        email ~ '^[a-zA-Z0-9_.+\-]+@[a-zA-Z0-9\-]+\.[a-zA-Z0-9\-.]+$'
    )
);


-- ============================================
-- Заказы
-- ============================================
CREATE TABLE IF NOT EXISTS orders (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id UUID NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'created',
    total_amount NUMERIC(12,2) NOT NULL DEFAULT 0,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),

    CONSTRAINT orders_user_fk FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
    CONSTRAINT orders_status_fk FOREIGN KEY (status) REFERENCES order_statuses(status),
    CONSTRAINT orders_total_amount_non_neg CHECK (total_amount >= 0)
);


-- ============================================
-- Позиции заказа
-- ============================================
CREATE TABLE IF NOT EXISTS order_items (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    order_id UUID NOT NULL,
    product_name VARCHAR(500) NOT NULL,
    price NUMERIC(12,2) NOT NULL,
    quantity INTEGER NOT NULL,
    subtotal NUMERIC(12,2) NOT NULL,

    CONSTRAINT order_items_order_fk FOREIGN KEY (order_id) REFERENCES orders(id) ON DELETE CASCADE,
    CONSTRAINT order_items_price_non_neg CHECK (price >= 0),
    CONSTRAINT order_items_quantity_positive CHECK (quantity > 0),
    CONSTRAINT order_items_product_not_empty CHECK (btrim(product_name) <> ''),
    CONSTRAINT order_items_subtotal_correct CHECK (subtotal = price * quantity)
);


-- ============================================
-- История изменения статусов
-- ============================================
CREATE TABLE IF NOT EXISTS order_status_history (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    order_id UUID NOT NULL,
    status VARCHAR(20) NOT NULL,
    changed_at TIMESTAMP NOT NULL DEFAULT NOW(),

    CONSTRAINT order_status_history_order_fk FOREIGN KEY (order_id) REFERENCES orders(id) ON DELETE CASCADE,
    CONSTRAINT order_status_history_status_fk FOREIGN KEY (status) REFERENCES order_statuses(status)
);


-- ============================================
-- Lab_02: двойная оплата не блокируется триггером в БД.
-- Иначе unsafe-сценарий не сможет воспроизвести race condition.
-- ============================================


-- ============================================
-- БОНУС: запись начального статуса при создании заказа
-- ============================================
CREATE OR REPLACE FUNCTION record_initial_order_status()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO order_status_history (id, order_id, status, changed_at)
    VALUES (uuid_generate_v4(), NEW.id, NEW.status, NOW());
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trigger_record_initial_order_status ON orders;
CREATE TRIGGER trigger_record_initial_order_status
    AFTER INSERT ON orders
    FOR EACH ROW
    EXECUTE FUNCTION record_initial_order_status();


-- ============================================
-- БОНУС: автоматический пересчёт total_amount
-- ============================================
CREATE OR REPLACE FUNCTION recalculate_order_total()
RETURNS TRIGGER AS $$
DECLARE
    target_order_id UUID;
BEGIN
    IF TG_OP = 'DELETE' THEN
        target_order_id := OLD.order_id;
    ELSE
        target_order_id := NEW.order_id;
    END IF;

    UPDATE orders
    SET total_amount = COALESCE(
        (SELECT SUM(price * quantity) FROM order_items WHERE order_id = target_order_id),
        0
    )
    WHERE id = target_order_id;

    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trigger_recalculate_order_total ON order_items;
CREATE TRIGGER trigger_recalculate_order_total
    AFTER INSERT OR UPDATE OR DELETE ON order_items
    FOR EACH ROW
    EXECUTE FUNCTION recalculate_order_total();
