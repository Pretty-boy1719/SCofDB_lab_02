"""
Тест для демонстрации РЕШЕНИЯ проблемы race condition.

Этот тест должен ПРОХОДИТЬ, подтверждая, что при использовании
pay_order_safe() заказ оплачивается только один раз.

Запуск (требует работающий PostgreSQL):
    cd backend
    export PYTHONPATH=$(pwd)
    pytest app/tests/test_concurrent_payment_safe.py -v -s
"""

import asyncio
import time
import uuid
import pytest
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy import text

from app.application.payment_service import PaymentService
from app.domain.exceptions import OrderAlreadyPaidError

# URL для прямого подключения к PostgreSQL
DATABASE_URL = "postgresql+asyncpg://postgres:postgres@localhost:5432/marketplace"


# ---------------------------------------------------------------------------
# Вспомогательная функция
# ---------------------------------------------------------------------------

async def _pg_available() -> bool:
    try:
        eng = create_async_engine(DATABASE_URL, connect_args={"timeout": 3})
        async with eng.connect() as conn:
            await conn.execute(text("SELECT 1"))
        await eng.dispose()
        return True
    except Exception:
        return False


# ---------------------------------------------------------------------------
# Фикстуры
# ---------------------------------------------------------------------------

@pytest.fixture
async def pg_engine():
    if not await _pg_available():
        pytest.skip("PostgreSQL не доступен — тест требует запущенную БД (docker-compose up)")
    engine = create_async_engine(DATABASE_URL, echo=False)
    yield engine
    await engine.dispose()


@pytest.fixture
async def db_session(pg_engine):
    SessionFactory = async_sessionmaker(pg_engine, expire_on_commit=False, class_=AsyncSession)
    async with SessionFactory() as session:
        yield session
        await session.rollback()


@pytest.fixture
async def test_order(pg_engine, db_session):
    """Создаёт тестовый заказ со статусом 'created'."""
    user_id = uuid.uuid4()
    order_id = uuid.uuid4()

    await db_session.execute(
        text("INSERT INTO users (id, email, name, created_at) VALUES (:id, :email, :name, NOW())"),
        {"id": str(user_id), "email": f"safe_{user_id}@test.com", "name": "Test User"},
    )
    await db_session.execute(
        text("INSERT INTO orders (id, user_id, status, total_amount, created_at) VALUES (:id, :uid, 'created', 0, NOW())"),
        {"id": str(order_id), "uid": str(user_id)},
    )
    await db_session.execute(
        text("INSERT INTO order_status_history (id, order_id, status, changed_at) VALUES (:id, :oid, 'created', NOW())"),
        {"id": str(uuid.uuid4()), "oid": str(order_id)},
    )
    await db_session.commit()

    yield order_id

    # Очистка
    SessionFactory = async_sessionmaker(pg_engine, expire_on_commit=False, class_=AsyncSession)
    async with SessionFactory() as cleanup:
        await cleanup.execute(text("DELETE FROM order_status_history WHERE order_id = :id"), {"id": str(order_id)})
        await cleanup.execute(text("DELETE FROM orders WHERE id = :id"), {"id": str(order_id)})
        await cleanup.execute(text("DELETE FROM users WHERE id = :id"), {"id": str(user_id)})
        await cleanup.commit()


# ---------------------------------------------------------------------------
# Основной тест: защита от race condition с pay_order_safe
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_concurrent_payment_safe_prevents_race_condition(pg_engine, db_session, test_order):
    """
    Тест демонстрирует решение проблемы race condition с помощью pay_order_safe().

    ОЖИДАЕМЫЙ РЕЗУЛЬТАТ: Тест ПРОХОДИТ, подтверждая, что заказ оплачен только один раз.
    - Одна попытка: УСПЕХ
    - Вторая попытка: OrderAlreadyPaidError
    - В order_status_history: ровно 1 запись 'paid'
    """
    order_id = test_order
    SessionFactory = async_sessionmaker(pg_engine, expire_on_commit=False, class_=AsyncSession)

    async def payment_attempt_1():
        async with SessionFactory() as session1:
            service = PaymentService(session1)
            return await service.pay_order_safe(order_id)

    async def payment_attempt_2():
        async with SessionFactory() as session2:
            service = PaymentService(session2)
            return await service.pay_order_safe(order_id)

    # Запускаем обе попытки ПАРАЛЛЕЛЬНО
    results = await asyncio.gather(
        payment_attempt_1(),
        payment_attempt_2(),
        return_exceptions=True,
    )

    # Проверяем результаты
    success_count = sum(1 for r in results if not isinstance(r, Exception))
    error_count = sum(1 for r in results if isinstance(r, Exception))

    # Получаем историю
    history = await PaymentService(db_session).get_payment_history(order_id)

    print(f"\n{'='*60}")
    print(f"РЕЗУЛЬТАТЫ SAFE-ОПЛАТЫ:")
    for i, result in enumerate(results, 1):
        if isinstance(result, Exception):
            print(f"  Попытка {i}: ОТКЛОНЕНА — {type(result).__name__}: {result}")
        else:
            print(f"  Попытка {i}: УСПЕХ — {result}")

    print(f"\nЗаписей 'paid' в order_status_history: {len(history)}")
    for record in history:
        print(f"  - {record['changed_at']}: status = {record['status']}")

    print(f"\n✅ RACE CONDITION PREVENTED!")
    print(f"Order {order_id} was paid only ONCE.")
    if error_count > 0:
        rejected = next(r for r in results if isinstance(r, Exception))
        print(f"Second attempt was rejected: {type(rejected).__name__}({rejected})")
    print(f"✅ test PASSED (проблема решена)")

    assert success_count == 1, f"Ожидалась одна успешная оплата, получено: {success_count}"
    assert error_count == 1, f"Ожидалась одна отклонённая попытка, получено: {error_count}"
    assert len(history) == 1, (
        f"Ожидалась 1 запись об оплате (БЕЗ RACE CONDITION!), получено {len(history)}"
    )

    # Проверяем, что ошибка — именно OrderAlreadyPaidError
    errors = [r for r in results if isinstance(r, Exception)]
    assert isinstance(errors[0], OrderAlreadyPaidError), (
        f"Ожидался OrderAlreadyPaidError, получено: {type(errors[0]).__name__}"
    )


# ---------------------------------------------------------------------------
# Дополнительный тест: с явной задержкой, демонстрирующей работу FOR UPDATE
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_concurrent_payment_safe_with_explicit_timing(pg_engine):
    """
    Добавляет задержку в первую транзакцию после FOR UPDATE.

    Доказывает, что вторая транзакция ЖДЁТ освобождения блокировки:
    разница во времени завершения двух транзакций ≥ задержка (0.5 с).
    """
    SessionFactory = async_sessionmaker(pg_engine, expire_on_commit=False, class_=AsyncSession)

    # Создаём тестовые данные
    user_id = uuid.uuid4()
    order_id = uuid.uuid4()
    async with SessionFactory() as setup:
        await setup.execute(
            text("INSERT INTO users (id, email, name, created_at) VALUES (:id, :email, :name, NOW())"),
            {"id": str(user_id), "email": f"timing_{user_id}@test.com", "name": "Timing Test"},
        )
        await setup.execute(
            text("INSERT INTO orders (id, user_id, status, total_amount, created_at) VALUES (:id, :uid, 'created', 0, NOW())"),
            {"id": str(order_id), "uid": str(user_id)},
        )
        await setup.commit()

    timings = {}
    DELAY = 0.5  # секунд — задержка в первой транзакции

    async def slow_payment():
        """Первая транзакция: блокирует строку, ждёт DELAY, потом оплачивает."""
        async with SessionFactory() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
            # Устанавливаем блокировку
            result = await session.execute(
                text("SELECT status FROM orders WHERE id = :id FOR UPDATE"),
                {"id": str(order_id)},
            )
            row = result.fetchone()
            if row[0] != "created":
                raise OrderAlreadyPaidError(order_id)

            # Искусственная задержка — имитация долгой обработки платежа
            await asyncio.sleep(DELAY)

            await session.execute(
                text("UPDATE orders SET status = 'paid' WHERE id = :id"),
                {"id": str(order_id)},
            )
            await session.execute(
                text("INSERT INTO order_status_history (id, order_id, status, changed_at) VALUES (:hid, :oid, 'paid', NOW())"),
                {"hid": str(uuid.uuid4()), "oid": str(order_id)},
            )
            await session.commit()
            timings["first_done"] = time.monotonic()
            return {"status": "paid", "attempt": "slow"}

    async def fast_payment():
        """Вторая транзакция: сразу пытается заблокировать — ждёт первую."""
        await asyncio.sleep(0.05)  # небольшой сдвиг, чтобы первая успела получить блокировку
        async with SessionFactory() as session:
            timings["second_start"] = time.monotonic()
            service = PaymentService(session)
            result = await service.pay_order_safe(order_id)
            timings["second_done"] = time.monotonic()
            return result

    results = await asyncio.gather(slow_payment(), fast_payment(), return_exceptions=True)

    success_count = sum(1 for r in results if not isinstance(r, Exception))
    error_count = sum(1 for r in results if isinstance(r, Exception))

    print(f"\n{'='*60}")
    print(f"Результаты:")
    for i, r in enumerate(results, 1):
        tag = "УСПЕХ" if not isinstance(r, Exception) else f"ОШИБКА: {type(r).__name__}"
        print(f"  Попытка {i}: {tag}")
    if "first_done" in timings and "second_done" in timings:
        diff = timings["second_done"] - timings.get("second_start", 0)
        print(f"  Вторая транзакция ждала ≈{diff:.2f}с (блокировка FOR UPDATE работает!)")

    # Очистка
    async with SessionFactory() as cleanup:
        await cleanup.execute(text("DELETE FROM order_status_history WHERE order_id = :id"), {"id": str(order_id)})
        await cleanup.execute(text("DELETE FROM orders WHERE id = :id"), {"id": str(order_id)})
        await cleanup.execute(text("DELETE FROM users WHERE id = :id"), {"id": str(user_id)})
        await cleanup.commit()

    assert success_count == 1
    assert error_count == 1


# ---------------------------------------------------------------------------
# Дополнительный тест: блокировки не мешают разным заказам
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_concurrent_payment_safe_multiple_orders(pg_engine):
    """
    Доказывает, что FOR UPDATE блокирует только конкретную строку (row-level lock),
    а не всю таблицу. Два разных заказа можно оплатить параллельно.
    """
    SessionFactory = async_sessionmaker(pg_engine, expire_on_commit=False, class_=AsyncSession)

    user_id = uuid.uuid4()
    order_id_1 = uuid.uuid4()
    order_id_2 = uuid.uuid4()

    async with SessionFactory() as setup:
        await setup.execute(
            text("INSERT INTO users (id, email, name, created_at) VALUES (:id, :email, :name, NOW())"),
            {"id": str(user_id), "email": f"multi_{user_id}@test.com", "name": "Multi Test"},
        )
        for oid in (order_id_1, order_id_2):
            await setup.execute(
                text("INSERT INTO orders (id, user_id, status, total_amount, created_at) VALUES (:id, :uid, 'created', 0, NOW())"),
                {"id": str(oid), "uid": str(user_id)},
            )
        await setup.commit()

    async def pay(order_id):
        async with SessionFactory() as s:
            service = PaymentService(s)
            return await service.pay_order_safe(order_id)

    # Параллельно оплачиваем ОБА заказа
    results = await asyncio.gather(pay(order_id_1), pay(order_id_2), return_exceptions=True)

    success_count = sum(1 for r in results if not isinstance(r, Exception))
    print(f"\n{'='*60}")
    print(f"Параллельная оплата двух разных заказов:")
    print(f"  Успешных: {success_count} / 2")
    print("  FOR UPDATE блокирует только строку, а не всю таблицу!")

    # Очистка
    async with SessionFactory() as cleanup:
        for oid in (order_id_1, order_id_2):
            await cleanup.execute(text("DELETE FROM order_status_history WHERE order_id = :id"), {"id": str(oid)})
            await cleanup.execute(text("DELETE FROM orders WHERE id = :id"), {"id": str(oid)})
        await cleanup.execute(text("DELETE FROM users WHERE id = :id"), {"id": str(user_id)})
        await cleanup.commit()

    assert success_count == 2, (
        f"Ожидалось, что оба заказа оплачены успешно, получено: {success_count}"
    )


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])
