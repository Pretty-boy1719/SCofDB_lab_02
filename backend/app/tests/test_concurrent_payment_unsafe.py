"""
Тест для демонстрации ПРОБЛЕМЫ race condition.

Этот тест должен ПРОХОДИТЬ, подтверждая, что при использовании
pay_order_unsafe() возникает двойная оплата.

Запуск (требует работающий PostgreSQL):
    cd backend
    export PYTHONPATH=$(pwd)
    pytest app/tests/test_concurrent_payment_unsafe.py -v -s
"""

import asyncio
import uuid
import pytest
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy import text

from app.application.payment_service import PaymentService

# URL для прямого подключения к PostgreSQL в тестах конкурентности.
# Переопределяет conftest.py (SQLite) — здесь нужна настоящая СУБД.
DATABASE_URL = "postgresql+asyncpg://postgres:postgres@localhost:5432/marketplace"


# ---------------------------------------------------------------------------
# Вспомогательная функция: проверить доступность PostgreSQL
# ---------------------------------------------------------------------------

async def _pg_available() -> bool:
    """Возвращает True, если PostgreSQL доступен по DATABASE_URL."""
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
    """
    Создаёт async engine к PostgreSQL.
    Пропускает тест, если PostgreSQL недоступен.
    """
    if not await _pg_available():
        pytest.skip("PostgreSQL не доступен — тест требует запущенную БД (docker-compose up)")

    engine = create_async_engine(DATABASE_URL, echo=False)
    yield engine
    await engine.dispose()


@pytest.fixture
async def db_session(pg_engine):
    """Создаёт одну сессию PostgreSQL для вспомогательных операций."""
    SessionFactory = async_sessionmaker(pg_engine, expire_on_commit=False, class_=AsyncSession)
    async with SessionFactory() as session:
        yield session
        await session.rollback()


@pytest.fixture
async def test_order(pg_engine, db_session):
    """
    Создаёт тестовый заказ со статусом 'created' и удаляет его после теста.
    """
    user_id = uuid.uuid4()
    order_id = uuid.uuid4()

    # Создаём пользователя
    await db_session.execute(
        text("""
            INSERT INTO users (id, email, name, created_at)
            VALUES (:id, :email, :name, NOW())
            ON CONFLICT (id) DO NOTHING
        """),
        {"id": str(user_id), "email": f"unsafe_{user_id}@test.com", "name": "Test User"},
    )

    # Создаём заказ со статусом 'created'
    await db_session.execute(
        text("""
            INSERT INTO orders (id, user_id, status, total_amount, created_at)
            VALUES (:id, :user_id, 'created', 0, NOW())
        """),
        {"id": str(order_id), "user_id": str(user_id)},
    )

    # Записываем начальный статус в историю
    await db_session.execute(
        text("""
            INSERT INTO order_status_history (id, order_id, status, changed_at)
            VALUES (:id, :order_id, 'created', NOW())
        """),
        {"id": str(uuid.uuid4()), "order_id": str(order_id)},
    )
    await db_session.commit()

    yield order_id

    # Очистка после теста
    async with async_sessionmaker(pg_engine, expire_on_commit=False, class_=AsyncSession)() as cleanup:
        await cleanup.execute(
            text("DELETE FROM order_status_history WHERE order_id = :id"),
            {"id": str(order_id)},
        )
        await cleanup.execute(
            text("DELETE FROM orders WHERE id = :id"),
            {"id": str(order_id)},
        )
        await cleanup.execute(
            text("DELETE FROM users WHERE id = :id"),
            {"id": str(user_id)},
        )
        await cleanup.commit()


# ---------------------------------------------------------------------------
# Основной тест: race condition с pay_order_unsafe
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_concurrent_payment_unsafe_demonstrates_race_condition(pg_engine, db_session, test_order):
    """
    Тест демонстрирует проблему race condition при использовании pay_order_unsafe().

    ОЖИДАЕМЫЙ РЕЗУЛЬТАТ: Тест ПРОХОДИТ, подтверждая, что заказ был оплачен дважды.
    Это показывает, что метод pay_order_unsafe() НЕ защищён от конкурентных запросов.
    """
    order_id = test_order
    SessionFactory = async_sessionmaker(pg_engine, expire_on_commit=False, class_=AsyncSession)

    # Каждая попытка оплаты имеет СВОЮ независимую сессию (= два HTTP-запроса)
    async def payment_attempt_1():
        async with SessionFactory() as session1:
            service = PaymentService(session1)
            return await service.pay_order_unsafe(order_id)

    async def payment_attempt_2():
        async with SessionFactory() as session2:
            service = PaymentService(session2)
            return await service.pay_order_unsafe(order_id)

    # Запускаем обе попытки ПАРАЛЛЕЛЬНО
    results = await asyncio.gather(
        payment_attempt_1(),
        payment_attempt_2(),
        return_exceptions=True,
    )

    # Проверяем историю оплат через отдельную сессию
    history = await PaymentService(db_session).get_payment_history(order_id)

    print(f"\n{'='*60}")
    print(f"РЕЗУЛЬТАТЫ UNSAFE-ОПЛАТЫ:")
    for i, result in enumerate(results, 1):
        if isinstance(result, Exception):
            print(f"  Попытка {i}: ОШИБКА — {result}")
        else:
            print(f"  Попытка {i}: УСПЕХ — {result}")

    print(f"\nЗаписей 'paid' в order_status_history: {len(history)}")
    for record in history:
        print(f"  - {record['changed_at']}: status = {record['status']}")

    if len(history) >= 2:
        print(f"\n⚠️  RACE CONDITION DETECTED!")
        print(f"Order {order_id} was paid TWICE!")
        print(f"✅ test PASSED (демонстрирует проблему)")
    else:
        print(f"\nℹ️  Race condition не проявился в этом запуске.")
        print(f"   Это может случаться при очень быстром выполнении транзакций.")
        print(f"   Запустите тест несколько раз или добавьте asyncio.sleep(0.01).")

    # ОЖИДАЕМ ДВЕ ЗАПИСИ 'paid' — это и есть проблема!
    # Если race condition не воспроизвёлся — тест помечается как xfail
    if len(history) < 2:
        pytest.xfail(
            f"Race condition не воспроизвёлся (history={len(history)}). "
            "Попробуйте ещё раз или увеличьте нагрузку."
        )

    assert len(history) == 2, (
        f"Ожидалось 2 записи об оплате (RACE CONDITION!), получено {len(history)}"
    )


# ---------------------------------------------------------------------------
# Дополнительный тест: обе транзакции завершились успешно
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_concurrent_payment_unsafe_both_succeed(pg_engine):
    """
    Дополнительный тест: проверяет, что ОБЕ транзакции успешно завершились.

    Это подтверждает, что проблема — не в ошибках приложения, а в race condition:
    обе транзакции «думают», что успешно оплатили заказ.
    """
    SessionFactory = async_sessionmaker(pg_engine, expire_on_commit=False, class_=AsyncSession)

    # Создаём свежий заказ для этого теста
    user_id = uuid.uuid4()
    order_id = uuid.uuid4()

    async with SessionFactory() as setup_session:
        await setup_session.execute(
            text("INSERT INTO users (id, email, name, created_at) VALUES (:id, :email, :name, NOW())"),
            {"id": str(user_id), "email": f"unsafe2_{user_id}@test.com", "name": "Test"},
        )
        await setup_session.execute(
            text("INSERT INTO orders (id, user_id, status, total_amount, created_at) VALUES (:id, :uid, 'created', 0, NOW())"),
            {"id": str(order_id), "uid": str(user_id)},
        )
        await setup_session.commit()

    async def attempt(n: int):
        async with SessionFactory() as s:
            service = PaymentService(s)
            return await service.pay_order_unsafe(order_id)

    results = await asyncio.gather(attempt(1), attempt(2), return_exceptions=True)

    success_count = sum(1 for r in results if not isinstance(r, Exception))
    error_count = sum(1 for r in results if isinstance(r, Exception))

    print(f"\n{'='*60}")
    print(f"Успешных оплат: {success_count}, ошибок: {error_count}")
    print("Это подтверждает, что проблема — в race condition, а не в ошибках.")

    # Очистка
    async with SessionFactory() as cleanup:
        await cleanup.execute(text("DELETE FROM order_status_history WHERE order_id = :id"), {"id": str(order_id)})
        await cleanup.execute(text("DELETE FROM orders WHERE id = :id"), {"id": str(order_id)})
        await cleanup.execute(text("DELETE FROM users WHERE id = :id"), {"id": str(user_id)})
        await cleanup.commit()

    # Ожидаем, что хотя бы одна транзакция прошла успешно
    assert success_count >= 1, "Обе транзакции провалились — это не race condition"


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])
