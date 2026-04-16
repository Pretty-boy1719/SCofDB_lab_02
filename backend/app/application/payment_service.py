"""Сервис для демонстрации конкурентных оплат.

Этот модуль содержит два метода оплаты:
1. pay_order_unsafe() - небезопасная реализация (READ COMMITTED без блокировок)
2. pay_order_safe() - безопасная реализация (REPEATABLE READ + FOR UPDATE)
"""

import asyncio
import uuid
from datetime import UTC, datetime

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.exceptions import OrderAlreadyPaidError, OrderNotFoundError


class PaymentService:
    """Сервис для обработки платежей с разными уровнями изоляции."""

    def __init__(self, session: AsyncSession):
        self.session = session

    async def pay_order_unsafe(self, order_id: uuid.UUID) -> dict:
        """
        НЕБЕЗОПАСНАЯ реализация оплаты заказа.

        Использует READ COMMITTED (по умолчанию) без блокировок.
        ЛОМАЕТСЯ при конкурентных запросах — может привести к двойной оплате!

        Механизм race condition:
        1. Обе сессии читают status='created' до того, как любая из них сделала UPDATE
        2. Обе проходят Python-проверку и выполняют UPDATE (без AND status='created')
        3. Обе вставляют запись в историю и делают COMMIT
        → Результат: два вхождения 'paid' в order_status_history
        """
        # Шаг 1: читаем текущий статус заказа
        result = await self.session.execute(
            text("SELECT status FROM orders WHERE id = :order_id"),
            {"order_id": str(order_id)},
        )
        row = result.fetchone()
        if row is None:
            raise OrderNotFoundError(order_id)

        status = row[0]

        # Шаг 2: проверяем статус только в Python — уязвимое место!
        # К моменту UPDATE другая транзакция могла уже изменить статус,
        # но мы не перечитываем его с блокировкой.
        if status != "created":
            raise OrderAlreadyPaidError(order_id)

        # Шаг 3: меняем статус на 'paid' — БЕЗ AND status='created' в WHERE.
        # Это означает, что UPDATE всегда применяется, даже если параллельная
        # транзакция уже установила статус 'paid'. Вторая транзакция «перезапишет»
        # 'paid' на 'paid' — физически без изменений, но строка считается обновлённой.
        await self.session.execute(
            text("UPDATE orders SET status = 'paid' WHERE id = :order_id"),
            {"order_id": str(order_id)},
        )

        # Шаг 4: записываем в историю (оба потока запишут сюда свою запись!)
        await self.session.execute(
            text("""
                INSERT INTO order_status_history (id, order_id, status, changed_at)
                VALUES (:id, :order_id, 'paid', :changed_at)
            """),
            {
                "id": str(uuid.uuid4()),
                "order_id": str(order_id),
                "changed_at": datetime.now(UTC).replace(tzinfo=None),
            },
        )

        # Шаг 5: фиксируем транзакцию
        await self.session.commit()

        return {"order_id": str(order_id), "status": "paid"}

    async def pay_order_safe(self, order_id: uuid.UUID) -> dict:
        """
        БЕЗОПАСНАЯ реализация оплаты заказа.

        Использует REPEATABLE READ + FOR UPDATE для предотвращения race condition.

        Механизм защиты:
        1. FOR UPDATE блокирует строку эксклюзивно — вторая транзакция ждёт
        2. После снятия блокировки вторая транзакция читает актуальный статус 'paid'
        3. Проверка статуса отклоняет вторую попытку → OrderAlreadyPaidError
        → Результат: одна запись 'paid' в order_status_history
        """
        try:
            # Шаг 1: устанавливаем уровень изоляции REPEATABLE READ
            await self.session.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            )

            # Шаг 2: читаем статус С блокировкой строки (FOR UPDATE).
            # Параллельная транзакция, дойдя до этого же SELECT FOR UPDATE,
            # будет ЖДАТЬ, пока текущая транзакция не сделает COMMIT или ROLLBACK.
            result = await self.session.execute(
                text("SELECT status FROM orders WHERE id = :order_id FOR UPDATE"),
                {"order_id": str(order_id)},
            )
            row = result.fetchone()
            if row is None:
                raise OrderNotFoundError(order_id)

            status = row[0]

            # Шаг 3: проверяем статус.
            # После снятия блокировки вторая транзакция увидит уже актуальное 'paid'.
            if status != "created":
                await self.session.rollback()
                raise OrderAlreadyPaidError(order_id)

            # Шаг 4: меняем статус на 'paid'
            await self.session.execute(
                text("UPDATE orders SET status = 'paid' WHERE id = :order_id"),
                {"order_id": str(order_id)},
            )

            # Шаг 5: записываем в историю
            await self.session.execute(
                text("""
                    INSERT INTO order_status_history (id, order_id, status, changed_at)
                    VALUES (:id, :order_id, 'paid', :changed_at)
                """),
                {
                    "id": str(uuid.uuid4()),
                    "order_id": str(order_id),
                    "changed_at": datetime.now(UTC).replace(tzinfo=None),
                },
            )

            # Шаг 6: фиксируем транзакцию (блокировка снимается)
            await self.session.commit()
        except DBAPIError as exc:
            await self.session.rollback()
            current_status = await self._get_current_status(order_id)
            if current_status == "paid":
                raise OrderAlreadyPaidError(order_id) from exc
            raise

        return {"order_id": str(order_id), "status": "paid"}

    async def get_payment_history(self, order_id: uuid.UUID) -> list[dict]:
        """
        Получить историю оплат для заказа.

        Используется для проверки, сколько раз был оплачен заказ.
        """
        result = await self.session.execute(
            text("""
                SELECT id, order_id, status, changed_at
                FROM order_status_history
                WHERE order_id = :order_id AND status = 'paid'
                ORDER BY changed_at
            """),
            {"order_id": str(order_id)},
        )
        rows = result.fetchall()
        return [
            {
                "id": str(row.id),
                "order_id": str(row.order_id),
                "status": row.status,
                "changed_at": str(row.changed_at),
            }
            for row in rows
        ]

    async def _get_current_status(self, order_id: uuid.UUID) -> str | None:
        result = await self.session.execute(
            text("SELECT status FROM orders WHERE id = :order_id"),
            {"order_id": str(order_id)},
        )
        row = result.fetchone()
        if row is None:
            return None
        return row[0]
