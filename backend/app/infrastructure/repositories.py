"""Реализация репозиториев с использованием SQLAlchemy."""

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Optional, List

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.user import User
from app.domain.order import Order, OrderItem, OrderStatus, OrderStatusChange


class UserRepository:
    """Репозиторий для User."""

    def __init__(self, session: AsyncSession):
        self.session = session

    async def save(self, user: User) -> None:
        await self.session.execute(
            text("""
                INSERT INTO users (id, email, name, created_at)
                VALUES (:id, :email, :name, :created_at)
                ON CONFLICT (id) DO UPDATE SET
                    email      = EXCLUDED.email,
                    name       = EXCLUDED.name
            """),
            {
                "id": str(user.id),
                "email": user.email,
                "name": user.name,
                "created_at": user.created_at,
            },
        )

    async def find_by_id(self, user_id: uuid.UUID) -> Optional[User]:
        result = await self.session.execute(
            text("SELECT id, email, name, created_at FROM users WHERE id = :id"),
            {"id": str(user_id)},
        )
        row = result.fetchone()
        if row is None:
            return None
        return _row_to_user(row)

    async def find_by_email(self, email: str) -> Optional[User]:
        result = await self.session.execute(
            text("SELECT id, email, name, created_at FROM users WHERE email = :email"),
            {"email": email},
        )
        row = result.fetchone()
        if row is None:
            return None
        return _row_to_user(row)

    async def find_all(self) -> List[User]:
        result = await self.session.execute(
            text("SELECT id, email, name, created_at FROM users ORDER BY created_at")
        )
        return [_row_to_user(row) for row in result.fetchall()]


class OrderRepository:
    """Репозиторий для Order."""

    def __init__(self, session: AsyncSession):
        self.session = session

    async def save(self, order: Order) -> None:
        await self.session.execute(
            text("""
                INSERT INTO orders (id, user_id, status, total_amount, created_at)
                VALUES (:id, :user_id, :status, :total_amount, :created_at)
                ON CONFLICT (id) DO UPDATE SET
                    status       = EXCLUDED.status,
                    total_amount = EXCLUDED.total_amount
            """),
            {
                "id": str(order.id),
                "user_id": str(order.user_id),
                "status": order.status.value,
                "total_amount": str(order.total_amount),
                "created_at": order.created_at,
            },
        )

        for item in order.items:
            await self.session.execute(
                text("""
                    INSERT INTO order_items
                        (id, order_id, product_name, price, quantity, subtotal)
                    VALUES
                        (:id, :order_id, :product_name, :price, :quantity, :subtotal)
                    ON CONFLICT (id) DO NOTHING
                """),
                {
                    "id": str(item.id),
                    "order_id": str(order.id),
                    "product_name": item.product_name,
                    "price": str(item.price),
                    "quantity": item.quantity,
                    "subtotal": str(item.subtotal),
                },
            )

        for change in order.status_history:
            await self.session.execute(
                text("""
                    INSERT INTO order_status_history
                        (id, order_id, status, changed_at)
                    VALUES
                        (:id, :order_id, :status, :changed_at)
                    ON CONFLICT (id) DO NOTHING
                """),
                {
                    "id": str(change.id),
                    "order_id": str(order.id),
                    "status": change.status.value,
                    "changed_at": change.changed_at,
                },
            )

    async def find_by_id(self, order_id: uuid.UUID) -> Optional[Order]:
        result = await self.session.execute(
            text("""
                SELECT id, user_id, status, total_amount, created_at
                FROM orders WHERE id = :id
            """),
            {"id": str(order_id)},
        )
        row = result.fetchone()
        if row is None:
            return None

        order = object.__new__(Order)
        order.id = uuid.UUID(str(row.id))
        order.user_id = uuid.UUID(str(row.user_id))
        order.status = OrderStatus(row.status)
        order.total_amount = Decimal(str(row.total_amount))
        order.created_at = _ensure_datetime(row.created_at)

        items_result = await self.session.execute(
            text("""
                SELECT id, order_id, product_name, price, quantity
                FROM order_items WHERE order_id = :order_id
            """),
            {"order_id": str(order_id)},
        )
        order.items = []
        for irow in items_result.fetchall():
            item = object.__new__(OrderItem)
            item.id = uuid.UUID(str(irow.id))
            item.order_id = uuid.UUID(str(irow.order_id))
            item.product_name = irow.product_name
            item.price = Decimal(str(irow.price))
            item.quantity = irow.quantity
            order.items.append(item)

        history_result = await self.session.execute(
            text("""
                SELECT id, order_id, status, changed_at
                FROM order_status_history
                WHERE order_id = :order_id
                ORDER BY changed_at
            """),
            {"order_id": str(order_id)},
        )
        order.status_history = []
        for hrow in history_result.fetchall():
            change = object.__new__(OrderStatusChange)
            change.id = uuid.UUID(str(hrow.id))
            change.order_id = uuid.UUID(str(hrow.order_id))
            change.status = OrderStatus(hrow.status)
            change.changed_at = _ensure_datetime(hrow.changed_at)
            order.status_history.append(change)

        return order

    async def find_by_user(self, user_id: uuid.UUID) -> List[Order]:
        result = await self.session.execute(
            text("SELECT id FROM orders WHERE user_id = :user_id ORDER BY created_at"),
            {"user_id": str(user_id)},
        )
        orders = []
        for row in result.fetchall():
            order = await self.find_by_id(uuid.UUID(str(row.id)))
            if order is not None:
                orders.append(order)
        return orders

    async def find_all(self) -> List[Order]:
        result = await self.session.execute(
            text("SELECT id FROM orders ORDER BY created_at")
        )
        orders = []
        for row in result.fetchall():
            order = await self.find_by_id(uuid.UUID(str(row.id)))
            if order is not None:
                orders.append(order)
        return orders


def _row_to_user(row) -> User:
    user = object.__new__(User)
    user.id = uuid.UUID(str(row.id))
    user.email = row.email
    user.name = row.name
    user.created_at = _ensure_datetime(row.created_at)
    return user


def _ensure_datetime(value) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
            try:
                return datetime.strptime(value, fmt)
            except ValueError:
                continue
    return value
