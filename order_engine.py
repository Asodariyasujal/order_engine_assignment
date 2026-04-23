import hashlib
import json
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Dict, Iterable, List, Optional


ORDER_INIT = "INIT"
ORDER_PROCESSING = "PROCESSING"
ORDER_SUCCESS = "SUCCESS"
ORDER_FAILED = "FAILED"
ORDER_ROLLED_BACK = "ROLLED_BACK"

FINAL_STATES = {ORDER_SUCCESS, ORDER_FAILED, ORDER_ROLLED_BACK}


class OrderError(Exception):
    pass


class IdempotencyConflict(OrderError):
    pass


class OrderInProgress(OrderError):
    pass


class OrderEngine:
    def __init__(self, db_path: str = "order_engine.db") -> None:
        self.db_path = str(Path(db_path))
        self._local = threading.local()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        connection = getattr(self._local, "connection", None)
        if connection is None:
            connection = sqlite3.connect(
                self.db_path,
                timeout=15,
                isolation_level=None,
                check_same_thread=False,
            )
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("PRAGMA foreign_keys = ON")
            self._local.connection = connection
        return connection

    def _init_db(self) -> None:
        conn = self._connect()
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS products (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                stock INTEGER NOT NULL CHECK (stock >= 0)
            );

            CREATE TABLE IF NOT EXISTS orders (
                id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                idempotency_key TEXT NOT NULL UNIQUE,
                state TEXT NOT NULL,
                failure_reason TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS order_items (
                order_id TEXT NOT NULL,
                product_id TEXT NOT NULL,
                quantity INTEGER NOT NULL CHECK (quantity > 0),
                PRIMARY KEY (order_id, product_id),
                FOREIGN KEY (order_id) REFERENCES orders(id) ON DELETE CASCADE,
                FOREIGN KEY (product_id) REFERENCES products(id)
            );

            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                request_hash TEXT NOT NULL,
                order_id TEXT,
                status TEXT NOT NULL,
                response_json TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                FOREIGN KEY (order_id) REFERENCES orders(id)
            );
            """
        )

    def seed_products(self, products: Iterable[Dict[str, object]]) -> None:
        conn = self._connect()
        with conn:
            conn.executemany(
                """
                INSERT INTO products (id, name, stock)
                VALUES (:id, :name, :stock)
                ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name,
                    stock = excluded.stock
                """,
                list(products),
            )

    def get_inventory(self) -> List[Dict[str, object]]:
        conn = self._connect()
        rows = conn.execute(
            "SELECT id, name, stock FROM products ORDER BY id"
        ).fetchall()
        return [dict(row) for row in rows]

    def get_order(self, order_id: str) -> Optional[Dict[str, object]]:
        conn = self._connect()
        order = conn.execute(
            """
            SELECT id, user_id, idempotency_key, state, failure_reason, created_at, updated_at
            FROM orders
            WHERE id = ?
            """,
            (order_id,),
        ).fetchone()
        if order is None:
            return None

        items = conn.execute(
            """
            SELECT product_id, quantity
            FROM order_items
            WHERE order_id = ?
            ORDER BY product_id
            """,
            (order_id,),
        ).fetchall()
        response = dict(order)
        response["items"] = [dict(item) for item in items]
        return response

    def place_order(
        self,
        user_id: str,
        items: Iterable[Dict[str, object]],
        idempotency_key: str,
        payment_outcome: str = "SUCCESS",
        payment_delay_seconds: float = 0.0,
    ) -> Dict[str, object]:
        user_id = str(user_id).strip()
        idempotency_key = str(idempotency_key).strip()
        if not user_id:
            raise OrderError("user_id is required")
        if not idempotency_key:
            raise OrderError("idempotency_key is required")
        if payment_delay_seconds < 0:
            raise OrderError("payment_delay_seconds cannot be negative")

        normalized_items = self._normalize_items(items)
        request_hash = self._request_hash(user_id, normalized_items)
        conn = self._connect()

        conn.execute("BEGIN IMMEDIATE")
        try:
            existing = conn.execute(
                """
                SELECT key, request_hash, order_id, status, response_json
                FROM idempotency_keys
                WHERE key = ?
                """,
                (idempotency_key,),
            ).fetchone()

            if existing is not None:
                if existing["request_hash"] != request_hash:
                    raise IdempotencyConflict(
                        f"idempotency key '{idempotency_key}' was already used for a different request"
                    )
                if existing["status"] == "COMPLETED" and existing["response_json"]:
                    conn.execute("COMMIT")
                    return json.loads(existing["response_json"])
                raise OrderInProgress(
                    f"order for idempotency key '{idempotency_key}' is already being processed"
                )

            now = time.time()
            conn.execute(
                """
                INSERT INTO idempotency_keys (key, request_hash, status, created_at, updated_at)
                VALUES (?, ?, 'IN_PROGRESS', ?, ?)
                """,
                (idempotency_key, request_hash, now, now),
            )

            order_id = str(uuid.uuid4())
            conn.execute(
                """
                INSERT INTO orders (id, user_id, idempotency_key, state, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (order_id, user_id, idempotency_key, ORDER_INIT, now, now),
            )

            unknown_products = self._find_unknown_products(conn, normalized_items)
            if unknown_products:
                self._update_order_state(conn, order_id, ORDER_PROCESSING)
                response = self._finalize(
                    conn=conn,
                    order_id=order_id,
                    idempotency_key=idempotency_key,
                    state=ORDER_FAILED,
                    failure_reason=f"unknown products: {', '.join(unknown_products)}",
                )
                conn.execute("COMMIT")
                return response

            conn.executemany(
                """
                INSERT INTO order_items (order_id, product_id, quantity)
                VALUES (?, ?, ?)
                """,
                [
                    (order_id, item["product_id"], item["quantity"])
                    for item in normalized_items
                ],
            )
            self._update_order_state(conn, order_id, ORDER_PROCESSING)
            conn.execute(
                """
                UPDATE idempotency_keys
                SET order_id = ?, updated_at = ?
                WHERE key = ?
                """,
                (order_id, time.time(), idempotency_key),
            )

            unavailable = self._reserve_inventory(conn, normalized_items)
            if unavailable:
                reason = f"insufficient stock for: {', '.join(unavailable)}"
                response = self._finalize(
                    conn=conn,
                    order_id=order_id,
                    idempotency_key=idempotency_key,
                    state=ORDER_FAILED,
                    failure_reason=reason,
                )
                conn.execute("COMMIT")
                return response

            if payment_delay_seconds > 0:
                time.sleep(payment_delay_seconds)

            outcome = payment_outcome.upper()
            if outcome not in {"SUCCESS", "FAILURE"}:
                self._restore_inventory(conn, normalized_items)
                response = self._finalize(
                    conn=conn,
                    order_id=order_id,
                    idempotency_key=idempotency_key,
                    state=ORDER_ROLLED_BACK,
                    failure_reason=f"unsupported payment outcome: {payment_outcome}",
                )
                conn.execute("COMMIT")
                return response

            if outcome != "SUCCESS":
                self._restore_inventory(conn, normalized_items)
                response = self._finalize(
                    conn=conn,
                    order_id=order_id,
                    idempotency_key=idempotency_key,
                    state=ORDER_ROLLED_BACK,
                    failure_reason="payment failed, inventory restored",
                )
                conn.execute("COMMIT")
                return response

            response = self._finalize(
                conn=conn,
                order_id=order_id,
                idempotency_key=idempotency_key,
                state=ORDER_SUCCESS,
                failure_reason=None,
            )
            conn.execute("COMMIT")
            return response
        except Exception:
            conn.execute("ROLLBACK")
            raise

    def _normalize_items(
        self, items: Iterable[Dict[str, object]]
    ) -> List[Dict[str, int]]:
        grouped: Dict[str, int] = {}
        for item in items:
            product_id = str(item["product_id"]).strip()
            quantity = int(item["quantity"])
            if not product_id:
                raise OrderError("product_id is required")
            if quantity <= 0:
                raise OrderError("quantity must be greater than zero")
            grouped[product_id] = grouped.get(product_id, 0) + quantity

        if not grouped:
            raise OrderError("an order must contain at least one item")

        return [
            {"product_id": product_id, "quantity": quantity}
            for product_id, quantity in sorted(grouped.items())
        ]

    def _request_hash(self, user_id: str, items: List[Dict[str, int]]) -> str:
        payload = json.dumps(
            {"user_id": user_id, "items": items},
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def _reserve_inventory(
        self,
        conn: sqlite3.Connection,
        items: List[Dict[str, int]],
    ) -> List[str]:
        unavailable: List[str] = []
        for item in items:
            result = conn.execute(
                """
                UPDATE products
                SET stock = stock - ?
                WHERE id = ? AND stock >= ?
                """,
                (item["quantity"], item["product_id"], item["quantity"]),
            )
            if result.rowcount != 1:
                product_exists = conn.execute(
                    "SELECT 1 FROM products WHERE id = ?",
                    (item["product_id"],),
                ).fetchone()
                if product_exists is None:
                    unavailable.append(f"{item['product_id']} (unknown product)")
                else:
                    unavailable.append(item["product_id"])

        if unavailable:
            self._restore_inventory(
                conn,
                [item for item in items if item["product_id"] not in unavailable],
            )

        return unavailable

    def _find_unknown_products(
        self,
        conn: sqlite3.Connection,
        items: List[Dict[str, int]],
    ) -> List[str]:
        product_ids = [item["product_id"] for item in items]
        placeholders = ", ".join("?" for _ in product_ids)
        rows = conn.execute(
            f"SELECT id FROM products WHERE id IN ({placeholders})",
            product_ids,
        ).fetchall()
        existing = {row["id"] for row in rows}
        return [product_id for product_id in product_ids if product_id not in existing]

    def _restore_inventory(
        self,
        conn: sqlite3.Connection,
        items: List[Dict[str, int]],
    ) -> None:
        for item in items:
            conn.execute(
                """
                UPDATE products
                SET stock = stock + ?
                WHERE id = ?
                """,
                (item["quantity"], item["product_id"]),
            )

    def _update_order_state(
        self,
        conn: sqlite3.Connection,
        order_id: str,
        state: str,
        failure_reason: Optional[str] = None,
    ) -> None:
        conn.execute(
            """
            UPDATE orders
            SET state = ?, failure_reason = ?, updated_at = ?
            WHERE id = ?
            """,
            (state, failure_reason, time.time(), order_id),
        )

    def _finalize(
        self,
        conn: sqlite3.Connection,
        order_id: str,
        idempotency_key: str,
        state: str,
        failure_reason: Optional[str],
    ) -> Dict[str, object]:
        self._update_order_state(conn, order_id, state, failure_reason)
        response = self.get_order(order_id)
        assert response is not None
        conn.execute(
            """
            UPDATE idempotency_keys
            SET status = 'COMPLETED', response_json = ?, updated_at = ?
            WHERE key = ?
            """,
            (json.dumps(response, sort_keys=True), time.time(), idempotency_key),
        )
        return response


def build_demo_engine(db_path: str = "order_engine.db") -> OrderEngine:
    engine = OrderEngine(db_path=db_path)
    engine.seed_products(
        [
            {"id": "SKU-CHAIR", "name": "Chair", "stock": 5},
            {"id": "SKU-DESK", "name": "Desk", "stock": 2},
            {"id": "SKU-LAMP", "name": "Lamp", "stock": 10},
        ]
    )
    return engine
