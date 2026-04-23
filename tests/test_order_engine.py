import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from order_engine import (
    ORDER_FAILED,
    ORDER_ROLLED_BACK,
    ORDER_SUCCESS,
    IdempotencyConflict,
    OrderError,
    OrderEngine,
)


class OrderEngineTestCase(unittest.TestCase):
    def setUp(self) -> None:
        fd, self.db_path = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        self.engine = OrderEngine(self.db_path)
        self.engine.seed_products(
            [
                {"id": "SKU-1", "name": "Widget", "stock": 5},
                {"id": "SKU-2", "name": "Gadget", "stock": 1},
                {"id": "SKU-3", "name": "Cable", "stock": 10},
            ]
        )

    def tearDown(self) -> None:
        if os.path.exists(self.db_path):
            os.remove(self.db_path)

    def test_successful_order_updates_inventory_once(self) -> None:
        response = self.engine.place_order(
            user_id="user-1",
            items=[
                {"product_id": "SKU-1", "quantity": 2},
                {"product_id": "SKU-3", "quantity": 1},
            ],
            idempotency_key="idem-success",
            payment_outcome="SUCCESS",
        )

        self.assertEqual(response["state"], ORDER_SUCCESS)
        inventory = {row["id"]: row["stock"] for row in self.engine.get_inventory()}
        self.assertEqual(inventory["SKU-1"], 3)
        self.assertEqual(inventory["SKU-3"], 9)

    def test_payment_failure_rolls_back_inventory(self) -> None:
        response = self.engine.place_order(
            user_id="user-2",
            items=[{"product_id": "SKU-1", "quantity": 3}],
            idempotency_key="idem-failure",
            payment_outcome="FAILURE",
        )

        self.assertEqual(response["state"], ORDER_ROLLED_BACK)
        inventory = {row["id"]: row["stock"] for row in self.engine.get_inventory()}
        self.assertEqual(inventory["SKU-1"], 5)

    def test_partial_failure_keeps_inventory_consistent(self) -> None:
        response = self.engine.place_order(
            user_id="user-3",
            items=[
                {"product_id": "SKU-1", "quantity": 1},
                {"product_id": "SKU-2", "quantity": 2},
            ],
            idempotency_key="idem-partial-failure",
            payment_outcome="SUCCESS",
        )

        self.assertEqual(response["state"], ORDER_FAILED)
        inventory = {row["id"]: row["stock"] for row in self.engine.get_inventory()}
        self.assertEqual(inventory["SKU-1"], 5)
        self.assertEqual(inventory["SKU-2"], 1)

    def test_idempotency_returns_same_order_without_double_deduction(self) -> None:
        first = self.engine.place_order(
            user_id="user-4",
            items=[{"product_id": "SKU-1", "quantity": 2}],
            idempotency_key="idem-retry",
            payment_outcome="SUCCESS",
        )
        second = self.engine.place_order(
            user_id="user-4",
            items=[{"product_id": "SKU-1", "quantity": 2}],
            idempotency_key="idem-retry",
            payment_outcome="SUCCESS",
        )

        self.assertEqual(first["id"], second["id"])
        inventory = {row["id"]: row["stock"] for row in self.engine.get_inventory()}
        self.assertEqual(inventory["SKU-1"], 3)

    def test_idempotency_rejects_payload_mismatch(self) -> None:
        self.engine.place_order(
            user_id="user-5",
            items=[{"product_id": "SKU-1", "quantity": 1}],
            idempotency_key="idem-conflict",
            payment_outcome="SUCCESS",
        )

        with self.assertRaises(IdempotencyConflict):
            self.engine.place_order(
                user_id="user-5",
                items=[{"product_id": "SKU-1", "quantity": 2}],
                idempotency_key="idem-conflict",
                payment_outcome="SUCCESS",
            )

    def test_concurrent_orders_only_allow_one_last_item_winner(self) -> None:
        barrier = Barrier(2)

        def submit(user_id: str, key: str):
            barrier.wait()
            local_engine = OrderEngine(self.db_path)
            return local_engine.place_order(
                user_id=user_id,
                items=[{"product_id": "SKU-2", "quantity": 1}],
                idempotency_key=key,
                payment_outcome="SUCCESS",
                payment_delay_seconds=0.1,
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(
                pool.map(
                    lambda args: submit(*args),
                    [("user-a", "idem-a"), ("user-b", "idem-b")],
                )
            )

        states = sorted(result["state"] for result in results)
        self.assertEqual(states, [ORDER_FAILED, ORDER_SUCCESS])
        inventory = {row["id"]: row["stock"] for row in self.engine.get_inventory()}
        self.assertEqual(inventory["SKU-2"], 0)

    def test_empty_order_is_rejected(self) -> None:
        with self.assertRaises(OrderError):
            self.engine.place_order(
                user_id="user-6",
                items=[],
                idempotency_key="idem-empty",
            )

    def test_zero_or_negative_quantity_is_rejected(self) -> None:
        with self.assertRaises(OrderError):
            self.engine.place_order(
                user_id="user-7",
                items=[{"product_id": "SKU-1", "quantity": 0}],
                idempotency_key="idem-zero",
            )

        with self.assertRaises(OrderError):
            self.engine.place_order(
                user_id="user-7",
                items=[{"product_id": "SKU-1", "quantity": -1}],
                idempotency_key="idem-negative",
            )

    def test_duplicate_product_lines_are_merged_before_reservation(self) -> None:
        response = self.engine.place_order(
            user_id="user-8",
            items=[
                {"product_id": "SKU-1", "quantity": 1},
                {"product_id": "SKU-1", "quantity": 2},
            ],
            idempotency_key="idem-merged",
        )

        self.assertEqual(response["state"], ORDER_SUCCESS)
        self.assertEqual(response["items"], [{"product_id": "SKU-1", "quantity": 3}])
        inventory = {row["id"]: row["stock"] for row in self.engine.get_inventory()}
        self.assertEqual(inventory["SKU-1"], 2)

    def test_unknown_product_fails_without_mutating_inventory(self) -> None:
        response = self.engine.place_order(
            user_id="user-9",
            items=[{"product_id": "SKU-404", "quantity": 1}],
            idempotency_key="idem-unknown-product",
        )

        self.assertEqual(response["state"], ORDER_FAILED)
        self.assertIn("unknown product", response["failure_reason"])
        inventory = {row["id"]: row["stock"] for row in self.engine.get_inventory()}
        self.assertEqual(inventory["SKU-1"], 5)
        self.assertEqual(inventory["SKU-2"], 1)
        self.assertEqual(inventory["SKU-3"], 10)

    def test_blank_user_or_idempotency_key_is_rejected(self) -> None:
        with self.assertRaises(OrderError):
            self.engine.place_order(
                user_id="",
                items=[{"product_id": "SKU-1", "quantity": 1}],
                idempotency_key="idem-user-blank",
            )

        with self.assertRaises(OrderError):
            self.engine.place_order(
                user_id="user-10",
                items=[{"product_id": "SKU-1", "quantity": 1}],
                idempotency_key="   ",
            )

    def test_unsupported_payment_outcome_rolls_back_inventory(self) -> None:
        response = self.engine.place_order(
            user_id="user-11",
            items=[{"product_id": "SKU-1", "quantity": 2}],
            idempotency_key="idem-payment-unsupported",
            payment_outcome="TIMEOUT",
        )

        self.assertEqual(response["state"], ORDER_ROLLED_BACK)
        self.assertIn("unsupported payment outcome", response["failure_reason"])
        inventory = {row["id"]: row["stock"] for row in self.engine.get_inventory()}
        self.assertEqual(inventory["SKU-1"], 5)

    def test_same_idempotency_key_concurrently_returns_same_order_once(self) -> None:
        barrier = Barrier(2)
        results = []

        def submit(payment_delay_seconds: float) -> None:
            local_engine = OrderEngine(self.db_path)
            barrier.wait()
            result = local_engine.place_order(
                user_id="user-12",
                items=[{"product_id": "SKU-1", "quantity": 1}],
                idempotency_key="idem-in-progress",
                payment_outcome="SUCCESS",
                payment_delay_seconds=payment_delay_seconds,
            )
            results.append(result)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(submit, 0.2)
            second = pool.submit(submit, 0.0)
            first.result()
            second.result()

        self.assertEqual(len(results), 2)
        self.assertEqual(results[0]["state"], ORDER_SUCCESS)
        self.assertEqual(results[1]["state"], ORDER_SUCCESS)
        self.assertEqual(results[0]["id"], results[1]["id"])
        inventory = {row["id"]: row["stock"] for row in self.engine.get_inventory()}
        self.assertEqual(inventory["SKU-1"], 4)


if __name__ == "__main__":
    unittest.main()
