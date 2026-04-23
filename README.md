# Transaction-Safe Order Engine

This project implements a small order-processing engine focused on:

- atomic inventory updates
- idempotent retries
- rollback on payment failure
- concurrency safety when multiple buyers race for the same stock
- defensive handling of invalid or duplicate requests

## Run

```bash
python3 -m unittest discover -s tests -v
```

## Design

### Transaction handling

The engine uses SQLite transactions with `BEGIN IMMEDIATE`.

- `BEGIN IMMEDIATE` acquires the write lock before inventory mutation starts, which prevents competing writers from interleaving stock deductions.
- Every order attempt runs inside one database transaction.
- Inventory reservation, payment decision, rollback, order-state transition, and idempotency response persistence all complete in the same transaction.
- If one item fails stock validation, all earlier deductions inside the same transaction are compensated before the order is committed as `FAILED`.

State flow:

`INIT -> PROCESSING -> SUCCESS`

`INIT -> PROCESSING -> FAILED`

`INIT -> PROCESSING -> ROLLED_BACK`

### Inventory locking strategy

This implementation uses a pessimistic write-lock approach that fits SQLite well.

- Stock is deducted with a conditional update:

```sql
UPDATE products
SET stock = stock - ?
WHERE id = ? AND stock >= ?
```

- The statement succeeds only when enough stock exists.
- Because the transaction already holds the write lock, two concurrent orders cannot both decrement the last available unit.
- This avoids read-then-write race conditions and skips a separate "check stock first" query on the hot path.

### Failure and rollback

Two failure paths are handled:

1. Stock failure
   The engine marks the order as `FAILED` and restores any earlier item deductions from the same request.
2. Payment failure
   The engine restores reserved inventory and commits the order as `ROLLED_BACK`.

That gives a durable audit trail without leaking stock.

### Idempotency

Idempotency is stored in the `idempotency_keys` table.

- Each key is unique.
- A SHA-256 hash of the normalized request payload is stored alongside the key.
- Retrying the same key with the same payload returns the original stored response.
- Retrying the same key with a different payload raises `IdempotencyConflict`.
- Even if two identical requests arrive concurrently with the same key, only one order is created and both callers receive the same final response.
- Because the final response is persisted, retries are safe and do not double-deduct inventory or create duplicate orders.

### Edge cases handled

- empty item list is rejected
- blank `user_id` or blank idempotency key is rejected
- zero or negative quantities are rejected
- duplicate product rows in one order are merged before stock reservation
- unknown product IDs fail cleanly without mutating inventory
- unsupported payment outcomes are treated as rollback-safe failures

## Files

- `order_engine.py`: core transactional engine
- `tests/test_order_engine.py`: unit and concurrency tests
