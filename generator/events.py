"""Generate realistic bookstore sessions as a stream of events.

A session follows a simple funnel: the customer views a few books, adds some of them to the
cart, and sometimes buys. A small share of events is duplicated on purpose, as happens with
at-least-once delivery, so the pipeline has to deduplicate them.
"""

from __future__ import annotations

import random
import uuid
from datetime import UTC, datetime, timedelta

EVENT_TYPES = ("view", "add_to_cart", "purchase")

# Public-domain classics, so the catalogue is realistic without inventing brands.
CATALOG: tuple[dict, ...] = (
    {"book_id": "B001", "title": "Pride and Prejudice", "category": "Romance", "price": 9.99},
    {"book_id": "B002", "title": "Moby-Dick", "category": "Adventure", "price": 12.50},
    {"book_id": "B003", "title": "Frankenstein", "category": "Science Fiction", "price": 8.75},
    {"book_id": "B004", "title": "The Time Machine", "category": "Science Fiction", "price": 7.90},
    {"book_id": "B005", "title": "Treasure Island", "category": "Adventure", "price": 10.20},
    {"book_id": "B006", "title": "Jane Eyre", "category": "Romance", "price": 11.00},
    {
        "book_id": "B007",
        "title": "The Hound of the Baskervilles",
        "category": "Mystery",
        "price": 9.40,
    },
    {"book_id": "B008", "title": "Dracula", "category": "Horror", "price": 10.80},
    {
        "book_id": "B009",
        "title": "The Count of Monte Cristo",
        "category": "Adventure",
        "price": 14.90,
    },
    {
        "book_id": "B010",
        "title": "The Murders in the Rue Morgue",
        "category": "Mystery",
        "price": 6.50,
    },
)


def _customer(rng: random.Random) -> tuple[str, str]:
    """A synthetic customer: name and email (personal data the silver layer must protect)."""
    n = rng.randint(1, 500)
    return f"Customer {n:03d}", f"customer{n:03d}@example.com"


def make_session(
    rng: random.Random,
    start: datetime,
    add_to_cart_rate: float = 0.35,
    purchase_rate: float = 0.5,
) -> list[dict]:
    """Return the events of one browsing session, in time order."""
    name, email = _customer(rng)
    session_id = str(uuid.UUID(int=rng.getrandbits(128)))
    ts = start
    events: list[dict] = []

    def emit(event_type: str, book: dict, quantity: int = 1) -> None:
        nonlocal ts
        ts += timedelta(seconds=rng.randint(5, 120))
        events.append(
            {
                "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
                "event_type": event_type,
                "event_ts": ts.isoformat(),
                "session_id": session_id,
                "customer_name": name,
                "customer_email": email,
                "book_id": book["book_id"],
                "title": book["title"],
                "category": book["category"],
                "price": book["price"],
                "quantity": quantity,
            }
        )

    viewed = rng.sample(CATALOG, k=rng.randint(1, 4))
    for book in viewed:
        emit("view", book)
    carted = [b for b in viewed if rng.random() < add_to_cart_rate]
    for book in carted:
        emit("add_to_cart", book)
    if carted and rng.random() < purchase_rate:
        for book in carted:
            emit("purchase", book, quantity=rng.randint(1, 3))
    return events


def generate(
    sessions: int,
    seed: int | None = None,
    duplicate_rate: float = 0.02,
    start: datetime | None = None,
) -> list[dict]:
    """Generate `sessions` sessions, plus a few duplicated events (at-least-once delivery)."""
    rng = random.Random(seed)
    start = start or datetime.now(UTC)
    events: list[dict] = []
    for i in range(sessions):
        session_start = start + timedelta(seconds=i * rng.randint(1, 30))
        events.extend(make_session(rng, session_start))
    duplicates = [dict(e) for e in events if rng.random() < duplicate_rate]
    return events + duplicates
