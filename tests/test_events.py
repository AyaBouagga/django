from datetime import UTC, datetime

from generator.events import CATALOG, EVENT_TYPES, generate

START = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
FIELDS = {
    "event_id",
    "event_type",
    "event_ts",
    "session_id",
    "customer_name",
    "customer_email",
    "book_id",
    "title",
    "category",
    "price",
    "quantity",
}


def test_same_seed_gives_same_events():
    assert generate(20, seed=42, start=START) == generate(20, seed=42, start=START)


def test_every_event_has_the_full_schema_and_a_known_type():
    for event in generate(50, seed=1, start=START):
        assert set(event) == FIELDS
        assert event["event_type"] in EVENT_TYPES
        assert event["quantity"] >= 1


def test_books_come_from_the_catalog():
    ids = {b["book_id"] for b in CATALOG}
    assert {e["book_id"] for e in generate(50, seed=2, start=START)} <= ids


def test_purchases_follow_an_add_to_cart_in_the_same_session():
    events = generate(200, seed=3, start=START, duplicate_rate=0)
    carted = {(e["session_id"], e["book_id"]) for e in events if e["event_type"] == "add_to_cart"}
    for e in events:
        if e["event_type"] == "purchase":
            assert (e["session_id"], e["book_id"]) in carted


def test_duplicates_are_injected_on_purpose():
    events = generate(300, seed=4, start=START, duplicate_rate=0.05)
    ids = [e["event_id"] for e in events]
    assert len(ids) > len(set(ids))


def test_no_duplicates_when_rate_is_zero():
    events = generate(100, seed=5, start=START, duplicate_rate=0)
    ids = [e["event_id"] for e in events]
    assert len(ids) == len(set(ids))
