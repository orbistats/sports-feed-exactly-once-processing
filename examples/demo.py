"""Synthetic demo: repeated delivery results in one local effect."""
from exactly_once import ExactlyOnceProcessor, FeedEvent

event = FeedEvent(
    event_id="synthetic-match-42-score-17",
    stream_id="synthetic-match-42",
    event_type="score_update",
    payload={"home": 2, "away": 1},
)
with ExactlyOnceProcessor(":memory:") as processor:
    for delivery in range(1, 4):
        result = processor.process(event)
        print(f"delivery={delivery} status={result.status} applied={result.applied}")
    print("synthetic projection:", processor.get_projection("synthetic-match-42"))
