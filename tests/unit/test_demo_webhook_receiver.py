from __future__ import annotations

import pytest
from scripts.demo_webhook_receiver import next_delivery_status, response_statuses


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/webhooks/payments", (204,)),
        ("/webhooks/payments?statuses=500,500,204", (500, 500, 204)),
        ("/webhooks/payments?statuses=429", (429,)),
        ("/webhooks/payments?statuses=", (204,)),
        ("/webhooks/payments?statuses=204&statuses=500", (500,)),
        ("/webhooks/payments?statuses=invalid", (400,)),
        ("/webhooks/payments?statuses=199,204", (400,)),
        ("/webhooks/payments?statuses=204,600", (400,)),
    ],
)
def test_demo_response_status_sequence(path: str, expected: tuple[int, ...]) -> None:
    assert response_statuses(path) == expected


def test_demo_response_sequence_repeats_its_last_status() -> None:
    event_id = "response-sequence-unit-test"
    statuses = (500, 500, 204)

    assert next_delivery_status(event_id, statuses) == (1, 500)
    assert next_delivery_status(event_id, statuses) == (2, 500)
    assert next_delivery_status(event_id, statuses) == (3, 204)
    assert next_delivery_status(event_id, statuses) == (4, 204)
