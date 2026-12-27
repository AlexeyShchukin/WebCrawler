"""Contract tests for Frontier crawl status responses."""

import pytest
from pydantic import ValidationError

from crawler_frontier.schemas import CrawlStatusResponse

ID = "27f7b568-a357-44d2-a7fc-b4144bdf379e"
COUNTS = {"queued": 2, "fetching": 0, "downloaded": 0, "fetched": 0, "failed": 0, "skipped": 0}


@pytest.mark.parametrize("field", list(COUNTS))
@pytest.mark.parametrize("invalid", ["missing", -1, "1", True, 1.0, None])
def test_invalid_counter_rejected(field, invalid):
    counts = COUNTS.copy()
    if invalid == "missing":
        del counts[field]
    else:
        counts[field] = invalid
    with pytest.raises(ValidationError):
        CrawlStatusResponse.model_validate({"crawl_id": ID, "state": "running", "url_counts": counts})


@pytest.mark.parametrize("mutation", ["state", "extra_top", "extra_counts", "running_empty", "completed_active"])
def test_invalid_status_contract_rejected(mutation):
    body = {"crawl_id": ID, "state": "running", "url_counts": COUNTS.copy()}
    if mutation == "state":
        body["state"] = "unknown"
    elif mutation == "extra_top":
        body["unexpected"] = 1
    elif mutation == "extra_counts":
        body["url_counts"]["unexpected"] = 0
    elif mutation == "running_empty":
        body["url_counts"]["queued"] = 0
    else:
        body["state"] = "completed"
    with pytest.raises(ValidationError):
        CrawlStatusResponse.model_validate(body)


@pytest.mark.parametrize("state,counts", [
    ("running", COUNTS),
    ("completed", dict(COUNTS, queued=0, failed=2)),
])
def test_valid_status_round_trip(state, counts):
    model = CrawlStatusResponse.model_validate({"crawl_id": ID, "state": state, "url_counts": counts})
    assert model.model_dump(mode="json") == {"crawl_id": ID, "state": state, "url_counts": counts}
