import pytest
from test_full_crawl import assert_completed_crawl


def test_completed_crawl_rejects_failed_urls():
    state = {"state": "completed", "url_counts": {"queued": 0, "fetching": 0, "downloaded": 0,
                                                    "fetched": 2, "failed": 1, "skipped": 0}}
    with pytest.raises(AssertionError):
        assert_completed_crawl(state, 2)


def test_completed_crawl_accepts_exact_counts():
    state = {"state": "completed", "url_counts": {"queued": 0, "fetching": 0, "downloaded": 0,
                                                    "fetched": 2, "failed": 0, "skipped": 0}}
    assert_completed_crawl(state, 2)
