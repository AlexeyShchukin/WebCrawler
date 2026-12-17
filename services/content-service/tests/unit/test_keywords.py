"""Deterministic, Unicode-aware keyword scoring."""

import math
from dataclasses import FrozenInstanceError

import pytest

from crawler_content.domain.keywords import score_keywords


def test_title_weight_and_normalization_denominator():
    scores = score_keywords("Alpha", "beta beta alpha", 50)
    assert [item.term for item in scores] == ["alpha", "beta"]
    assert scores[0].score == pytest.approx(4 / 6)
    assert scores[1].score == pytest.approx(2 / 6)


def test_unicode_normalization_casefold_and_multilingual_tokens():
    scores = score_keywords("ＣＡＦÉ Straße", "cafe\u0301 STRASSE Привет привет 世界", 50)
    assert [item.term for item in scores] == ["café", "strasse", "привет", "世界"]
    assert [item.score for item in scores] == pytest.approx([4 / 11, 4 / 11, 2 / 11, 1 / 11])
    assert all(math.isfinite(item.score) for item in scores)


def test_ties_top_k_and_scores_use_all_terms():
    scores = score_keywords("", "beta alpha gamma", 2)
    assert [item.term for item in scores] == ["alpha", "beta"]
    assert [item.score for item in scores] == pytest.approx([1 / 3, 1 / 3])


def test_token_lengths_are_applied_after_normalization():
    scores = score_keywords("", "x " + "a" * 64 + " " + "b" * 65 + " ß ＡＢ 123 test42again", 50)
    assert {item.term for item in scores} == {"a" * 64, "ss", "ab", "test", "again"}


def test_empty_input_and_invalid_limit():
    assert score_keywords("", "123 x !", 50) == ()
    with pytest.raises(ValueError):
        score_keywords("", "abc", 0)


def test_keyword_score_is_immutable():
    score = score_keywords("abc", "", 1)[0]
    with pytest.raises(FrozenInstanceError):
        score.term = "changed"
