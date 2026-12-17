"""Deterministic weighted keyword extraction from page text."""

import unicodedata
from collections import Counter
from collections.abc import Iterator

from crawler_content.domain.types import KeywordScore


def _tokens(text: str) -> Iterator[str]:
    """Yield contiguous Unicode alphabetic tokens of normalized length 2..64."""
    normalized = unicodedata.normalize("NFKC", text).casefold()
    token: list[str] = []
    too_long = False
    for character in normalized:
        if character.isalpha():
            if len(token) < 64:
                token.append(character)
            else:
                too_long = True
        else:
            if not too_long and len(token) >= 2:
                yield "".join(token)
            token.clear()
            too_long = False
    if not too_long and len(token) >= 2:
        yield "".join(token)


def score_keywords(title: str, text: str, limit: int) -> tuple[KeywordScore, ...]:
    """Weight title occurrences three times and normalize across all terms."""
    if limit <= 0:
        raise ValueError("Keyword limit must be positive")
    counts = Counter(_tokens(text))
    for term in _tokens(title):
        counts[term] += 3
    total = sum(counts.values())
    if not total:
        return ()
    ordered = sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    return tuple(KeywordScore(term=term, score=count / total) for term, count in ordered[:limit])
