"""Private subprocess entry point for bounded synchronous HTML parsing."""

import json
import sys
from dataclasses import asdict

from crawler_content.domain.extraction import (
    ContentParsingError,
    UnsupportedContentTypeError,
    extract_html,
)
from crawler_content.domain.types import ExtractionLimits


def main() -> int:
    metadata = json.loads(sys.stdin.buffer.readline())
    body = sys.stdin.buffer.read()
    try:
        page = extract_html(
            body,
            metadata["url"],
            metadata["content_type"],
            ExtractionLimits(**metadata["limits"])
        )
    except UnsupportedContentTypeError:
        return 2
    except ContentParsingError:
        return 3
    sys.stdout.buffer.write(json.dumps(asdict(page), ensure_ascii=True).encode())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
