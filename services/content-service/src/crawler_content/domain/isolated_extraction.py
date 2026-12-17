"""Run synchronous HTML parsing in a cancellable child process."""

import asyncio
import json
import sys
from dataclasses import asdict

from crawler_content.domain.extraction import (
    ContentParsingError,
    UnsupportedContentTypeError,
)
from crawler_content.domain.types import ExtractedPage, ExtractionLimits


async def extract_isolated(
        body: bytes,
        url: str,
        content_type: str,
        limits: ExtractionLimits
) -> ExtractedPage:
    """Terminate a running parser when its delivery is cancelled."""
    spawn = asyncio.create_task(asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "crawler_content.domain.extraction_worker",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    ))
    try:
        process = await asyncio.shield(spawn)
    except asyncio.CancelledError:
        try:
            process = await spawn
        except OSError as error:
            raise asyncio.CancelledError from error
        else:
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
                await process.wait()
        raise
    try:
        header = json.dumps({
            "url": url,
            "content_type": content_type,
            "limits": asdict(limits)
        }).encode() + b"\n"
        output, _ = await process.communicate(header + body)
        if process.returncode == 2:
            raise UnsupportedContentTypeError("Unsupported content type")
        if process.returncode == 3:
            raise ContentParsingError("Content could not be parsed")
        if process.returncode != 0:
            raise RuntimeError("HTML extraction worker failed")
        values = json.loads(output)
        values["links"] = tuple(values["links"])
        return ExtractedPage(**values)
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()
