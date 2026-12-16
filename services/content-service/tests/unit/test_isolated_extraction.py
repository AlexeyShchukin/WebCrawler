"""HTML extraction must not prevent process shutdown."""

import asyncio
import sys

import pytest

from crawler_content.domain.extraction import UnsupportedContentTypeError, extract_html
from crawler_content.domain.types import ExtractionLimits


@pytest.mark.asyncio
async def test_isolated_extraction_preserves_results_and_errors():
    from crawler_content.domain.isolated_extraction import extract_isolated

    limits = ExtractionLimits()
    body = b'<title>Title</title><p>Hello <a href="/test">world</a></p>'
    url = "https://example.test/"
    assert await extract_isolated(body, url, "text/html", limits) == extract_html(body, url, "text/html", limits)
    with pytest.raises(UnsupportedContentTypeError):
        await extract_isolated(body, url, "application/json", limits)


@pytest.mark.asyncio
@pytest.mark.parametrize("body,content_type", [
    (b'<meta charset="idna"><p>Hello</p>', "text/html"),
    (b'<p>Hello</p>', "text/html; charset=idna"),
])
async def test_unsupported_charset_error_handler_falls_back_in_subprocess(body, content_type):
    from crawler_content.domain.isolated_extraction import extract_isolated

    page = await extract_isolated(body, "https://example.test/", content_type, ExtractionLimits())
    assert page.text == "Hello"


@pytest.mark.asyncio
async def test_invalid_unicode_document_is_reported_as_parsing_failure():
    from crawler_content.domain.isolated_extraction import extract_isolated
    from crawler_content.failures import ContentParsingError

    with pytest.raises(ContentParsingError):
        await extract_isolated(b'<p>+2AA-</p>', "https://example.test/",
                               "text/html; charset=utf-7", ExtractionLimits())


@pytest.mark.asyncio
async def test_unexpected_worker_exit_is_not_a_document_failure(monkeypatch):
    from crawler_content.domain.isolated_extraction import extract_isolated
    from crawler_content.failures import ContentParsingError

    real_spawn = asyncio.create_subprocess_exec

    async def crash(*args, **kwargs):
        return await real_spawn(sys.executable, "-c", "import sys; sys.exit(1)", **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", crash)
    with pytest.raises(RuntimeError) as error:
        await extract_isolated(b"data", "https://example.test/", "text/html", ExtractionLimits())
    assert not isinstance(error.value, ContentParsingError)


@pytest.mark.asyncio
async def test_process_exits_after_cancelling_stuck_extraction():
    program = r'''
import asyncio
import sys
from crawler_content.domain.isolated_extraction import extract_isolated
from crawler_content.domain.types import ExtractionLimits

async def main():
    real = asyncio.create_subprocess_exec
    started = asyncio.Event()
    processes = []
    async def stalled(*args, **kwargs):
        child = await real(sys.executable, "-c", "import time; time.sleep(15)", **kwargs)
        processes.append(child)
        started.set()
        return child
    asyncio.create_subprocess_exec = stalled
    task = asyncio.create_task(extract_isolated(b"x", "https://example.test/", "text/html", ExtractionLimits()))
    await asyncio.wait_for(started.wait(), 5)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    assert processes[0].returncode is not None
asyncio.run(main())
'''
    process = await asyncio.create_subprocess_exec(sys.executable, "-c", program,
                                                    stdout=asyncio.subprocess.PIPE,
                                                    stderr=asyncio.subprocess.PIPE)
    try:
        _, stderr = await asyncio.wait_for(process.communicate(), 10)
        assert process.returncode == 0, stderr.decode(errors="replace")
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


@pytest.mark.asyncio
async def test_cancellation_during_spawn_terminates_parser(monkeypatch):
    from crawler_content.domain.isolated_extraction import extract_isolated

    real_spawn = asyncio.create_subprocess_exec
    created = asyncio.Event()
    release = asyncio.Event()
    children = []

    async def delayed_spawn(*args, **kwargs):
        child = await real_spawn(sys.executable, "-c", "import time; time.sleep(15)", **kwargs)
        children.append(child)
        created.set()
        await release.wait()
        return child

    monkeypatch.setattr(asyncio, "create_subprocess_exec", delayed_spawn)
    task = asyncio.create_task(extract_isolated(b"x", "https://example.test/", "text/html", ExtractionLimits()))
    try:
        await asyncio.wait_for(created.wait(), 5)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        assert children[0].returncode is not None
    finally:
        if children and children[0].returncode is None:
            children[0].kill()
            await children[0].wait()
