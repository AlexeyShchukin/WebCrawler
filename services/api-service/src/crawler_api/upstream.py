"""Bounded JSON decoding for internal HTTP responses."""

import json
import zlib

import aiohttp

_CHUNK_SIZE = 64 * 1024


def _reject_constant(value: str) -> None:
    raise ValueError("Invalid JSON constant")


async def read_json(response: aiohttp.ClientResponse, *, max_bytes: int) -> object:
    """Read and decompress a JSON response without buffering beyond its limit."""
    if response.content_type != "application/json":
        raise ValueError("Unexpected upstream content type")
    encoding = response.headers.get("Content-Encoding", "identity").strip().lower()
    if encoding not in {"identity", "gzip", "deflate"}:
        raise ValueError("Unsupported upstream content encoding")
    decoder = None
    if encoding != "identity":
        decoder = zlib.decompressobj(31 if encoding == "gzip" else zlib.MAX_WBITS)
    started = False
    output = bytearray()

    def append(chunk: bytes) -> None:
        if len(output) + len(chunk) > max_bytes:
            response.close()
            raise ValueError("Upstream response exceeds limit")
        output.extend(chunk)

    try:
        async for chunk in response.content.iter_chunked(_CHUNK_SIZE):
            if decoder is None:
                append(chunk)
                continue
            if not started and chunk:
                if encoding == "deflate" and chunk[0] & 15 != 8:
                    decoder = zlib.decompressobj(-zlib.MAX_WBITS)
                started = True
            while chunk:
                if decoder.eof:
                    if encoding != "gzip":
                        raise ValueError("Unexpected data after compressed response")
                    decoder = zlib.decompressobj(31)
                decoded = decoder.decompress(chunk, min(_CHUNK_SIZE, max_bytes - len(output) + 1))
                append(decoded)
                chunk = decoder.unused_data if decoder.eof else decoder.unconsumed_tail
        if decoder is not None and not decoder.eof:
            raise ValueError("Incomplete compressed response")
    except zlib.error as error:
        raise ValueError("Invalid compressed response") from error
    return json.loads(output.decode("utf-8-sig"), parse_constant=_reject_constant)
