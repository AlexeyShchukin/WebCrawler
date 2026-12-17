"""Rebuild a dedicated search projection from authoritative Content pages."""

import argparse
import asyncio
import os
import re
import sys
import traceback
from collections.abc import Mapping, Sequence
from types import TracebackType
from typing import Any, NamedTuple, TypedDict
from uuid import UUID

from elastic_transport import ConnectionError as TransportConnectionError
from elastic_transport import ConnectionTimeout, TransportError
from elasticsearch import ApiError, AsyncElasticsearch
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from crawler_content.migration_settings import database_url_from_environment
from crawler_content.models import Keyword, Page, PageKeyword
from crawler_content.search.client import (
    IncompatibleMappingError,
    InvalidIndexResponseError,
    SearchClient,
    validate_index_receipt,
)
from crawler_content.search.document import SearchDocument, build_search_document
from crawler_content.search.mapping import search_index_mapping


class BulkAction(TypedDict):
    id: str
    projection_version: int
    document: SearchDocument


SessionFactory = async_sessionmaker[AsyncSession]


class RebuildError(RuntimeError):
    """The projection could not be rebuilt safely."""


class RebuildResult(NamedTuple):
    count: int
    index_name: str
    index_uuid: str


async def read_index_identity(client: AsyncElasticsearch, target: str) -> tuple[str, str]:
    """Read an unambiguous concrete index identity without exposing backend data."""
    response = await client.indices.get_settings(index=target, flat_settings=True)
    response = getattr(response, "body", response)
    if not isinstance(response, Mapping) or len(response) != 1 or target not in response:
        raise RebuildError("Unable to verify concrete index identity")
    info = response[target]
    settings = info.get("settings") if isinstance(info, Mapping) else None
    index_uuid = settings.get("index.uuid") if isinstance(settings, Mapping) else None
    if not isinstance(index_uuid, str) or re.fullmatch(r"[A-Za-z0-9_-]{1,128}", index_uuid) is None:
        raise RebuildError("Unable to verify concrete index identity")
    return target, index_uuid


def validate_target(target: str, active: str) -> None:
    if (target == active or not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,254}", target)
            or target in {".", ".."}):
        raise ValueError("Invalid or active rebuild target")


async def publish_batch(client: AsyncElasticsearch, target: str, actions: Sequence[BulkAction]) -> int:
    """Publish a batch, retrying only transient failures, without exposing documents."""
    remaining = list(actions)
    retryable = {408, 429, 500, 502, 503, 504}
    for attempt in range(3):
        operations: list[dict[str, Any]] = []
        for action in remaining:
            operations.extend(({"index": {"_id": action["id"], "version": action["projection_version"],
                                           "version_type": "external"}}, action["document"]))
        try:
            response = await client.bulk(index=target, operations=operations)
        except (TransportConnectionError, ConnectionTimeout, TimeoutError, ApiError) as error:
            if isinstance(error, ApiError) and error.status_code not in retryable:
                raise RebuildError("Bulk request failed") from error
        else:
            items = response.get("items")
            if not isinstance(items, list) or len(items) != len(remaining):
                raise RebuildError("Invalid bulk response")
            retry: list[BulkAction] = []
            conflicts: list[BulkAction] = []
            for action, item in zip(remaining, items, strict=True):
                result = item.get("index") if isinstance(item, Mapping) else None
                if (not isinstance(result, Mapping) or result.get("_id") != action["id"]
                        or not isinstance(result.get("status"), int)):
                    raise RebuildError("Invalid bulk item response")
                status = result["status"]
                if 200 <= status < 300 and not result.get("error"):
                    try:
                        validate_index_receipt(result, target, action["id"], action["projection_version"])
                    except InvalidIndexResponseError as error:
                        raise RebuildError("Invalid bulk item response") from error
                    continue
                if status == 409:
                    info = result.get("error")
                    if not isinstance(info, Mapping) or info.get("type") != "version_conflict_engine_exception":
                        raise RebuildError("Bulk item failed")
                    conflicts.append(action)
                    continue
                if status not in retryable:
                    raise RebuildError("Bulk item failed")
                retry.append(action)
            if conflicts:
                existing = await client.mget(index=target, ids=[item["id"] for item in conflicts], realtime=True)
                documents = existing.get("docs")
                if not isinstance(documents, list) or len(documents) != len(conflicts):
                    raise RebuildError("Unable to verify version conflict")
                for action, document in zip(conflicts, documents, strict=True):
                    if (not isinstance(document, Mapping) or document.get("error")
                            or document.get("found") is not True or document.get("_index") != target
                            or document.get("_id") != action["id"]
                            or type(document.get("_version")) is not int
                            or document.get("_version") != action["projection_version"]
                            or document.get("_source") != action["document"]):
                        raise RebuildError("Version conflict with different document")
            remaining = retry
            if not remaining:
                return len(actions)
        if attempt < 2:
            await asyncio.sleep(0.1 * 2 ** attempt)
    raise RebuildError("Bulk retries exhausted")


async def prepare_target(client: AsyncElasticsearch, target: str, active: str, *, create_only: bool = False) -> None:
    """Create a fresh migration index or resume a dedicated ordinary target."""
    validate_target(target, active)
    for name in (active, target):
        resolved = await client.indices.resolve_index(name=name, allow_no_indices=True,
                                                      ignore_unavailable=True, expand_wildcards="none")
        if name == active and any(index.get("name") == target for index in resolved.get("indices", [])):
            raise RebuildError("Rebuild target is an active index")
        if name == active and any(target in alias.get("indices", []) for alias in resolved.get("aliases", [])):
            raise RebuildError("Rebuild target belongs to active alias")
        if name == target and (resolved.get("aliases") or resolved.get("data_streams")):
            raise RebuildError("Rebuild target must be an index")
    mapping = search_index_mapping()
    mapping["_meta"] = {"content_rebuild_target": target}
    try:
        response = await client.indices.create(index=target, mappings=mapping)
    except ApiError as error:
        info = error.body.get("error") if isinstance(error.body, Mapping) else None
        if create_only or not (error.status_code == 400 and isinstance(info, Mapping)
                and info.get("type") == "resource_already_exists_exception"):
            raise RebuildError("Unable to create rebuild index") from error
    else:
        if (response.get("acknowledged") is not True
                or (create_only and response.get("index") != target)):
            raise RebuildError("Rebuild index creation was not acknowledged")
    response = await client.indices.get_mapping(index=target)
    actual = response.get(target, {}).get("mappings", {})
    if actual.get("_meta") != mapping["_meta"]:
        raise RebuildError("Rebuild target has an incompatible mapping or ownership")


async def validate_target_compatibility(client: AsyncElasticsearch, target: str) -> None:
    search = SearchClient(client, target)
    try:
        await search.validate_mapping()
        await search.validate_pipelines()
    except IncompatibleMappingError as error:
        raise RebuildError("Rebuild target is incompatible with Content") from error


async def rebuild(sessions: SessionFactory, client: AsyncElasticsearch, target: str,
                  active: str, batch_size: int = 100, *, create_only: bool = False) -> int:
    if not 1 <= batch_size <= 100:
        raise ValueError("Batch size must be between 1 and 100")
    await prepare_target(client, target, active, create_only=create_only)
    await validate_target_compatibility(client, target)
    cursor = None
    count = 0
    while True:
        async with sessions() as session:
            query = (select(Page.id, Page.crawl_id, Page.url, Page.title, Page.text, Page.projection_version)
                     .where(Page.processing_state == "indexed").order_by(Page.id).limit(batch_size))
            if cursor is not None:
                query = query.where(Page.id > cursor)
            pages = (await session.execute(query)).all()
            if not pages:
                return count
            ids = [page.id for page in pages]
            keywords = (await session.execute(
                select(PageKeyword.page_id, Keyword.normalized_term)
                .join(Keyword, Keyword.id == PageKeyword.keyword_id)
                .where(PageKeyword.page_id.in_(ids))
                .order_by(PageKeyword.page_id, PageKeyword.score.desc(), Keyword.normalized_term)
            )).all()
        by_page: dict[UUID, list[str]] = {page_id: [] for page_id in ids}
        for page_id, term in keywords:
            by_page[page_id].append(term)
        actions: list[BulkAction] = [{"id": str(page.id), "projection_version": page.projection_version,
                    "document": build_search_document(page.id, page.crawl_id, page.url, page.title,
                                                      page.text, by_page[page.id])} for page in pages]
        count += await publish_batch(client, target, actions)
        cursor = pages[-1].id


def _require_successful_shards(response: Mapping[str, Any], *, refresh: bool = False) -> None:
    shards = response.get("_shards")
    if (not isinstance(shards, Mapping) or type(shards.get("total")) is not int
            or type(shards.get("successful")) is not int or shards.get("failed") != 0
            or shards["successful"] < 1 or shards["successful"] > shards["total"]
            or (not refresh and shards["successful"] != shards["total"])):
        raise RebuildError("Elasticsearch shard validation failed")


async def _validate_identities(sessions: SessionFactory, client: AsyncElasticsearch,
                               target: str, total: int) -> None:
    """Match every indexed PostgreSQL page against the target ID and version."""
    cursor = None
    checked = 0
    while True:
        async with sessions() as session:
            query = (select(Page.id, Page.projection_version).where(Page.processing_state == "indexed")
                     .order_by(Page.id).limit(100))
            if cursor is not None:
                query = query.where(Page.id > cursor)
            pages = (await session.execute(query)).all()
        if not pages:
            break
        response = await client.mget(index=target, ids=[str(page.id) for page in pages], source=False)
        documents = response.get("docs")
        if not isinstance(documents, list) or len(documents) != len(pages):
            raise RebuildError("Search document identity validation failed")
        for page, document in zip(pages, documents, strict=True):
            if (not isinstance(document, Mapping) or document.get("error")
                    or document.get("found") is not True or document.get("_index") != target
                    or document.get("_id") != str(page.id) or type(document.get("_version")) is not int
                    or document.get("_version") != page.projection_version):
                raise RebuildError("Search document identity or version does not match PostgreSQL")
        checked += len(pages)
        cursor = pages[-1].id
    if checked != total:
        raise RebuildError("PostgreSQL page count changed during identity validation")


async def _corpus_has_terms(sessions: SessionFactory, client: AsyncElasticsearch, target: str) -> bool:
    """Check authoritative indexed values using the index's field analyzers."""
    cursor = None
    while True:
        async with sessions() as session:
            query = (select(Page.id, Page.title, Page.text).where(Page.processing_state == "indexed")
                     .order_by(Page.id).limit(100))
            if cursor is not None:
                query = query.where(Page.id > cursor)
            pages = (await session.execute(query)).all()
            if not pages:
                return False
            keyword = await session.scalar(select(PageKeyword.page_id).where(
                PageKeyword.page_id.in_([page.id for page in pages])).limit(1))
        if keyword is not None:
            return True
        for page in pages:
            for field in ("title", "text"):
                value = getattr(page, field)
                if not value:
                    continue
                response = await client.indices.analyze(index=target, field=field, text=value)
                tokens = response.get("tokens")
                if not isinstance(tokens, list):
                    raise RebuildError("Search analyzer response is invalid")
                if tokens:
                    return True
        cursor = pages[-1].id


async def validate_rebuild(sessions: SessionFactory, client: AsyncElasticsearch, target: str,
                           sample_page_id: UUID | None = None,
                           word: str | None = None, phrase: str | None = None) -> int:
    """Verify counts, a representative document and word/phrase search results."""
    refresh = await client.indices.refresh(index=target)
    _require_successful_shards(refresh, refresh=True)
    result = await client.count(index=target)
    _require_successful_shards(result)
    async with sessions() as session:
        total = await session.scalar(select(func.count()).select_from(Page).where(Page.processing_state == "indexed"))
        if result.get("count") != total:
            raise RebuildError("Rebuilt document count does not match PostgreSQL")
        if total == 0:
            return 0
        if sample_page_id is None or not word or not word.strip() or not phrase or not phrase.strip():
            raise RebuildError("A representative sample page, word and phrase are required")
        page = await session.scalar(select(Page).where(Page.id == sample_page_id, Page.processing_state == "indexed"))
        if page is None:
            raise RebuildError("Sample page is not indexed in PostgreSQL")
        terms = (await session.execute(
            select(Keyword.normalized_term).join(PageKeyword, Keyword.id == PageKeyword.keyword_id)
            .where(PageKeyword.page_id == page.id)
            .order_by(PageKeyword.score.desc(), Keyword.normalized_term)
        )).scalars().all()
        expected = build_search_document(page.id, page.crawl_id, page.url, page.title, page.text, terms)
        version = page.projection_version
    await _validate_identities(sessions, client, target, total)
    document = await client.get(index=target, id=str(sample_page_id))
    if (document.get("_index") != target or document.get("_id") != str(sample_page_id)
            or type(document.get("_version")) is not int or document.get("_version") != version
            or document.get("_source") != expected):
        raise RebuildError("Representative search document does not match PostgreSQL")
    sample_matches = []
    for query, query_type in ((word, "best_fields"), (phrase, "phrase")):
        response = await client.search(
            index=target, size=1, track_total_hits=True, allow_partial_search_results=False,
            query={"bool": {"filter": [{"ids": {"values": [str(sample_page_id)]}}],
                            "must": [{"multi_match": {"query": query, "type": query_type,
                                                       "fields": ["title^3", "text", "keywords"]}}]}},
        )
        _require_successful_shards(response)
        if response.get("timed_out") is not False:
            raise RebuildError("Representative search did not complete")
        hits = response.get("hits")
        hits = hits.get("total") if isinstance(hits, Mapping) else None
        if not isinstance(hits, Mapping) or type(hits.get("value")) is not int or hits.get("relation") != "eq":
            raise RebuildError("Representative search response is invalid")
        sample_matches.append(hits["value"] == 1)
    if all(sample_matches):
        return total
    if await _corpus_has_terms(sessions, client, target):
        raise RebuildError("Representative search query did not match")
    for query, query_type in ((word, "best_fields"), (phrase, "phrase")):
        response = await client.search(
            index=target, size=1, track_total_hits=True, allow_partial_search_results=False,
            query={"multi_match": {"query": query, "type": query_type, "fields": ["title^3", "text", "keywords"]}},
        )
        _require_successful_shards(response)
        if response.get("timed_out") is not False:
            raise RebuildError("Representative search did not complete")
        hits = response.get("hits")
        hits = hits.get("total") if isinstance(hits, Mapping) else None
        if (not isinstance(hits, Mapping) or type(hits.get("value")) is not int
                or hits.get("value") != 0 or hits.get("relation") != "eq"):
            raise RebuildError("Termless corpus search returned unexpected results")
    return total


async def _run(target: str, batch_size: int, sample_page_id: UUID | None,
               word: str | None, phrase: str | None, *, create_only: bool = False) -> RebuildResult:
    endpoint = os.environ.get("ELASTICSEARCH_URL")
    if not endpoint:
        raise RebuildError("ELASTICSEARCH_URL is required")
    active = os.environ.get("ELASTICSEARCH_INDEX")
    if not active or active != active.strip():
        raise RebuildError("An explicit active index is required")
    try:
        database_url = database_url_from_environment()
    except RuntimeError as error:
        raise RebuildError("Database configuration is missing") from error
    engine = create_async_engine(database_url)
    client = AsyncElasticsearch(endpoint, request_timeout=10, max_retries=0, retry_on_timeout=False)
    try:
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        rebuilt = await rebuild(sessions, client, target, active, batch_size, create_only=create_only)
        before_validation = await read_index_identity(client, target)
        verified = await validate_rebuild(sessions, client, target, sample_page_id, word, phrase)
        if rebuilt != verified:
            raise RebuildError("Rebuild count changed during validation")
        await validate_target_compatibility(client, target)
        after_validation = await read_index_identity(client, target)
        if after_validation != before_validation:
            raise RebuildError("Rebuild index changed during validation")
        return RebuildResult(verified, *after_validation)
    finally:
        await client.close()
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description="Rebuild a dedicated Content search index")
    parser.add_argument("--target-index", required=True)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--sample-page-id", type=UUID)
    parser.add_argument("--sample-word")
    parser.add_argument("--sample-phrase")
    parser.add_argument("--migration", action="store_true", help="Require a new index for this invocation")
    args = parser.parse_args()
    try:
        result = asyncio.run(_run(args.target_index, args.batch_size, args.sample_page_id, args.sample_word,
                                  args.sample_phrase, create_only=args.migration))
    except (RebuildError, SQLAlchemyError, TransportError, ApiError, OSError, ValueError) as error:
        print(f"Rebuild failed ({type(error).__name__}); verify configuration and backend availability.",
              file=sys.stderr)
        return 1
    print(f"Rebuilt and verified {result.count} pages. Operator activation is pending.")
    print(f"Validated index: {result.index_name}; index.uuid: {result.index_uuid}")
    print("Keep the write freeze in place until cutover.")
    return 0


def _safe_excepthook(error_type: type[BaseException], error: BaseException,
                     tb: TracebackType | None) -> None:
    # Preserve diagnostic locations without rendering exception messages or source lines.
    print(f"Unexpected rebuild error ({error_type.__name__})", file=sys.stderr)
    for frame, lineno in traceback.walk_tb(tb):
        print(f"  {os.path.basename(frame.f_code.co_filename)}:{lineno} in {frame.f_code.co_name}", file=sys.stderr)


if __name__ == "__main__":
    sys.excepthook = _safe_excepthook
    raise SystemExit(main())
