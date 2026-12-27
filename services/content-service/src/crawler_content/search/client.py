"""Safe creation and validation of the Content search index."""

import asyncio
import re
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

from elasticsearch import ApiError, AsyncElasticsearch
from pydantic import ValidationError

from crawler_content.failures import (
    FailureDecision,
    FailureDisposition,
    classify_failure,
)
from crawler_content.schemas import (
    _SEARCH_MAX_WINDOW,
    SearchItem,
    SearchQuery,
    SearchResponse,
)
from crawler_content.search.mapping import search_index_mapping
from crawler_content.settings import ContentSettings, ManagedContentSettings

_HIGHLIGHT_MAX_ANALYZED_OFFSET = 1_000_000
_SEARCH_TIMEOUT_SECONDS = 7.0


class IncompatibleMappingError(RuntimeError):
    """The existing index cannot safely store the expected projection."""


class InvalidSearchDocumentError(RuntimeError):
    """A search response or document violates the Content projection contract."""


class IncompleteSearchError(RuntimeError):
    """Elasticsearch did not return a complete search result."""


class InvalidIndexResponseError(RuntimeError):
    """Elasticsearch did not confirm the requested document and version."""


def _search_highlights(hit: Mapping[str, Any]) -> list[str] | None:
    raw = hit.get("highlight")
    if raw is None:
        return None
    if not isinstance(raw, Mapping) or any(key not in {"title", "text"} for key in raw):
        raise InvalidSearchDocumentError("Search highlights are invalid")
    fragments: list[str] = []
    for field in ("title", "text"):
        values = raw.get(field, [])
        if not isinstance(values, list) or any(not isinstance(value, str) for value in values):
            raise InvalidSearchDocumentError("Search highlights are invalid")
        fragments.extend(value for value in values if len(value) <= 500)
    return fragments[:3] or None


def validate_index_receipt(receipt: object, index: str, page_id: str, version: int) -> None:
    """Require a successful receipt for the exact submitted projection."""
    if (not isinstance(receipt, Mapping) or receipt.get("_index") != index
            or receipt.get("_id") != page_id or type(receipt.get("_version")) is not int
            or receipt.get("_version") != version or receipt.get("result") not in ("created", "updated")):
        raise InvalidIndexResponseError("Elasticsearch returned an invalid index receipt")


class SearchDocumentRejected(Exception):
    """A document-specific rejection returned by the index request itself."""

    def __init__(self, decision: FailureDecision) -> None:
        super().__init__("Search index rejected the document")
        self.decision = decision


class SearchClient:
    """Operate on one configured index using an injected async client."""

    def __init__(self, client: AsyncElasticsearch, index: str, *, expected_uuid: str | None = None) -> None:
        self._client = client
        self._index = index
        self._expected_uuid = expected_uuid

    async def close(self) -> None:
        """Release the underlying client's network resources."""
        await self._client.close()

    async def search(self, query: SearchQuery) -> SearchResponse:
        """Search fixed index fields using bounded, non-DSL user input."""
        phrase = len(query.q) >= 2 and query.q.startswith('"') and query.q.endswith('"')
        search_text = query.q[1:-1].strip() if phrase else query.q
        clauses: dict[str, object] = {
            "must": {"multi_match": {
                "query": search_text,
                "type": "phrase" if phrase else "best_fields",
                "fields": ["title^3", "text", "keywords"]
            }},
        }
        if query.crawl_id is not None:
            clauses["filter"] = [{"term": {"crawl_id": str(query.crawl_id)}}]
        async with asyncio.timeout(_SEARCH_TIMEOUT_SECONDS):
            result = await self._client.search(
                index=self._index,
                query={"bool": clauses},
                size=query.limit,
                from_=query.offset,
                sort=[{"_score": "desc"}, {"page_id": "asc"}],
                timeout="7s",
                track_total_hits=True,
                allow_partial_search_results=False,
                source_includes=["page_id", "crawl_id", "url", "title"],
                highlight={
                    "max_analyzed_offset": _HIGHLIGHT_MAX_ANALYZED_OFFSET,
                    "encoder": "html",
                    "pre_tags": ["<em>"],
                    "post_tags": ["</em>"],
                    "fields": {
                        "title": {"fragment_size": 100, "number_of_fragments": 3},
                        "text": {"fragment_size": 100, "number_of_fragments": 3},
                    },
                },
            )
        result = getattr(result, "body", result)
        try:
            if not isinstance(result, Mapping):
                raise InvalidSearchDocumentError("Search response is invalid")
            timed_out, shards, hits = result["timed_out"], result["_shards"], result["hits"]
            if not isinstance(shards, Mapping) or not isinstance(hits, Mapping) or type(timed_out) is not bool:
                raise InvalidSearchDocumentError("Search response is invalid")
            total_shards, successful, failed = shards["total"], shards["successful"], shards["failed"]
            if any(type(value) is not int or value < 0 for value in (total_shards, successful, failed)):
                raise InvalidSearchDocumentError("Search shard response is invalid")
            total, raw_hits = hits["total"], hits["hits"]
            if (not isinstance(total, Mapping) or type(total.get("value")) is not int
                    or total["value"] < 0 or not isinstance(raw_hits, list)):
                raise InvalidSearchDocumentError("Search hits response is invalid")
            if total.get("relation") not in ("eq", "gte") or total_shards < 1:
                raise InvalidSearchDocumentError("Search hits response is invalid")
            if timed_out or failed or successful != total_shards or total.get("relation") != "eq":
                raise IncompleteSearchError("Search response is incomplete")
            if len(raw_hits) != min(query.limit, max(0, total["value"] - query.offset)):
                raise InvalidSearchDocumentError("Search hit count is inconsistent")
            if any(isinstance(hit, Mapping) and isinstance(hit.get("_score"), bool) for hit in raw_hits):
                raise InvalidSearchDocumentError("Search score is invalid")
            items = [SearchItem(
                page_id=hit["_source"]["page_id"],
                crawl_id=hit["_source"]["crawl_id"],
                url=hit["_source"]["url"],
                title=hit["_source"]["title"],
                score=hit["_score"],
                highlights=_search_highlights(hit),
            )
                     for hit in raw_hits]
            return SearchResponse(items=items, total=total["value"], limit=query.limit, offset=query.offset)
        except (KeyError, TypeError, ValidationError) as error:
            raise InvalidSearchDocumentError("Search response or document is invalid") from error

    async def index_document(
            self,
            page_id: UUID,
            projection_version: int,
            document: dict[str, object]
    ) -> None:
        """Write the projection with strict external versioning and verify its receipt."""
        await self.validate_pipelines()
        try:
            response = await self._client.index(
                index=self._index,
                id=str(page_id),
                document=document,
                version=projection_version,
                version_type="external",
            )
        except ApiError as error:
            if self._expected_uuid is not None:
                await self.validate_pipelines()
            decision = classify_failure(error)
            if decision.disposition == FailureDisposition.FINAL:
                raise SearchDocumentRejected(decision) from error
            raise
        if self._expected_uuid is not None:
            await self.validate_pipelines()
        receipt = getattr(response, "body", response)
        validate_index_receipt(receipt, self._index, str(page_id), projection_version)

    async def get_document(self, page_id: UUID) -> Mapping[str, object]:
        """Read the current indexed document for external-version conflict verification."""
        if self._expected_uuid is not None:
            await self.validate_pipelines()
        response = await self._client.get(index=self._index, id=str(page_id), realtime=True)
        if self._expected_uuid is not None:
            await self.validate_pipelines()
        document = getattr(response, "body", response)
        if (not isinstance(document, Mapping) or document.get("_index") != self._index
                or document.get("_id") != str(page_id) or type(document.get("_version")) is not int
                or not isinstance(document.get("_source"), Mapping)):
            raise InvalidIndexResponseError("Elasticsearch returned an invalid indexed document")
        return document

    async def ensure_index(self) -> None:
        """Create the index or validate the index created by another worker."""
        try:
            response = await self._client.indices.create(
                index=self._index,
                mappings=search_index_mapping()
            )
        except ApiError as error:
            body = error.body
            info = body.get("error") if isinstance(body, Mapping) else None
            if not (error.status_code == 400 and isinstance(info, Mapping)
                    and info.get("type") == "resource_already_exists_exception"):
                raise
        else:
            if not response.get("acknowledged"):
                raise ConnectionError("Elasticsearch did not acknowledge index creation")
        await self.validate_mapping()
        await self.validate_pipelines()

    async def validate_deployment_index(self, expected_uuid: str) -> None:
        """Validate the existing concrete index without creating or changing it."""
        resolved = await self._client.indices.resolve_index(
            name=self._index,
            allow_no_indices=True,
            ignore_unavailable=True,
            expand_wildcards="none",
        )
        resolved = getattr(resolved, "body", resolved)
        indices = resolved.get("indices") if isinstance(resolved, Mapping) else None
        aliases = resolved.get("aliases", []) if isinstance(resolved, Mapping) else None
        data_streams = resolved.get("data_streams", []) if isinstance(resolved, Mapping) else None
        if (not isinstance(resolved, Mapping) or not isinstance(indices, list) or len(indices) != 1
                or not isinstance(indices[0], Mapping) or indices[0].get("name") != self._index
                or not isinstance(aliases, list) or aliases or not isinstance(data_streams, list) or data_streams):
            raise IncompatibleMappingError("Expected one concrete search index")

        async def check_uuid() -> None:
            response = await self._client.indices.get_settings(index=self._index, flat_settings=True)
            response = getattr(response, "body", response)
            if not isinstance(response, Mapping) or len(response) != 1 or self._index not in response:
                raise IncompatibleMappingError("Search index identity is invalid")
            info = response[self._index]
            settings = info.get("settings") if isinstance(info, Mapping) else None
            if not isinstance(settings, Mapping) or settings.get("index.uuid") != expected_uuid:
                raise IncompatibleMappingError("Search index identity does not match")

        if not isinstance(expected_uuid, str) or not expected_uuid:
            raise IncompatibleMappingError("Search index identity is required")
        await self.validate_auto_creation()
        await check_uuid()
        await self.validate_mapping()
        await self.validate_pipelines()
        await check_uuid()

    async def validate_auto_creation(self) -> None:
        """Require server-side protection against implicit target creation."""
        result = await self._client.cluster.get_settings(flat_settings=True, include_defaults=True)
        result = getattr(result, "body", result)
        if not isinstance(result, Mapping):
            raise IncompatibleMappingError("Search cluster settings are invalid")
        value = None
        for section in ("transient", "persistent", "defaults"):
            settings = result.get(section, {})
            if not isinstance(settings, Mapping):
                raise IncompatibleMappingError("Search cluster settings are invalid")
            if "action.auto_create_index" in settings:
                value = settings["action.auto_create_index"]
                break
        if value not in (False, "false"):
            raise IncompatibleMappingError("Search index automatic creation must be disabled")
        result = await self._client.indices.get_index_template()
        result = getattr(result, "body", result)
        templates = result.get("index_templates") if isinstance(result, Mapping) else None
        if not isinstance(templates, list):
            raise IncompatibleMappingError("Search index templates are invalid")
        for entry in templates:
            template = entry.get("index_template") if isinstance(entry, Mapping) else None
            if not isinstance(template, Mapping) or not isinstance(template.get("index_patterns"), list):
                raise IncompatibleMappingError("Search index templates are invalid")
            patterns = template["index_patterns"]
            if any(not isinstance(pattern, str) for pattern in patterns):
                raise IncompatibleMappingError("Search index templates are invalid")
            if ((template.get("allow_auto_create") is True or "data_stream" in template)
                    and any(re.fullmatch(re.escape(pattern).replace(r"\*", ".*").replace(r"\?", "."), self._index)
                            for pattern in patterns)):
                raise IncompatibleMappingError("Search index template permits automatic creation")

    async def validate_pipelines(self) -> None:
        """Reject ingest pipelines that can change the stored projection."""
        response = await self._client.indices.get_settings(
            index=self._index,
            flat_settings=True,
            include_defaults=True,
        )
        response = getattr(response, "body", response)
        if not isinstance(response, Mapping) or len(response) != 1 or self._index not in response:
            raise IncompatibleMappingError("Expected settings for exactly one search index")
        index_info = next(iter(response.values()))
        if not isinstance(index_info, Mapping):
            raise IncompatibleMappingError("Search index settings are invalid")
        settings = index_info.get("settings")
        defaults = index_info.get("defaults", {})
        if not isinstance(settings, Mapping) or not isinstance(defaults, Mapping):
            raise IncompatibleMappingError("Search index settings are invalid")
        if self._expected_uuid is not None and settings.get("index.uuid") != self._expected_uuid:
            raise IncompatibleMappingError("Search index identity does not match")
        for key in ("index.default_pipeline", "index.final_pipeline"):
            if settings.get(key, defaults.get(key, "_none")) != "_none":
                raise IncompatibleMappingError("Search index ingest pipeline is incompatible")

    async def validate_mapping(self) -> None:
        """Check the live mapping without creating or modifying the index."""
        response = await self._client.indices.get_mapping(index=self._index)
        response = getattr(response, "body", response)
        if not isinstance(response, Mapping) or len(response) != 1 or self._index not in response:
            raise IncompatibleMappingError("Expected exactly one search index")
        index_info: Any = next(iter(response.values()))
        mapping = index_info.get("mappings") if isinstance(index_info, Mapping) else None
        if not isinstance(mapping, Mapping):
            raise IncompatibleMappingError("Search mapping is missing")
        expected = search_index_mapping()
        source = mapping.get("_source", {})
        if (mapping.get("dynamic") != "strict" or mapping.get("properties") != expected["properties"]
                or not isinstance(source, Mapping) or source not in ({}, {"enabled": True})):
            raise IncompatibleMappingError("Search index mapping is incompatible")
        response = await self._client.indices.get_settings(
            index=self._index, flat_settings=True, include_defaults=True,
        )
        response = getattr(response, "body", response)
        if not isinstance(response, Mapping) or len(response) != 1 or self._index not in response:
            raise IncompatibleMappingError("Search index settings are invalid")
        index_info = response[self._index]
        settings = index_info.get("settings") if isinstance(index_info, Mapping) else None
        defaults = index_info.get("defaults", {}) if isinstance(index_info, Mapping) else None
        if not isinstance(settings, Mapping) or not isinstance(defaults, Mapping):
            raise IncompatibleMappingError("Search index settings are invalid")
        highlight_limit = settings.get(
            "index.highlight.max_analyzed_offset", defaults.get("index.highlight.max_analyzed_offset")
        )
        if isinstance(highlight_limit, bool) or not isinstance(highlight_limit, (str, int)):
            raise IncompatibleMappingError("Search index highlight limit is invalid")
        try:
            highlight_limit = int(highlight_limit)
        except ValueError as error:
            raise IncompatibleMappingError("Search index highlight limit is invalid") from error
        if highlight_limit < _HIGHLIGHT_MAX_ANALYZED_OFFSET:
            raise IncompatibleMappingError("Search index highlight limit is too small")
        value = settings.get("index.max_result_window", defaults.get("index.max_result_window"))
        if isinstance(value, bool) or not isinstance(value, (str, int)):
            raise IncompatibleMappingError("Search index result window is invalid")
        try:
            window = int(value)
        except ValueError as error:
            raise IncompatibleMappingError("Search index result window is invalid") from error
        if window < _SEARCH_MAX_WINDOW:
            raise IncompatibleMappingError("Search index result window is too small")


@asynccontextmanager
async def open_search_client(settings: ContentSettings) -> AsyncIterator[SearchClient]:
    """Own one client until startup fails or the service lifespan ends."""
    transport = AsyncElasticsearch(
        settings.elasticsearch_url,
        request_timeout=settings.elasticsearch_request_timeout_seconds,
        max_retries=0,
        retry_on_timeout=False,
    )
    search = SearchClient(transport, settings.elasticsearch_index, expected_uuid=(
        settings.elasticsearch_index_uuid if isinstance(settings, ManagedContentSettings) else None
    ))
    try:
        if isinstance(settings, ManagedContentSettings):
            await search.validate_deployment_index(settings.elasticsearch_index_uuid)
        else:
            await search.ensure_index()
        yield search
    finally:
        await search.close()
