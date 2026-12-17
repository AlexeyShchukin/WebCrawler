"""Add the authoritative search projection version.

Revision ID: 0003_search_projection_version
Revises: 0002_outbox_retry_schedule
"""

import sqlalchemy as sa

from alembic import op

revision = "0003_search_projection_version"
down_revision = "0002_outbox_retry_schedule"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("pages", sa.Column("projection_version", sa.BigInteger(), nullable=True))
    op.execute("UPDATE pages SET projection_version = fetch_attempt::bigint")
    op.alter_column("pages", "projection_version", existing_type=sa.BigInteger(), nullable=False)
    op.create_check_constraint(
        "ck_pages_projection_version",
        "pages",
        "projection_version >= fetch_attempt AND projection_version > 0",
    )
    op.create_table(
        "keyword_maintenance_scopes",
        sa.Column("transaction_id", sa.BigInteger(), primary_key=True),
        sa.Column("page_ids", sa.ARRAY(sa.Uuid()), nullable=False),
    )
    op.execute("ALTER TABLE public.keyword_maintenance_scopes OWNER TO content_owner")
    op.execute("REVOKE ALL ON public.keyword_maintenance_scopes FROM PUBLIC, content_runtime")
    op.execute("""
        CREATE FUNCTION check_keyword_maintenance(requested uuid[]) RETURNS void
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
        DECLARE allowed uuid[];
        BEGIN
            SELECT page_ids INTO allowed FROM public.keyword_maintenance_scopes
            WHERE transaction_id = txid_current();
            IF FOUND AND NOT requested <@ allowed THEN
                RAISE EXCEPTION 'maintenance scope cannot be expanded';
            END IF;
        END
        $$
    """)
    op.execute("""
        CREATE FUNCTION begin_keyword_maintenance(requested uuid[]) RETURNS void
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
        DECLARE
            allowed uuid[];
            normalized uuid[];
            locked_count integer;
        BEGIN
            IF requested IS NULL OR array_position(requested, NULL) IS NOT NULL THEN
                RAISE EXCEPTION 'invalid maintenance scope';
            END IF;
            SELECT coalesce(array_agg(DISTINCT id ORDER BY id), ARRAY[]::uuid[])
            INTO normalized FROM unnest(requested) AS item(id);
            SELECT page_ids INTO allowed FROM public.keyword_maintenance_scopes
            WHERE transaction_id = txid_current();
            IF FOUND THEN
                IF NOT normalized <@ allowed THEN
                    RAISE EXCEPTION 'maintenance scope cannot be expanded';
                END IF;
                RETURN;
            END IF;
            DELETE FROM public.keyword_maintenance_scopes WHERE transaction_id IN (
                SELECT transaction_id FROM public.keyword_maintenance_scopes
                WHERE transaction_id <> txid_current() FOR UPDATE SKIP LOCKED
            );
            INSERT INTO public.keyword_maintenance_scopes VALUES (txid_current(), normalized);
            PERFORM id FROM public.pages WHERE id = ANY(normalized) ORDER BY id FOR UPDATE;
            GET DIAGNOSTICS locked_count = ROW_COUNT;
            IF locked_count <> cardinality(normalized) THEN
                RAISE EXCEPTION 'page does not exist';
            END IF;
        END
        $$
    """)
    op.execute("""
        CREATE FUNCTION pages_projection_version_guard() RETURNS trigger
        LANGUAGE plpgsql SECURITY INVOKER AS $$
        BEGIN
            PERFORM public.check_keyword_maintenance(ARRAY[NEW.id]);
            IF TG_OP = 'INSERT' THEN
                IF NEW.projection_version IS NOT NULL THEN
                    RAISE EXCEPTION 'projection_version is database managed';
                END IF;
                NEW.projection_version := NEW.fetch_attempt;
                RETURN NEW;
            END IF;
            IF NEW.projection_version IS DISTINCT FROM OLD.projection_version THEN
                IF current_user = 'content_projection_bump'
                   AND NEW.projection_version = OLD.projection_version + 1
                   AND (to_jsonb(NEW) - 'projection_version') =
                       (to_jsonb(OLD) - 'projection_version') THEN
                    RETURN NEW;
                END IF;
                RAISE EXCEPTION 'projection_version is database managed';
            END IF;
            IF (NEW.id, NEW.url_id, NEW.crawl_id) IS DISTINCT FROM
               (OLD.id, OLD.url_id, OLD.crawl_id)
               OR NEW.fetch_attempt < OLD.fetch_attempt THEN
                RAISE EXCEPTION 'page identity or attempt changed';
            END IF;
            IF NEW.fetch_attempt = OLD.fetch_attempt AND
               (NEW.url, NEW.http_status, NEW.content_type, NEW.content_ref,
                NEW.source_event_id, NEW.fetched_at) IS DISTINCT FROM
               (OLD.url, OLD.http_status, OLD.content_type, OLD.content_ref,
                OLD.source_event_id, OLD.fetched_at) THEN
                RAISE EXCEPTION 'fetch metadata changed within an attempt';
            END IF;
            IF (NEW.fetch_attempt, NEW.url, NEW.title, NEW.text) IS DISTINCT FROM
               (OLD.fetch_attempt, OLD.url, OLD.title, OLD.text) THEN
                NEW.projection_version := GREATEST(OLD.projection_version + 1, NEW.fetch_attempt);
            END IF;
            RETURN NEW;
        END
        $$
    """)
    op.execute("""
        CREATE TRIGGER pages_projection_version_guard
        BEFORE INSERT OR UPDATE ON pages
        FOR EACH ROW EXECUTE FUNCTION pages_projection_version_guard()
    """)
    op.execute("""
        CREATE FUNCTION keyword_identity_guard() RETURNS trigger
        LANGUAGE plpgsql SECURITY INVOKER AS $$
        BEGIN
            IF (NEW.id, NEW.normalized_term) IS DISTINCT FROM (OLD.id, OLD.normalized_term) THEN
                RAISE EXCEPTION 'keyword identity is immutable';
            END IF;
            RETURN NEW;
        END
        $$
    """)
    op.execute("""
        CREATE TRIGGER keyword_identity_guard BEFORE UPDATE ON keywords
        FOR EACH ROW EXECUTE FUNCTION keyword_identity_guard()
    """)
    op.execute("""
        CREATE FUNCTION page_keywords_bump() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                UPDATE public.pages SET projection_version = projection_version + 1
                WHERE id IN (SELECT DISTINCT page_id FROM new_rows);
            ELSIF TG_OP = 'DELETE' THEN
                UPDATE public.pages SET projection_version = projection_version + 1
                WHERE id IN (SELECT DISTINCT page_id FROM old_rows);
            ELSE
                UPDATE public.pages SET projection_version = projection_version + 1
                WHERE id IN (
                    SELECT page_id FROM (
                        (SELECT * FROM old_rows EXCEPT SELECT * FROM new_rows)
                        UNION
                        (SELECT * FROM new_rows EXCEPT SELECT * FROM old_rows)
                    ) AS changed
                );
            END IF;
            RETURN NULL;
        END
        $$
    """)
    op.execute("ALTER FUNCTION page_keywords_bump() OWNER TO content_projection_bump")
    op.execute("REVOKE CREATE ON SCHEMA public FROM content_projection_bump")
    op.execute("GRANT USAGE ON SCHEMA public TO content_projection_bump")
    op.execute("GRANT SELECT (id, projection_version), UPDATE (projection_version) ON pages TO content_projection_bump")
    for action, transition in (
        ("insert", "NEW TABLE AS new_rows"),
        ("update", "OLD TABLE AS old_rows NEW TABLE AS new_rows"),
        ("delete", "OLD TABLE AS old_rows"),
    ):
        op.execute(f"""
            CREATE TRIGGER page_keywords_version_{action}
            AFTER {action.upper()} ON page_keywords REFERENCING {transition}
            FOR EACH STATEMENT EXECUTE FUNCTION page_keywords_bump()
        """)
    op.execute("""
        CREATE FUNCTION reject_page_keywords_truncate() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'TRUNCATE page_keywords is not permitted';
        END
        $$
    """)
    op.execute("""
        CREATE TRIGGER page_keywords_reject_truncate BEFORE TRUNCATE ON page_keywords
        FOR EACH STATEMENT EXECUTE FUNCTION reject_page_keywords_truncate()
    """)
    op.execute("""
        CREATE FUNCTION replace_page_keywords(target uuid, keyword_ids uuid[], scores double precision[])
        RETURNS void LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, public, pg_temp AS $$
        BEGIN
            IF keyword_ids IS NULL OR scores IS NULL OR
               cardinality(keyword_ids) IS DISTINCT FROM cardinality(scores) THEN
                RAISE EXCEPTION 'keyword and score counts differ';
            END IF;
            PERFORM public.check_keyword_maintenance(ARRAY[target]);
            PERFORM 1 FROM public.pages WHERE id = target FOR UPDATE;
            IF NOT FOUND THEN RAISE EXCEPTION 'page does not exist'; END IF;
            IF cardinality(keyword_ids) = (SELECT count(*) FROM public.page_keywords WHERE page_id = target)
               AND NOT EXISTS (
                   (SELECT id, score FROM unnest(keyword_ids, scores) AS item(id, score))
                   EXCEPT
                   (SELECT keyword_id, score FROM public.page_keywords WHERE page_id = target)
               ) AND NOT EXISTS (
                   (SELECT keyword_id, score FROM public.page_keywords WHERE page_id = target)
                   EXCEPT
                   (SELECT id, score FROM unnest(keyword_ids, scores) AS item(id, score))
               ) THEN
                RETURN;
            END IF;
            DELETE FROM public.page_keywords WHERE page_id = target;
            INSERT INTO public.page_keywords (page_id, keyword_id, score)
            SELECT target, id, score FROM unnest(keyword_ids, scores) AS item(id, score);
        END
        $$
    """)
    op.execute("""
        CREATE FUNCTION move_page_keywords(source uuid, destination uuid, keyword_ids uuid[])
        RETURNS void LANGUAGE plpgsql SECURITY DEFINER
        SET search_path = pg_catalog, public, pg_temp AS $$
        DECLARE locked_count integer;
        BEGIN
            IF source IS NULL OR destination IS NULL OR source = destination OR keyword_ids IS NULL THEN
                RAISE EXCEPTION 'invalid page move';
            END IF;
            PERFORM public.check_keyword_maintenance(ARRAY[source, destination]);
            PERFORM id FROM public.pages WHERE id IN (source, destination) ORDER BY id FOR UPDATE;
            GET DIAGNOSTICS locked_count = ROW_COUNT;
            IF locked_count <> 2 THEN RAISE EXCEPTION 'page does not exist'; END IF;
            IF cardinality(keyword_ids) <> (
                SELECT count(*) FROM public.page_keywords
                WHERE page_id = source AND keyword_id = ANY(keyword_ids)
            ) THEN
                RAISE EXCEPTION 'keyword membership changed';
            END IF;
            UPDATE public.page_keywords SET page_id = destination
            WHERE page_id = source AND keyword_id = ANY(keyword_ids);
        END
        $$
    """)
    op.execute("REVOKE ALL ON FUNCTION page_keywords_bump() FROM PUBLIC")
    op.execute("REVOKE ALL ON FUNCTION replace_page_keywords(uuid, uuid[], double precision[]) FROM PUBLIC")
    op.execute("REVOKE ALL ON FUNCTION move_page_keywords(uuid, uuid, uuid[]) FROM PUBLIC")
    op.execute("REVOKE ALL ON FUNCTION begin_keyword_maintenance(uuid[]) FROM PUBLIC")
    op.execute("REVOKE ALL ON FUNCTION check_keyword_maintenance(uuid[]) FROM PUBLIC")
    op.execute("GRANT USAGE, CREATE ON SCHEMA public TO content_owner")
    op.execute("GRANT USAGE ON SCHEMA public TO content_runtime")
    op.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC, content_runtime")
    for function in (
        "pages_projection_version_guard()", "keyword_identity_guard()", "reject_page_keywords_truncate()",
        "begin_keyword_maintenance(uuid[])", "check_keyword_maintenance(uuid[])",
        "replace_page_keywords(uuid, uuid[], double precision[])",
        "move_page_keywords(uuid, uuid, uuid[])",
    ):
        op.execute(f"ALTER FUNCTION public.{function} OWNER TO content_owner")
    op.execute("REVOKE ALL ON pages, keywords, page_keywords, processed_events, outbox_events FROM PUBLIC")
    op.execute("REVOKE ALL ON pages, keywords, page_keywords, processed_events, outbox_events FROM content_runtime")
    op.execute("GRANT SELECT ON pages, keywords, page_keywords, processed_events, outbox_events TO content_runtime")
    op.execute("GRANT INSERT ON keywords, processed_events, outbox_events TO content_runtime")
    op.execute("""
        GRANT UPDATE (published_at, publish_attempts, last_publish_error, next_attempt_at, failed_at)
        ON outbox_events TO content_runtime
    """)
    op.execute("""
        DO $$
        DECLARE columns_list text;
        BEGIN
            SELECT string_agg(quote_ident(attname), ', ' ORDER BY attnum) INTO columns_list
            FROM pg_attribute WHERE attrelid = 'public.pages'::regclass
                AND attnum > 0 AND NOT attisdropped AND attname <> 'projection_version';
            EXECUTE format('GRANT INSERT (%s), UPDATE (%s) ON public.pages TO content_runtime',
                           columns_list, columns_list);
            REVOKE INSERT (projection_version), UPDATE (projection_version) ON public.pages FROM content_runtime;
        END
        $$
    """)
    op.execute("GRANT EXECUTE ON FUNCTION replace_page_keywords(uuid, uuid[], double precision[]) TO content_runtime")
    op.execute("GRANT EXECUTE ON FUNCTION move_page_keywords(uuid, uuid, uuid[]) TO content_runtime")
    op.execute("GRANT EXECUTE ON FUNCTION begin_keyword_maintenance(uuid[]) TO content_runtime")
    op.execute("GRANT EXECUTE ON FUNCTION check_keyword_maintenance(uuid[]) TO content_runtime, content_projection_bump")


def downgrade() -> None:
    op.execute("DROP FUNCTION move_page_keywords(uuid, uuid, uuid[])")
    op.execute("DROP FUNCTION replace_page_keywords(uuid, uuid[], double precision[])")
    op.execute("DROP TRIGGER page_keywords_reject_truncate ON page_keywords")
    op.execute("DROP FUNCTION reject_page_keywords_truncate()")
    for action in ("insert", "update", "delete"):
        op.execute(f"DROP TRIGGER page_keywords_version_{action} ON page_keywords")
    op.execute("DROP FUNCTION page_keywords_bump()")
    op.execute("DROP TRIGGER keyword_identity_guard ON keywords")
    op.execute("DROP FUNCTION keyword_identity_guard()")
    op.execute("DROP TRIGGER pages_projection_version_guard ON pages")
    op.execute("DROP FUNCTION pages_projection_version_guard()")
    op.execute("DROP FUNCTION begin_keyword_maintenance(uuid[])")
    op.execute("DROP FUNCTION check_keyword_maintenance(uuid[])")
    op.drop_table("keyword_maintenance_scopes")
    op.drop_constraint("ck_pages_projection_version", "pages", type_="check")
    op.drop_column("pages", "projection_version")
