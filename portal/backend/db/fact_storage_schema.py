"""Code-owned clean storage layout, partition admission, and startup checks.

This module never migrates an existing fact table. Historical data moves only
through the explicit operator cutover under scripts/db/.
"""

from __future__ import annotations

from datetime import date, timedelta
import logging
import re

from sqlalchemy import inspect, text

from .fact_identity_schema import (
    IDENTITY_TABLES, assert_fact_identity_contract, assert_fact_identity_references, ensure_fact_header_partition,
    install_fact_identity_functions,
)
from .fact_series_day_schema import (
    SERIES_DAY_TABLES, assert_fact_series_day_contract, install_fact_series_day_functions,
)
from .market_storage_models import MarketFactHotPayloadRecord
from .market_data_models import MarketFactVersionRecord
from .cold_history_models import (
    COLD_HISTORY_LAYOUT_VERSION, COLD_TABLE_NAMES,
    assert_cold_custody_catalog_placement, assert_cold_history_immutability, assert_cold_history_placement,
)

logger = logging.getLogger(__name__)

FACT_STORAGE_LAYOUT_VERSION = "market.fact_storage_tiers.v2"
FACT_BOOK_PREFIX_TABLES = ("fact_book_prefix_chunks", "fact_book_prefix_dependencies")
FACT_CANONICAL_DEPENDENCY_TABLES = ("fact_archive_canonical_dependencies",)
FACT_ARCHIVE_GENERATION_TABLES = (
    "fact_archive_preparations", "fact_archive_preparation_dependencies",
    "fact_archive_catalog_batches", "fact_archive_prepared_material_aliases",
    "fact_archive_prepared_canonical_dependencies", "fact_archive_active_generations",
    "fact_archive_verification_generations",
)
FACT_STORAGE_TABLES = (
    *IDENTITY_TABLES, *SERIES_DAY_TABLES, "fact_header_legacy",
    "fact_hot_payloads", "fact_retention_partitions", "fact_archive_manifests",
    "fact_archive_series", "fact_archive_dependencies", "fact_archive_material_aliases",
    "fact_archive_verifications", "fact_storage_state",
    *FACT_BOOK_PREFIX_TABLES,
    *FACT_CANONICAL_DEPENDENCY_TABLES,
    *FACT_ARCHIVE_GENERATION_TABLES, "fact_archive_catalog_checks",
)
FACT_STORAGE_IMMUTABLE_TABLES = (
    *IDENTITY_TABLES,
    "fact_hot_payloads", "fact_archive_manifests", "fact_archive_series", "fact_archive_dependencies",
    "fact_archive_material_aliases",
    "fact_archive_verifications",
    *FACT_BOOK_PREFIX_TABLES,
    *FACT_CANONICAL_DEPENDENCY_TABLES,
    "fact_archive_verification_generations",
)
FACT_PAYLOAD_INDEXES = frozenset(index.name for index in MarketFactHotPayloadRecord.__table__.indexes)
FACT_STORAGE_CUTOVER = "scripts/db/manual_migration_fact_storage_tiers_v1.py"
FACT_ARCHIVE_GENERATION_CUTOVER = "scripts/db/manual_migration_fact_archive_generations_v1.py"

HOT_PAYLOAD_VALIDATION_BODY = """
DECLARE
    revision_row market.fact_versions%ROWTYPE;
    partition_state text;
BEGIN
    -- EXECUTE replans with this row's day even after a connection would otherwise
    -- choose a generic plan that locks unrelated historical partitions.
    EXECUTE 'SELECT * FROM market.fact_versions WHERE id = $1 AND storage_day = $2'
        INTO revision_row USING NEW.id, NEW.storage_day;
    IF revision_row.id IS NULL OR
       (NEW.storage_day, NEW.series_id, NEW.payload_schema_id, NEW.observation_time)
       IS DISTINCT FROM
       (revision_row.storage_day, revision_row.series_id, revision_row.payload_schema_id, revision_row.observation_time)
    THEN
        RAISE EXCEPTION 'fact_hot_payload_identity_mismatch: fact_version_id=%', NEW.id;
    END IF;
    SELECT state INTO partition_state FROM market.fact_retention_partitions
    WHERE storage_day = NEW.storage_day FOR SHARE;
    IF partition_state IS DISTINCT FROM 'open' THEN
        RAISE EXCEPTION 'fact_hot_partition_not_open: storage_day=% fact_version_id=%',
            NEW.storage_day, NEW.id;
    END IF;
    RETURN NEW;
END;
"""

FACT_PAYLOAD_REQUIRED_BODY = """
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM market.fact_hot_payloads
        WHERE storage_day = NEW.storage_day AND id = NEW.id
    ) THEN
        RAISE EXCEPTION 'fact_hot_payload_missing: fact_version_id=% storage_day=%', NEW.id, NEW.storage_day;
    END IF;
    RETURN NULL;
END;
"""

COLD_FACT_READ_BODY = """
-- archive-generation-reader-floor-v1: older binaries must refuse this layout.
BEGIN
    RAISE EXCEPTION 'canonical_fact_cold_read_required: fact_version_id=% field=% use the tier-aware repository',
        fact_id, field_name;
END;
"""

FACT_ROWS_VIEW_SELECT = """
    SELECT versions.*,
           CASE WHEN hot.id IS NULL THEN market.cold_fact_read_required(versions.id, 'payload')
                ELSE hot.payload END AS payload,
           CASE WHEN hot.id IS NULL THEN market.cold_fact_read_required(versions.id, 'provenance')
                ELSE hot.provenance END AS provenance,
           CASE WHEN hot.id IS NULL THEN market.cold_fact_read_required(versions.id, 'quality')
                ELSE hot.quality END AS quality
    FROM market.fact_versions AS versions
    LEFT JOIN market.fact_hot_payloads AS hot
      ON hot.storage_day = versions.storage_day AND hot.id = versions.id
"""


def _view_signature(sql: str) -> str:
    # PostgreSQL expands stars, adds harmless parentheses/literal text casts,
    # and omits optional AS. Do not erase joins, predicates, or expressions.
    sql = re.sub(r"(?<=')::text\b", "", sql)
    # varchar revision IDs are rendered with text coercions for equality and
    # the text-argument error function. These are the only column casts erased.
    sql = re.sub(r"\b((?:versions|hot)\.id)::text\b", r"\1", sql)
    sql = re.sub(r"\bAS\b", "", sql, flags=re.IGNORECASE)
    return re.sub(r"[\s();]", "", sql).lower()


def install_fact_storage_functions(conn) -> None:
    """Install clean-layout enforcement. Called by clean bootstrap or explicit cutover only."""
    install_fact_identity_functions(conn)
    install_fact_series_day_functions(conn)
    conn.execute(text(
        "CREATE OR REPLACE FUNCTION market.assert_fact_hot_payload_valid() RETURNS trigger "
        "LANGUAGE plpgsql AS $qt$" + HOT_PAYLOAD_VALIDATION_BODY + "$qt$"
    ))
    conn.execute(text(
        "CREATE OR REPLACE FUNCTION market.require_fact_hot_payload() RETURNS trigger "
        "LANGUAGE plpgsql AS $qt$" + FACT_PAYLOAD_REQUIRED_BODY + "$qt$"
    ))
    conn.execute(text(
        "CREATE OR REPLACE FUNCTION market.cold_fact_read_required(fact_id text, field_name text) RETURNS jsonb "
        "LANGUAGE plpgsql AS $qt$" + COLD_FACT_READ_BODY + "$qt$"
    ))
    conn.execute(text(
        "CREATE TRIGGER trg_assert_fact_hot_payload_valid BEFORE INSERT ON market.fact_hot_payloads "
        "FOR EACH ROW EXECUTE FUNCTION market.assert_fact_hot_payload_valid()"
    ))
    conn.execute(text(
        "CREATE CONSTRAINT TRIGGER trg_require_fact_hot_payload AFTER INSERT ON market.fact_versions "
        "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION market.require_fact_hot_payload()"
    ))
    conn.execute(text(
        "ALTER TABLE market.fact_hot_payloads ENABLE ALWAYS TRIGGER trg_assert_fact_hot_payload_valid"
    ))
    conn.execute(text(
        "ALTER TABLE market.fact_versions ENABLE ALWAYS TRIGGER trg_require_fact_hot_payload"
    ))
    # This SQL projection preserves existing hot query fields. A consumer not
    # yet using the tier-aware repository must fail, never silently lose cold rows.
    conn.execute(text("CREATE VIEW market.fact_rows AS " + FACT_ROWS_VIEW_SELECT))
    install_fact_archive_generation_functions(conn)
    from .catalog_checks import install
    install(conn)


FACT_ARCHIVE_PREPARATION_MUTATION_BODY = """
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'canonical_archive_preparation_tombstone_immutable: preparation_id=%', OLD.id;
    END IF;
    IF (NEW.id,NEW.manifest_id,NEW.storage_day,NEW.page_ordinal,NEW.generation,
        NEW.verifier_version,NEW.source_binding_hash,NEW.manifest_descriptor,NEW.series_catalog,
        NEW.alias_count,NEW.canonical_dependency_count,NEW.alias_root,NEW.canonical_dependency_root,
        NEW.created_at)
       IS DISTINCT FROM
       (OLD.id,OLD.manifest_id,OLD.storage_day,OLD.page_ordinal,OLD.generation,
        OLD.verifier_version,OLD.source_binding_hash,OLD.manifest_descriptor,OLD.series_catalog,
        OLD.alias_count,OLD.canonical_dependency_count,OLD.alias_root,OLD.canonical_dependency_root,
        OLD.created_at)
    THEN
        RAISE EXCEPTION 'canonical_archive_preparation_identity_immutable: preparation_id=%', OLD.id;
    END IF;
    IF NEW.fence < OLD.fence OR NEW.fence > OLD.fence + 1 THEN
        RAISE EXCEPTION 'canonical_archive_preparation_fence_invalid: preparation_id=%', OLD.id;
    END IF;
    IF NEW.fence = OLD.fence AND NEW.owner_token_hash <> OLD.owner_token_hash THEN
        RAISE EXCEPTION 'canonical_archive_preparation_owner_without_fence: preparation_id=%', OLD.id;
    END IF;
    IF NEW.fence = OLD.fence + 1 AND OLD.lease_expires_at > clock_timestamp() THEN
        RAISE EXCEPTION 'canonical_archive_preparation_owner_live: preparation_id=%', OLD.id;
    END IF;
    IF NOT (
        NEW.state = OLD.state OR
        (OLD.state='building' AND NEW.state IN ('ready','abandoned') AND NOT EXISTS (
            SELECT 1 FROM market.fact_archive_active_generations WHERE preparation_id=OLD.id)) OR
        (OLD.state='ready' AND NEW.state='abandoned' AND NOT EXISTS (
            SELECT 1 FROM market.fact_archive_active_generations WHERE preparation_id=OLD.id)) OR
        (OLD.state='ready' AND NEW.state='active' AND EXISTS (
            SELECT 1 FROM market.fact_archive_active_generations WHERE preparation_id=NEW.id)) OR
        (OLD.state='active' AND NEW.state='superseded' AND NOT EXISTS (
            SELECT 1 FROM market.fact_archive_active_generations WHERE preparation_id=OLD.id))
    ) THEN
        RAISE EXCEPTION 'canonical_archive_preparation_transition_invalid: preparation_id=% old=% new=%',
            OLD.id,OLD.state,NEW.state;
    END IF;
    IF OLD.catalog_commitment IS NOT NULL AND NEW.catalog_commitment IS DISTINCT FROM OLD.catalog_commitment THEN
        RAISE EXCEPTION 'canonical_archive_preparation_commitment_immutable: preparation_id=%', OLD.id;
    END IF;
    IF NEW.state IN ('ready','active','superseded') AND NEW.catalog_commitment IS NULL THEN
        RAISE EXCEPTION 'canonical_archive_preparation_commitment_missing: preparation_id=%', OLD.id;
    END IF;
    IF NEW.updated_at < OLD.updated_at THEN
        RAISE EXCEPTION 'canonical_archive_preparation_clock_regressed: preparation_id=%', OLD.id;
    END IF;
    RETURN NEW;
END;
"""

FACT_ARCHIVE_ACTIVE_GENERATION_MUTATION_BODY = """
DECLARE
    target market.fact_archive_preparations%ROWTYPE;
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'canonical_archive_active_generation_delete_refused: manifest_id=%', OLD.manifest_id;
    END IF;
    SELECT * INTO target FROM market.fact_archive_preparations WHERE id=NEW.preparation_id FOR UPDATE;
    IF target.id IS NULL OR target.manifest_id <> NEW.manifest_id OR
       target.generation <> NEW.generation OR target.catalog_commitment <> NEW.catalog_commitment THEN
        RAISE EXCEPTION 'canonical_archive_active_generation_binding_invalid: manifest_id=%', NEW.manifest_id;
    END IF;
    IF TG_OP = 'INSERT' THEN
        IF target.state <> 'ready' THEN
            RAISE EXCEPTION 'canonical_archive_active_generation_not_ready: preparation_id=%', target.id;
        END IF;
        RETURN NEW;
    END IF;
    IF target.state <> 'ready' OR NEW.generation <= OLD.generation THEN
        RAISE EXCEPTION 'canonical_archive_generation_supersession_refused: manifest_id=%', OLD.manifest_id;
    END IF;
    RETURN NEW;
END;
"""


FACT_ARCHIVE_PREPARED_MUTATION_BODY = """
DECLARE
    parent_state text;
    cleanup_id text;
BEGIN
    IF TG_OP = 'INSERT' THEN
        SELECT state INTO parent_state FROM market.fact_archive_preparations
        WHERE id=NEW.preparation_id
          AND owner_token_hash=current_setting('qt.archive_preparation_owner', true)
          AND fence::text=current_setting('qt.archive_preparation_fence', true)
          AND id=current_setting('qt.archive_preparation_id', true);
        IF parent_state IS DISTINCT FROM 'building' THEN
            RAISE EXCEPTION 'prepared archive insert refused: preparation_id=% state=%', NEW.preparation_id,parent_state;
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP = 'UPDATE' THEN
        RAISE EXCEPTION 'immutable prepared archive relation %.% rejects UPDATE', TG_TABLE_SCHEMA,TG_TABLE_NAME;
    END IF;
    SELECT state INTO parent_state FROM market.fact_archive_preparations WHERE id=OLD.preparation_id;
    cleanup_id := current_setting('qt.archive_cleanup_preparation_id', true);
    IF parent_state IS DISTINCT FROM 'abandoned' OR cleanup_id IS DISTINCT FROM OLD.preparation_id THEN
        RAISE EXCEPTION 'prepared archive cleanup refused: preparation_id=% state=%', OLD.preparation_id,parent_state;
    END IF;
    RETURN OLD;
END;
"""


def install_fact_archive_generation_functions(conn) -> None:
    # This exact-body marker makes pre-generation binaries fail their existing
    # startup contract before they can ignore an active prepared generation.
    conn.execute(text(
        "CREATE OR REPLACE FUNCTION market.cold_fact_read_required(fact_id text, field_name text) RETURNS jsonb "
        "LANGUAGE plpgsql AS $qt$" + COLD_FACT_READ_BODY + "$qt$"
    ))
    conn.execute(text(
        "CREATE OR REPLACE FUNCTION market.guard_fact_archive_preparation_mutation() RETURNS trigger "
        "LANGUAGE plpgsql AS $qt$" + FACT_ARCHIVE_PREPARATION_MUTATION_BODY + "$qt$"
    ))
    conn.execute(text(
        "CREATE OR REPLACE FUNCTION market.guard_fact_archive_prepared_mutation() RETURNS trigger "
        "LANGUAGE plpgsql AS $qt$" + FACT_ARCHIVE_PREPARED_MUTATION_BODY + "$qt$"
    ))
    conn.execute(text(
        "CREATE OR REPLACE FUNCTION market.guard_fact_archive_active_generation_mutation() RETURNS trigger "
        "LANGUAGE plpgsql AS $qt$" + FACT_ARCHIVE_ACTIVE_GENERATION_MUTATION_BODY + "$qt$"
    ))
    conn.execute(text(
        "CREATE OR REPLACE TRIGGER trg_guard_fact_archive_preparation BEFORE UPDATE OR DELETE "
        "ON market.fact_archive_preparations FOR EACH ROW "
        "EXECUTE FUNCTION market.guard_fact_archive_preparation_mutation()"
    ))
    conn.execute(text(
        "ALTER TABLE market.fact_archive_preparations "
        "ENABLE ALWAYS TRIGGER trg_guard_fact_archive_preparation"
    ))
    conn.execute(text(
        "CREATE OR REPLACE TRIGGER trg_guard_fact_archive_active_generation BEFORE INSERT OR UPDATE OR DELETE "
        "ON market.fact_archive_active_generations FOR EACH ROW "
        "EXECUTE FUNCTION market.guard_fact_archive_active_generation_mutation()"
    ))
    conn.execute(text(
        "ALTER TABLE market.fact_archive_active_generations "
        "ENABLE ALWAYS TRIGGER trg_guard_fact_archive_active_generation"
    ))
    for table_name in (
        "fact_archive_preparation_dependencies", "fact_archive_catalog_batches",
        "fact_archive_prepared_material_aliases", "fact_archive_prepared_canonical_dependencies",
    ):
        conn.execute(text(
            f"CREATE OR REPLACE TRIGGER trg_guard_{table_name} BEFORE INSERT OR UPDATE OR DELETE ON market.{table_name} "
            "FOR EACH ROW EXECUTE FUNCTION market.guard_fact_archive_prepared_mutation()"
        ))
        conn.execute(text(
            f"ALTER TABLE market.{table_name} ENABLE ALWAYS TRIGGER trg_guard_{table_name}"
        ))


def fact_partition_name(storage_day: date) -> str:
    if type(storage_day) is not date:
        raise ValueError("fact_storage_partition_invalid: UTC date required")
    return "fact_hot_payloads_" + storage_day.strftime("%Y%m%d")


def ensure_fact_payload_partition(conn, storage_day: date) -> str:
    """Provision an empty, deterministic daily table once; never adopt unknown data."""
    ensure_fact_header_partition(conn, storage_day)
    name = fact_partition_name(storage_day)
    relation = "market." + name
    state = conn.execute(text(
        "SELECT state FROM market.fact_retention_partitions WHERE storage_day = :day"
    ), {"day": storage_day}).scalar_one_or_none()
    if state is not None:
        if state != "open":
            raise RuntimeError(f"fact_hot_partition_not_open: storage_day={storage_day} state={state}")
        return relation
    conn.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:name, 0))"), {"name": relation})
    state = conn.execute(text(
        "SELECT state FROM market.fact_retention_partitions WHERE storage_day = :day"
    ), {"day": storage_day}).scalar_one_or_none()
    if state is not None:
        if state != "open":
            raise RuntimeError(f"fact_hot_partition_not_open: storage_day={storage_day} state={state}")
        return relation
    if conn.execute(text("SELECT to_regclass(:name)"), {"name": relation}).scalar_one_or_none() is not None:
        raise RuntimeError(f"fact_hot_partition_unregistered: relation={relation} manual inspection required")
    until = storage_day + timedelta(days=1)
    # All identifiers/date literals are generated from a validated datetime.date.
    # ATTACH uses a less restrictive parent lock than CREATE TABLE ... PARTITION OF.
    conn.exec_driver_sql(f'CREATE TABLE market."{name}" (LIKE market.fact_hot_payloads INCLUDING ALL)')
    conn.exec_driver_sql(
        f'ALTER TABLE market."{name}" ADD CONSTRAINT "{name}_day" '
        f"CHECK (storage_day >= DATE '{storage_day.isoformat()}' AND storage_day < DATE '{until.isoformat()}')"
    )
    conn.exec_driver_sql(
        f'ALTER TABLE market.fact_hot_payloads ATTACH PARTITION market."{name}" '
        f"FOR VALUES FROM ('{storage_day.isoformat()}') TO ('{until.isoformat()}')"
    )
    conn.execute(text(
        "INSERT INTO market.fact_retention_partitions (storage_day, state) VALUES (:day, 'open')"
    ), {"day": storage_day})
    logger.warning("market_fact_partition_created | storage_day=%s relation=%s", storage_day, relation)
    return relation


def current_fact_storage_day(session) -> date:
    """Choose one database-owned placement day before a bounded ingestion batch."""
    day = session.execute(text("SELECT (clock_timestamp() AT TIME ZONE 'UTC')::date")).scalar_one()
    ensure_fact_payload_partition(session.connection(), day)
    return day


def assert_fact_storage_contract(
    conn, *, allow_missing_book_prefix_tables=False, allow_missing_canonical_dependency_tables=False,
) -> None:
    """Refuse an old, partial, or incompatible layout without altering it."""
    assert_fact_identity_contract(conn)
    inspector = inspect(conn)
    columns = {item["name"] for item in inspector.get_columns("fact_versions", schema="market")}
    if "storage_day" not in columns or columns & {"payload", "provenance", "quality"}:
        raise RuntimeError(
            "Canonical Fact storage layout requires an explicit cutover. Stop all writers and run "
            + FACT_STORAGE_CUTOVER
        )
    header_indexes = {item["name"] for item in inspector.get_indexes("fact_versions", schema="market")}
    if "ix_market_fact_storage_page" not in header_indexes:
        raise RuntimeError(f"Canonical storage page index is missing. Run {FACT_STORAGE_CUTOVER}")
    for index_name, keys, operator_script in (
        ("ix_market_fact_storage_family", ["storage_day", "fact_type"],
         "scripts/db/manual_add_fact_storage_family_index_v1.sql"),
        ("ix_market_fact_series_accepted", ["series_id", "accepted_at", "market_commit_seq"],
         "scripts/db/manual_add_fact_series_accepted_index_v1.sql"),
    ):
        compatible = conn.execute(text("""
            SELECT i.indisvalid AND i.indisready AND NOT i.indisunique
                   AND i.indpred IS NULL AND i.indexprs IS NULL
                   AND i.indnkeyatts = :key_count
                   AND i.indoption::text = :options
                   AND ARRAY(
                       SELECT pg_get_indexdef(i.indexrelid, position, true)
                       FROM generate_series(1, i.indnkeyatts) AS position
                       ORDER BY position
                   ) = CAST(:keys AS text[])
                   AND am.amname = 'btree'
            FROM pg_index i
            JOIN pg_class idx ON idx.oid = i.indexrelid
            JOIN pg_am am ON am.oid = idx.relam
            WHERE i.indexrelid = to_regclass(:relation)
              AND i.indrelid = 'market.fact_versions'::regclass
        """), {
            "relation": "market." + index_name, "keys": keys, "key_count": len(keys),
            "options": " ".join("0" for _ in keys),
        }).scalar_one_or_none()
        if compatible is not True:
            raise RuntimeError(
                f"Canonical operational index {index_name} is missing, invalid, or "
                f"incompatible. See docs/engineering/fact-header-layout-v2.md. "
                f"The historical helper {operator_script} is for the unpartitioned v1 layout only."
            )
    for name in FACT_STORAGE_TABLES:
        if conn.execute(text("SELECT to_regclass(:relation)"), {"relation": "market." + name}).scalar_one_or_none() is None:
            # Only the explicit offline metadata cutover may inspect the older
            # layout this way; normal startup must require the complete layout.
            if allow_missing_book_prefix_tables and name in FACT_BOOK_PREFIX_TABLES:
                continue
            if allow_missing_canonical_dependency_tables and name in FACT_CANONICAL_DEPENDENCY_TABLES:
                continue
            if name == "fact_archive_catalog_checks":
                raise RuntimeError("Missing catalog checks. See STORAGE_MANAGEMENT.md before upgrading.")
            cutover = FACT_ARCHIVE_GENERATION_CUTOVER if name in FACT_ARCHIVE_GENERATION_TABLES else FACT_STORAGE_CUTOVER
            raise RuntimeError(f"Canonical Fact storage is missing market.{name}. Run {cutover}")
    assert_fact_series_day_contract(conn)
    certificates = conn.execute(text(
        "SELECT layout_version,state FROM market.fact_storage_state ORDER BY layout_version LIMIT 2"
    )).all()
    authoritative_cold = certificates == [(COLD_HISTORY_LAYOUT_VERSION, "ready")]
    assert_fact_identity_references(
        conn, allow_missing_canonical_dependencies=allow_missing_canonical_dependency_tables,
        authoritative_cold=authoritative_cold,
    )
    if authoritative_cold:
        for table in COLD_TABLE_NAMES:
            if not inspector.has_table(table, schema="market"):
                raise RuntimeError(f"cold_fact_catalog_missing: relation=market.{table}")
        assert_cold_history_placement(conn)
        assert_cold_custody_catalog_placement(conn)
        assert_cold_history_immutability(conn)
        if inspector.has_table("fact_versions_legacy", schema="market"):
            raise RuntimeError("cold_fact_legacy_header_still_serving")
    elif certificates != [(FACT_STORAGE_LAYOUT_VERSION, "ready")]:
        raise RuntimeError(f"Canonical Fact storage cutover is not ready: certificates={certificates!r}")
    kind, key = conn.execute(text(
        "SELECT relkind, pg_get_partkeydef(oid) FROM pg_class WHERE oid = 'market.fact_hot_payloads'::regclass"
    )).one()
    if kind != "p" or key != "RANGE (storage_day)":
        raise RuntimeError(f"Canonical hot payloads must use daily range partitions. Run {FACT_STORAGE_CUTOVER}")
    pk = inspector.get_pk_constraint("fact_hot_payloads", schema="market")
    if tuple(pk.get("constrained_columns") or ()) != ("storage_day", "id"):
        raise RuntimeError("Canonical hot payload primary key differs from (storage_day, id)")
    indexes = {item["name"] for item in inspector.get_indexes("fact_hot_payloads", schema="market")}
    if FACT_PAYLOAD_INDEXES - indexes:
        raise RuntimeError(f"Canonical hot payload indexes missing: {sorted(FACT_PAYLOAD_INDEXES - indexes)}")
    if conn.execute(text("SELECT to_regclass('market.fact_rows')")).scalar_one_or_none() is None:
        raise RuntimeError(f"Canonical hot-row projection is missing. Run {FACT_STORAGE_CUTOVER}")
    actual_view = conn.execute(text("SELECT pg_get_viewdef('market.fact_rows'::regclass, true)")).scalar_one()
    expected_view = FACT_ROWS_VIEW_SELECT.replace(
        "versions.*", ", ".join("versions." + column.name for column in MarketFactVersionRecord.__table__.columns)
    )
    if _view_signature(actual_view) != _view_signature(expected_view):
        raise RuntimeError(f"Canonical hot-row projection differs. Run {FACT_STORAGE_CUTOVER}")
    for name, body in (
        ("assert_fact_hot_payload_valid", HOT_PAYLOAD_VALIDATION_BODY),
        ("require_fact_hot_payload", FACT_PAYLOAD_REQUIRED_BODY),
        ("cold_fact_read_required", COLD_FACT_READ_BODY),
    ):
        stored = conn.execute(text(
            "SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname = 'market' AND p.proname = :name"
        ), {"name": name}).scalars().all()
        if stored != [body]:
            raise RuntimeError(f"Canonical Fact storage function differs: market.{name}. Run {FACT_STORAGE_CUTOVER}")

    for table, trigger, function, kind, deferred in (
        ("fact_hot_payloads", "trg_assert_fact_hot_payload_valid", "assert_fact_hot_payload_valid", 7, False),
        ("fact_versions", "trg_require_fact_hot_payload", "require_fact_hot_payload", 5, True),
    ):
        actual = conn.execute(text(
            "SELECT t.tgtype, t.tgenabled, t.tgdeferrable, t.tginitdeferred, n.nspname, p.proname "
            "FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid "
            "JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE t.tgrelid = to_regclass(:relation) AND t.tgname = :trigger"
        ), {"relation": "market." + table, "trigger": trigger}).one_or_none()
        if actual is None or tuple(actual) != (kind, "A", deferred, deferred, "market", function):
            raise RuntimeError(f"Canonical Fact storage enforcement differs: {table}.{trigger}. Run {FACT_STORAGE_CUTOVER}")

    for name, body in (
        ("guard_fact_archive_preparation_mutation", FACT_ARCHIVE_PREPARATION_MUTATION_BODY),
        ("guard_fact_archive_prepared_mutation", FACT_ARCHIVE_PREPARED_MUTATION_BODY),
        ("guard_fact_archive_active_generation_mutation", FACT_ARCHIVE_ACTIVE_GENERATION_MUTATION_BODY),
    ):
        stored = conn.execute(text(
            "SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace "
            "WHERE n.nspname='market' AND p.proname=:name"
        ), {"name": name}).scalars().all()
        if stored != [body]:
            raise RuntimeError(
                f"Canonical archive generation function differs: market.{name}. "
                f"Run {FACT_ARCHIVE_GENERATION_CUTOVER}"
            )
    generation_triggers = [
        ("fact_archive_preparations", "trg_guard_fact_archive_preparation",
         "guard_fact_archive_preparation_mutation", 27),
        ("fact_archive_active_generations", "trg_guard_fact_archive_active_generation",
         "guard_fact_archive_active_generation_mutation", 31),
        ("fact_archive_verification_generations",
         "trg_reject_mutation_fact_archive_verification_generations",
         "reject_immutable_mutation", 27),
        *((table, "trg_guard_" + table, "guard_fact_archive_prepared_mutation", 31)
          for table in (
              "fact_archive_preparation_dependencies", "fact_archive_catalog_batches",
              "fact_archive_prepared_material_aliases",
              "fact_archive_prepared_canonical_dependencies",
          )),
    ]
    for table, trigger, function, kind in generation_triggers:
        actual = conn.execute(text(
            "SELECT t.tgtype,t.tgenabled,t.tgdeferrable,t.tginitdeferred,n.nspname,p.proname "
            "FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid "
            "JOIN pg_namespace n ON n.oid=p.pronamespace "
            "WHERE t.tgrelid=to_regclass(:relation) AND t.tgname=:trigger"
        ), {"relation": "market." + table, "trigger": trigger}).one_or_none()
        if actual is None or tuple(actual) != (kind, "A", False, False, "market", function):
            raise RuntimeError(
                f"Canonical archive generation enforcement differs: {table}.{trigger}. "
                f"Run {FACT_ARCHIVE_GENERATION_CUTOVER}"
            )
