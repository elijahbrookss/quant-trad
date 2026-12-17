"""Transactional invalidation for disposable per-manifest catalog checks.

Only the four relations read by an active preparation are covered. Legacy
manifests retain their existing full proof. Every changed key participates in
the writer transaction, even if certification races the writer's snapshot.
"""
from hashlib import sha256
import json

from sqlalchemy import text

TABLES = (
    "fact_archive_series", "fact_archive_dependencies",
    "fact_archive_prepared_material_aliases", "fact_archive_prepared_canonical_dependencies",
)
CHECKS = "fact_archive_catalog_checks"
_EVENTS = {"insert": (4, None, "added"), "update": (16, "removed", "added"), "delete": (8, "removed", None)}


def _body(prepared, event):
    column = "preparation_id" if prepared else "manifest_id"
    sources = " UNION ".join(f"SELECT {column} AS key FROM {name}" for name in _EVENTS[event][1:] if name)
    ids = ("SELECT p.manifest_id FROM changed JOIN market.fact_archive_preparations p ON p.id=changed.key"
           if prepared else "SELECT key FROM changed")
    return f"""
BEGIN
    WITH changed AS ({sources}), affected(id) AS ({ids})
    INSERT INTO market.fact_archive_catalog_checks (manifest_id, binding)
    SELECT DISTINCT id, NULL::text FROM affected ORDER BY id
    ON CONFLICT (manifest_id) DO UPDATE SET binding=NULL;
    RETURN NULL;
END;
"""


def install(conn, *, new_prepared=False):
    """Clean bootstrap or explicit cutover. Header swaps retain the catalogs."""
    retained = conn.scalar(text("""
        SELECT EXISTS (
            SELECT FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
            WHERE c.relnamespace='market'::regnamespace AND c.relname=ANY(:names)
              AND t.tgname IN ('qt_invalidate_insert','qt_invalidate_update','qt_invalidate_delete')
        )
    """), {"names": list(TABLES)})
    if retained and not new_prepared:
        # Do not silently repair a partial installation or change its stamp.
        guard(conn)
        return
    # Rebuilding all four tables drops their triggers but leaves functions.
    # A full generation bootstrap can recreate just the two prepared
    # catalogs. Existing direct-page guards must still pass the final check.
    for prepared in ((True,) if retained else (False, True)):
        for event, (_, old, new) in _EVENTS.items():
            name = f"qt_invalidate_{'prepared' if prepared else 'page'}_{event}"
            conn.execute(text(
                f"CREATE OR REPLACE FUNCTION market.{name}() RETURNS trigger LANGUAGE plpgsql "
                "SET search_path=pg_catalog,pg_temp AS $qt$" + _body(prepared, event) + "$qt$"
            ))
            references = ("OLD TABLE AS removed " if old else "") + ("NEW TABLE AS added " if new else "")
            for table in TABLES:
                if table.startswith("fact_archive_prepared_") != prepared:
                    continue
                conn.execute(text(
                    f"CREATE TRIGGER qt_invalidate_{event} AFTER {event} ON market.{table} "
                    f"REFERENCING {references}FOR EACH STATEMENT EXECUTE FUNCTION market.{name}()"
                ))
                conn.execute(text(f"ALTER TABLE market.{table} ENABLE ALWAYS TRIGGER qt_invalidate_{event}"))
    guard(conn)


def lock(session):
    # SHARE conflicts with catalog DML and DDL. Never wait behind a writer.
    names = ", ".join("market." + name for name in (*TABLES, "fact_archive_active_generations"))
    session.execute(text(f"LOCK TABLE {names} IN SHARE MODE NOWAIT"))


def guard(session):
    """Bind exact installed code, trigger incarnations and relation rewrites.

    TRUNCATE and table replacement change the filenode. Disabling and
    re-enabling a trigger also invalidates evidence, even after rollback to
    the original definition in another committed transaction.
    """
    rows = session.execute(text("""
        SELECT c.relname,c.oid,pg_relation_filenode(c.oid) AS node,t.tgname,
               t.oid AS trigger_oid,t.xmin::text AS trigger_version,t.tgtype,
               t.tgoldtable,t.tgnewtable,p.proname,p.oid AS function_oid,
               p.xmin::text AS function_version,p.prosrc,p.proconfig
        FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
        JOIN pg_trigger t ON t.tgrelid=c.oid
        JOIN pg_proc p ON p.oid=t.tgfoid AND p.pronamespace=n.oid
        JOIN pg_language lang ON lang.oid=p.prolang
        WHERE n.nspname='market' AND c.relname=ANY(:names)
          AND c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity
          AND NOT c.relforcerowsecurity AND NOT c.relhassubclass
          AND t.tgenabled='A' AND NOT t.tgisinternal AND NOT t.tgdeferrable
          AND t.tgnargs=0 AND t.tgqual IS NULL AND lang.lanname='plpgsql'
          AND p.provolatile='v' AND NOT p.prosecdef AND p.pronargs=0
          AND t.tgname IN ('qt_invalidate_insert','qt_invalidate_update','qt_invalidate_delete')
        ORDER BY c.oid,t.oid
    """), {"names": list(TABLES)}).mappings().all()
    expected = {(table, event) for table in TABLES for event in _EVENTS}
    for row in rows:
        event = row["tgname"].removeprefix("qt_invalidate_")
        table = row["relname"]
        prepared = table.startswith("fact_archive_prepared_")
        if ((table, event) not in expected or not row["node"]
                or (row["tgtype"], row["tgoldtable"], row["tgnewtable"]) != _EVENTS[event]
                or row["proname"] != f"qt_invalidate_{'prepared' if prepared else 'page'}_{event}"
                or row["proconfig"] != ["search_path=pg_catalog, pg_temp"]
                or row["prosrc"] != _body(prepared, event)):
            raise RuntimeError("canonical_catalog_invalidation_changed")
        expected.remove((table, event))
    if expected:
        raise RuntimeError("canonical_catalog_invalidation_missing")
    return sha256(json.dumps([tuple(row.values()) for row in rows]).encode()).hexdigest()


def _upgrade():
    import argparse
    import os
    from sqlalchemy import create_engine
    from portal.backend.db.market_storage_models import MarketFactArchiveCatalogCheckRecord

    parser = argparse.ArgumentParser(description="Install active archive catalog invalidation")
    parser.add_argument("--execute", action="store_true", required=True)
    parser.parse_args()
    engine = create_engine(os.environ["PG_DSN"], hide_parameters=True)
    with engine.begin() as conn:
        conn.execute(text("SET LOCAL lock_timeout='500ms'"))
        conn.execute(text("SET LOCAL statement_timeout='10s'"))
        if conn.execute(text("SELECT to_regclass('market.fact_archive_catalog_checks')")).scalar_one() is None:
            lock(conn)
            MarketFactArchiveCatalogCheckRecord.__table__.create(conn)
            install(conn)
        stamp = guard(conn)
    print("catalog invalidation installed", stamp)


if __name__ == "__main__":
    _upgrade()
