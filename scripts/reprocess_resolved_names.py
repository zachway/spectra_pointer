"""One-off: attach holdings whose target name now resolves to a star (PRs
#286 and #287: planetary nebulae, X-ray binaries, pulsars, supergiants, YSOs,
and squashed variable-star names like "DODra").

Those PRs only change new lookups. This applies them to rows already in
spectroscopy_holdings, from a CSV of names resolved beforehand with the same
rules (columns nm,main_id,otype,gaia,ra,de; gaia is SIMBAD's Gaia DR3 id), so
it makes no SIMBAD or Gaia requests of its own.

A holding is attached (match_method='name_resolved') when its raw_target_name
is in the CSV, unless:
  - it is already matched by name or by the archive's own Gaia id;
  - it has triage votes;
  - its position is over sync.matcher's 10' name-match limit from the star.
    These keep whatever they have now: match_records would reset them.
Names are dropped when their normalized form (what sync.matcher looks up) is
ambiguous: two CSV rows sharing it disagree on the star, or another tracked
star already has it as an alias.

--counterparts takes a CSV of nm,ra,de instead: CVs and novae SIMBAD has no
Gaia id for, matched to Gaia DR4 at that position by ingest.gaia_counterpart
(the rule new syncs use). Names without a clear counterpart are left alone.

Unlike the other reprocess scripts this updates rows directly instead of
calling match_records, so rows whose name is rejected are never touched.

--apply saves every changed row's old values in reprocess_names_backup, and
the aliases it adds in reprocess_names_alias_backup, first. --undo reverts
both; stars added stay (harmless without holdings). Without either flag it
only reports. Re-runnable: rows already attached are not selected again.

Usage:
    python3 -m scripts.reprocess_resolved_names names.csv [--counterparts] [--apply | --undo]
"""

from __future__ import annotations

import argparse
import csv
import logging
import math
import os
import time
from collections import Counter, defaultdict

import psycopg

from ingest.add_star import add_stars_batch
from ingest.gaia_counterpart import _field_sources as field_sources
from ingest.gaia_counterpart import pick_counterpart, track_counterparts
from sync import matcher

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

UPDATE_CHUNK = 5000
# Rest between batches: morgan has 2 cores, shared with the syncs and exports.
PAUSE_S = 3

BACKUP_SQL = """
CREATE TABLE IF NOT EXISTS reprocess_names_backup (
    holding_id    BIGINT PRIMARY KEY,
    old_star_id   BIGINT,
    match_method  TEXT NOT NULL,
    match_status  TEXT NOT NULL,
    theta_arcsec  REAL,
    new_star_id   BIGINT NOT NULL,
    saved_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS reprocess_names_alias_backup (
    star_id        BIGINT PRIMARY KEY,
    added_aliases  TEXT[] NOT NULL,
    saved_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

CANDIDATES_SQL = """
SELECT h.id, h.star_id, h.raw_target_name, h.raw_ra, h.raw_dec, h.obs_date
FROM spectroscopy_holdings h
JOIN reprocess_names n ON n.nm = h.raw_target_name
WHERE h.match_method NOT IN ('name_resolved', 'direct_gaia_column', 'manual')
  AND NOT EXISTS (SELECT 1 FROM skip_classifications c
                  WHERE c.archive_code = h.archive_code AND c.archive_obs_id = h.archive_obs_id)
"""


def load_names(path: str) -> dict[str, tuple[int, float, float]]:
    """name -> (Gaia DR3 id, ra, dec)."""
    with open(path, newline="") as f:
        return {r["nm"]: (int(r["gaia"]), float(r["ra"]), float(r["de"])) for r in csv.DictReader(f)}


def drop_ambiguous(names: dict[str, tuple[int, float, float]], tracked: dict[str, int]) -> dict:
    """Without the names whose normalized form points at more than one star.
    tracked: normalized alias -> Gaia DR3 id (None for a star without one)."""
    by_key: dict[str, set[int]] = defaultdict(set)
    for name, (gaia_id, _, _) in names.items():
        by_key[matcher._normalize_name(name)].add(gaia_id)
    kept = {}
    for name, value in names.items():
        key = matcher._normalize_name(name)
        if len(by_key[key]) == 1 and tracked.get(key, value[0]) == value[0]:
            kept[name] = value
    return kept


def _tracked_aliases(conn: psycopg.Connection, keys: set[str]) -> dict[str, int]:
    """Normalized alias -> its star's Gaia DR3 id, for the keys asked about."""
    out = {}
    with conn.cursor(name="tracked_aliases") as cur:
        cur.itersize = 50_000
        cur.execute("SELECT gaia_source_id, name_aliases FROM stars WHERE name_aliases IS NOT NULL")
        for gaia_id, aliases in cur:
            for alias in aliases:
                key = matcher._normalize_name(alias)
                if key in keys:
                    out[key] = gaia_id
    return out


def plausible(ra, dec, obs_date, star_ra: float, star_dec: float) -> bool:
    """sync.matcher._name_match_plausible's rule without its per-row astropy
    cost (minutes of CPU over ~200k rows). Ignores proper motion, which can't
    matter at 10' except for a few nearby stars, tracked by name already."""
    if ra is None or dec is None or obs_date is None or not -90.0 <= dec <= 90.0:
        return True
    d1, d2, dra = math.radians(dec), math.radians(star_dec), math.radians(ra - star_ra)
    hav = math.sin((d2 - d1) / 2) ** 2 + math.cos(d1) * math.cos(d2) * math.sin(dra / 2) ** 2
    return math.degrees(2 * math.asin(min(1.0, math.sqrt(hav)))) * 3600 <= matcher.NAME_MATCH_SANITY_RADIUS_ARCSEC


def find_changes(conn: psycopg.Connection, names: dict) -> tuple[list[tuple], Counter]:
    """([(holding id, current star_id, names[name][0])], counts by outcome).
    names[name] is (Gaia DR3 id, ra, dec), or (name, ra, dec) for counterparts."""
    with conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE IF NOT EXISTS reprocess_names (nm TEXT PRIMARY KEY)")
        cur.execute("TRUNCATE reprocess_names")
        with cur.copy("COPY reprocess_names (nm) FROM STDIN") as copy:
            for name in names:
                copy.write_row((name,))
        cur.execute("ANALYZE reprocess_names")
        cur.execute("SELECT star_id, gaia_source_id FROM stars WHERE gaia_source_id = ANY(%s)",
                    (sorted({v[0] for v in names.values() if isinstance(v[0], int)}),))
        gaia_of = dict(cur.fetchall())
        cur.execute(CANDIDATES_SQL)
        rows = cur.fetchall()

    changes, counts = [], Counter()
    for holding_id, star_id, name, ra, dec, obs_date in rows:
        gaia_id, star_ra, star_dec = names[name]
        if not plausible(ra, dec, obs_date, star_ra, star_dec):
            counts["left alone: over 10' away"] += 1
            continue
        counts["new" if star_id is None else "same star" if gaia_of.get(star_id) == gaia_id else "moved"] += 1
        changes.append((holding_id, star_id, gaia_id))
    return changes, counts


def apply(conn: psycopg.Connection, names: dict, changes: list[tuple[int, int | None, int]]) -> int:
    used = {gaia_id for _, _, gaia_id in changes}
    aliases: dict[int, list[str]] = defaultdict(list)
    for name, (gaia_id, _, _) in names.items():
        if gaia_id in used:
            aliases[gaia_id].append(name)
    with conn.cursor() as cur:
        cur.execute("SELECT gaia_source_id, name_aliases FROM stars WHERE gaia_source_id = ANY(%s)", (sorted(used),))
        existing = {gaia_id: set(old or []) for gaia_id, old in cur.fetchall()}
    result = add_stars_batch(conn, sorted(used), known_aliases=aliases, offline=True)
    logger.info("%d stars added", result.added)
    with conn.cursor() as cur:
        cur.execute("SELECT gaia_source_id, star_id FROM stars WHERE gaia_source_id = ANY(%s)", (sorted(used),))
        star_of = dict(cur.fetchall())
    _save_added_aliases(conn, {star_of[g]: [n for n in aliases[g] if n not in existing.get(g, ())]
                               for g in used if g in star_of})

    missing = used - star_of.keys()
    if missing:
        logger.warning("%d stars aren't in the local Gaia mirror; their holdings are left alone", len(missing))
    return attach(conn, [(h, old, star_of[g]) for h, old, g in changes if g in star_of])


def _save_added_aliases(conn: psycopg.Connection, added: dict[int, list[str]]) -> None:
    with conn.cursor() as cur:
        cur.execute(BACKUP_SQL)
        cur.executemany(
            "INSERT INTO reprocess_names_alias_backup (star_id, added_aliases) VALUES (%s, %s) "
            "ON CONFLICT (star_id) DO UPDATE SET added_aliases = "
            "reprocess_names_alias_backup.added_aliases || EXCLUDED.added_aliases",
            sorted(added.items()),
        )
    conn.commit()


def apply_counterparts(conn: psycopg.Connection, positions: dict[str, tuple[float, float]]) -> int:
    """Track the counterparts and attach the names' holdings to them."""
    star_of = track_counterparts(conn, positions)
    added: dict[int, list[str]] = defaultdict(list)
    for name, star_id in star_of.items():
        added[star_id].append(name)
    _save_added_aliases(conn, added)
    changes, counts = find_changes(conn, {n: (n, *positions[n]) for n in star_of})
    logger.info("counterparts tracked for %d names: %s", len(star_of), dict(counts))
    return attach(conn, [(h, old, star_of[name]) for h, old, name in changes])


def attach(conn: psycopg.Connection, todo: list[tuple], method: str = "name_resolved") -> int:
    """todo: (holding id, star_id it has now, star_id to give it[, separation in arcsec])."""
    conn.execute(BACKUP_SQL)
    updated = 0
    for i in range(0, len(todo), UPDATE_CHUNK):
        chunk = todo[i : i + UPDATE_CHUNK]
        with conn.cursor() as cur:
            # One statement: the backup and the update see the same rows, and
            # a row changed by anything else since find_changes is left alone.
            cur.execute(
                """
                WITH new AS (
                    SELECT * FROM unnest(%s::bigint[], %s::bigint[], %s::bigint[], %s::real[])
                        AS t(id, old_star_id, new_star_id, new_theta)
                ), locked AS (
                    SELECT h.id, h.star_id, h.match_method, h.match_status, h.theta_arcsec, new.new_star_id, new.new_theta
                    FROM spectroscopy_holdings h JOIN new ON new.id = h.id
                    WHERE h.star_id IS NOT DISTINCT FROM new.old_star_id
                      AND h.match_method NOT IN ('name_resolved', 'direct_gaia_column', 'manual')
                    ORDER BY h.id FOR UPDATE OF h
                ), saved AS (
                    INSERT INTO reprocess_names_backup
                        (holding_id, old_star_id, match_method, match_status, theta_arcsec, new_star_id)
                    SELECT id, star_id, match_method, match_status, theta_arcsec, new_star_id FROM locked
                    ON CONFLICT (holding_id) DO UPDATE SET new_star_id = EXCLUDED.new_star_id
                )
                UPDATE spectroscopy_holdings h
                SET star_id = l.new_star_id, match_method = %s, match_status = 'matched',
                    theta_arcsec = l.new_theta, updated_at = now()
                FROM locked l WHERE h.id = l.id
                """,
                ([c[0] for c in chunk], [c[1] for c in chunk], [c[2] for c in chunk],
                 [c[3] if len(c) > 3 else None for c in chunk], method),
            )
            updated += cur.rowcount
        conn.commit()
        logger.info("updated %d of %d", updated, len(todo))
        time.sleep(PAUSE_S)
    return updated


def undo(conn: psycopg.Connection) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE spectroscopy_holdings h
            SET star_id = b.old_star_id, match_method = b.match_method, match_status = b.match_status,
                theta_arcsec = b.theta_arcsec, updated_at = now()
            FROM reprocess_names_backup b
            WHERE h.id = b.holding_id AND h.star_id = b.new_star_id AND h.match_status = 'matched'
            """
        )
        restored = cur.rowcount
        cur.execute("UPDATE stars s SET name_aliases = ARRAY(SELECT a FROM unnest(s.name_aliases) a "
                    "WHERE a <> ALL(b.added_aliases)) FROM reprocess_names_alias_backup b "
                    "WHERE s.star_id = b.star_id")
    conn.commit()
    return restored


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("names_csv")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true", help="write the changes (default: report only)")
    mode.add_argument("--undo", action="store_true", help="restore the rows changed by --apply")
    parser.add_argument("--counterparts", action="store_true", help="the CSV is nm,ra,de of CVs/novae with no SIMBAD Gaia id")
    parser.add_argument("--max-changes", type=int, help="with --apply: write nothing if more rows than this would change")
    args = parser.parse_args()

    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.execute("SET max_parallel_workers_per_gather = 0")  # leave morgan's other core alone
        if args.undo:
            logger.info("done: %d rows restored", undo(conn))
            return
        if args.counterparts:
            with open(args.names_csv, newline="") as f:
                positions = {r["nm"]: (float(r["ra"]), float(r["de"])) for r in csv.DictReader(f)}
            if args.apply:
                logger.info("done: %d rows updated", apply_counterparts(conn, positions))
                return
            picked = {pos: pick_counterpart(field_sources(conn, *pos)) for pos in sorted(set(positions.values()))}
            found = {n: (n, *pos) for n, pos in positions.items() if picked[pos] is not None}
            changes, counts = find_changes(conn, found)
            logger.info("%d of %d names (%d of %d positions) have a counterpart; %d holdings: %s", len(found),
                        len(positions), sum(p is not None for p in picked.values()), len(picked), len(changes),
                        dict(counts))
            conn.rollback()
            logger.info("done: report only, nothing written")
            return
        names = load_names(args.names_csv)
        kept = drop_ambiguous(names, _tracked_aliases(conn, {matcher._normalize_name(n) for n in names}))
        logger.info("%d names, %d dropped as ambiguous: %s", len(names), len(names) - len(kept),
                    sorted(names.keys() - kept.keys())[:40])
        changes, counts = find_changes(conn, kept)
        logger.info("%d holdings to change: %s", len(changes), dict(counts))
        if args.apply and args.max_changes is not None and len(changes) > args.max_changes:
            raise SystemExit(f"{len(changes)} changes is over --max-changes {args.max_changes}; nothing written")
        if args.apply:
            logger.info("done: %d rows updated", apply(conn, kept, changes))
        else:
            conn.rollback()
            logger.info("done: report only, nothing written")


if __name__ == "__main__":
    main()
