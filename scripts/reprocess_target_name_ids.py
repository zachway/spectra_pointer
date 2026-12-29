"""One-off: attach holdings whose target name contains a Gaia source_id
("feh_TARG4144158418573343744") to that star (rules: sync.target_ids).

New syncs do this themselves; this applies it to rows already in
spectroscopy_holdings. Holdings come from an exported
spectroscopy_holdings.parquet, so prod Postgres isn't scanned; their current
star and match method are then read by id. Left alone: rows matched by name,
by the archive's own Gaia id or by hand, and rows with triage votes.

Re-runnable, and worth re-running with the same parquet while
scripts.shitty_positional_match is going: that job writes back rows it loaded
up to a day earlier, which can undo some of these matches.

Without --apply it only reports, including how many ids exist in DR3 and DR4.
--apply adds missing stars from the local DR3 mirror (no Gaia archive
queries) and DR4-only ones from the DR4 mirror, then writes through
scripts.reprocess_resolved_names.attach: old values go in
reprocess_names_backup, and --undo of that script restores them. Ids in
neither release (old DR2 ids) are listed in --unknown-csv, for SIMBAD.

Usage:
    python3 -m scripts.reprocess_target_name_ids holdings.parquet
        [--unknown-csv FILE] [--apply [--max-changes N]]
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
from collections import Counter, defaultdict

import duckdb
import numpy as np
import psycopg

from ingest.add_star import add_stars_batch
from ingest.dr4 import Dr3CounterpartLookup, register_dr4_sources
from scripts.reprocess_resolved_names import attach
from sync import target_ids

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

MIRROR_CHUNK = 1000
HOLDING_CHUNK = 5000


def load_candidates(parquet: str, voted: set[tuple[str, str]] = frozenset()) -> list[tuple]:
    """[(holding id, star_id, archive, instrument, TargetId)] for every
    holding with a usable id that could be re-matched. voted: (archive_code,
    archive_obs_id) of the holdings with triage votes, which are left out."""
    con = duckdb.connect()
    con.execute("SET threads = 1")
    con.execute("SET memory_limit = '2GB'")
    rows = con.execute(
        "SELECT id, star_id, archive_code, instrument, raw_target_name, raw_ra, raw_dec, archive_obs_id "
        "FROM read_parquet(?) "
        "WHERE match_method NOT IN ('name_resolved', 'direct_gaia_column', 'manual') "
        "AND regexp_matches(raw_target_name, ?)", [parquet, target_ids.ID_REGEX]).fetchall()
    parsed = [(r, t) for r in rows
              if (r[2], r[7]) not in voted and (t := target_ids.parse(r[4])) is not None]
    if not parsed:
        return []
    nan = float("nan")
    ra = np.array([nan if r[5] is None else r[5] for r, _ in parsed])
    dec = np.array([nan if r[6] is None or not -90 <= r[6] <= 90 else r[6] for r, _ in parsed])
    sep = target_ids.separation_arcsec([t.source_id for _, t in parsed], ra, dec)
    ok = np.where(np.isnan(sep), [t.labelled for _, t in parsed], sep <= target_ids.POSITION_LIMIT_ARCSEC)
    return [(r[0], r[1], r[2], r[3], t) for (r, t), keep in zip(parsed, ok) if keep]


def refresh(conn: psycopg.Connection, rows: list[tuple]) -> list[tuple]:
    """rows with the star each holding has now, minus any no longer eligible."""
    now = {}
    ids = sorted(r[0] for r in rows)
    for i in range(0, len(ids), HOLDING_CHUNK):
        now.update(conn.execute(
            "SELECT id, star_id FROM spectroscopy_holdings WHERE id = ANY(%s) "
            "AND match_method NOT IN ('name_resolved', 'direct_gaia_column', 'manual')",
            (ids[i : i + HOLDING_CHUNK],)).fetchall())
    return [(r[0], now[r[0]], *r[2:]) for r in rows if r[0] in now]


def _in_mirror(conn: psycopg.Connection, table: str, ids: set[int]) -> set[int]:
    ordered, found = sorted(ids), set()
    for i in range(0, len(ordered), MIRROR_CHUNK):
        found.update(r[0] for r in conn.execute(
            f"SELECT source_id FROM {table} WHERE source_id = ANY(%s)", (ordered[i : i + MIRROR_CHUNK],)))
    return found


def classify(conn: psycopg.Connection, targets: set) -> tuple[dict, set, set, set]:
    """(tracked TargetId -> star_id, untracked in DR3, untracked in DR4 only, unknown)."""
    tracked = target_ids.tracked_stars(conn, targets)
    left = targets - tracked.keys()
    in_dr3 = _in_mirror(conn, "gaia_source_lite_mirror", {t.source_id for t in left if t.release != 4})
    dr3 = {t for t in left if t.release != 4 and t.source_id in in_dr3}
    left -= dr3
    in_dr4 = _in_mirror(conn, "gaia_dr4_source_mirror", {t.source_id for t in left if t.release != 2})
    dr4 = {t for t in left if t.release != 2 and t.source_id in in_dr4}
    return tracked, dr3, dr4, left - dr4


def report(rows: list[tuple], tracked: dict, dr3: set, dr4: set) -> None:
    kind = lambda t: "tracked" if t in tracked else "new, DR3" if t in dr3 else "new, DR4 only" if t in dr4 else "unknown id"
    ids, outcome, by_archive = defaultdict(set), Counter(), defaultdict(Counter)
    for _, star_id, archive, instrument, t in rows:
        ids[kind(t)].add(t.source_id)
        what = ("left alone: id unknown" if kind(t) == "unknown id" else "attach" if star_id is None
                else "confirm same star" if tracked.get(t) == star_id else "move from another star")
        outcome[what] += 1
        by_archive[archive, instrument][what] += 1
    logger.info("ids: %s", {k: len(v) for k, v in sorted(ids.items())})
    logger.info("holdings: %s", dict(outcome))
    for (archive, instrument), counts in sorted(by_archive.items(), key=lambda kv: -sum(kv[1].values()))[:40]:
        logger.info("  %s / %s: %s", archive, instrument, dict(counts))


def track_missing(conn: psycopg.Connection, dr3: set, dr4: set) -> None:
    result = add_stars_batch(conn, [t.source_id for t in dr3], offline=True)
    registered = register_dr4_sources(conn, [t.source_id for t in dr4], Dr3CounterpartLookup())
    conn.commit()
    logger.info("%d stars added by DR3 id, %d of %d DR4 ids registered", result.added, len(registered), len(dr4))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("parquet")
    parser.add_argument("--unknown-csv", help="write ids found in neither DR3 nor DR4 here")
    parser.add_argument("--apply", action="store_true", help="write the matches (default: report only)")
    parser.add_argument("--max-changes", type=int, help="with --apply: write nothing if more rows than this would change")
    args = parser.parse_args()

    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.execute("SET max_parallel_workers_per_gather = 0")  # leave morgan's other core alone
        if not args.apply:
            conn.execute("SET default_transaction_read_only = on")
            conn.commit()
        voted = set(conn.execute("SELECT archive_code, archive_obs_id FROM skip_classifications").fetchall())
        rows = refresh(conn, load_candidates(args.parquet, voted))
        targets = {r[4] for r in rows}
        logger.info("%d holdings with a usable id, %d ids", len(rows), len({t.source_id for t in targets}))
        tracked, dr3, dr4, unknown = classify(conn, targets)
        report(rows, tracked, dr3, dr4)
        if args.unknown_csv:
            with open(args.unknown_csv, "w", newline="") as f:
                csv.writer(f).writerows([("source_id", "release"), *sorted((t.source_id, t.release or "") for t in unknown)])
        todo = sum(r[4] not in unknown for r in rows)
        if not args.apply:
            logger.info("done: report only, nothing written (%d would change)", todo)
            return
        if args.max_changes is not None and todo > args.max_changes:
            raise SystemExit(f"{todo} changes is over --max-changes {args.max_changes}; nothing written")
        track_missing(conn, dr3, dr4)
        star_of = target_ids.tracked_stars(conn, targets)
        logger.info("done: %d rows updated", attach(conn, [(r[0], r[1], star_of[r[4]]) for r in rows if r[4] in star_of]))


if __name__ == "__main__":
    main()
