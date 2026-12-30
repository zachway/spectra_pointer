"""Re-check positional matches of spectra whose recorded position can be
corrected for a measured pointing offset (sync/pointing_offsets.py).

The positional fallback corrects new spectra itself; this does the ones it
handled before, including ESO FEROS spectra the old 100" radius marked
'matched'. Not touched: matches by name, archive id or hand, tight (1")
positional matches, and holdings with triage votes.

Two steps, so the slow one can be stopped, resumed and reviewed:

  decide  read-only. For each corrected position, applies the fallback's own
          rule (positional_fallback.pick_best_candidate) to the Gaia DR4
          mirror, and appends the answer to DECISIONS (JSON lines). Positions
          already in the file are skipped. Ends with a report.
  apply   writes the decisions in one pass, old values saved first in
          pointing_rematch_backup. --undo restores them. What it does:
            a winner      attached, 'needs_review' like any fallback match
            no winner     detached if its star is over 60" from the corrected
                          position; otherwise kept, as 'needs_review'
          Safe to repeat, and worth repeating while
          scripts.shitty_positional_match runs: it writes back rows it loaded
          up to a day earlier.

Usage:
    python3 -m scripts.rematch_pointing_offsets decide DECISIONS --export DIR
        [--only KEY ...] [--since YYYY-MM-DD] [--limit N]
    python3 -m scripts.rematch_pointing_offsets apply DECISIONS [--max-changes N]
    python3 -m scripts.rematch_pointing_offsets apply DECISIONS --undo
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import time
from collections import Counter, defaultdict

import astropy_healpix as ah
import duckdb
import numpy as np
import psycopg
from astropy import units as u

from ingest.dr4 import Dr3CounterpartLookup, register_dr4_sources
from sync import pointing_offsets as po
from sync.positional_fallback import CEILING_PENDING_ARCHIVES, SHITTY_MATCH_RADIUS_ARCSEC, Candidate, pick_best_candidate

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

RADIUS = SHITTY_MATCH_RADIUS_ARCSEC
# A star with 1"/yr of proper motion, 35 years from Gaia, is still in reach.
CONE_ARCSEC = RADIUS + 35.0
UPDATE_CHUNK = 5000
PAUSE_S = 3  # morgan has 2 cores, shared with the syncs and exports

_HEALPIX_12 = ah.HEALPix(nside=4096, order="nested")
# Gaia is read one patch (3.4' across) at a time and reused for every position
# in it: most positions are repeat visits, and a query costs ~0.3 s whatever
# its size.
_PATCH = ah.HEALPix(nside=1024, order="nested")
_PATCH_REACH_ARCSEC = 180.0  # centre to corner is under 2.9'

HOLDINGS_SQL = """
SELECT id, archive_code, instrument, obs_date, raw_ra, raw_dec, star_id
FROM read_parquet(?)
WHERE match_method IN ('positional_easy_match', 'shitty_positional_match')
  AND NOT (match_method = 'positional_easy_match' AND match_status = 'matched' AND coalesce(theta_arcsec, 0) <= 1)
  AND raw_ra IS NOT NULL AND raw_dec BETWEEN -90 AND 90 AND obs_date IS NOT NULL
"""

BACKUP_SQL = """
CREATE TABLE IF NOT EXISTS pointing_rematch_backup (
    holding_id    BIGINT PRIMARY KEY,
    old_star_id   BIGINT,
    match_method  TEXT NOT NULL,
    match_status  TEXT NOT NULL,
    theta_arcsec  REAL,
    new_star_id   BIGINT,
    saved_at      TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""


def separation(ra: float, dec: float, year: float, star):
    """star: (ra, dec, pmra, pmdec, ref_epoch), numbers or arrays. Arcsec at
    the given year."""
    sra, sdec, pmra, pmdec, epoch = star
    dt = year - (2016.0 if epoch is None else epoch)
    dy = (sdec - dec) * 3600 + (0.0 if pmdec is None else pmdec) * dt / 1000
    dx = ((sra - ra + 540) % 360 - 180) * math.cos(math.radians(dec)) * 3600 + (0.0 if pmra is None else pmra) * dt / 1000
    return np.hypot(dx, dy)


def group_holdings(rows, model: po.OffsetModel, only=None, since=None, voted=frozenset()) -> dict[tuple, dict]:
    """Holdings with a usable offset, grouped so one pointing is decided once:
    (archive, corrected ra, dec to ~1", year to 0.1) -> its holdings."""
    groups: dict[tuple, dict] = {}
    for hid, archive, instrument, day, ra, dec, star_id in rows:
        if hid in voted or archive in CEILING_PENDING_ARCHIVES or (since and day < since):
            continue
        if only and po.instrument_key(archive, instrument) not in only:
            continue
        corrected = model.corrected(archive, instrument, day, ra, dec)
        if corrected is None:
            continue
        year = round(day.year + (day.timetuple().tm_yday - 1) / 365.25, 1)
        key = (archive, round(corrected[0], 4) % 360, round(corrected[1], 4), year)
        group = groups.setdefault(key, {"instrument": instrument or "", "holdings": []})
        group["holdings"].append((hid, star_id))
    return groups


def patch_of(ra, dec):
    return _PATCH.lonlat_to_healpix(ra * u.deg, dec * u.deg)


def patch_pool(conn: psycopg.Connection, patch: int) -> dict[str, np.ndarray]:
    """Gaia DR4 sources within CONE_ARCSEC of anywhere in the patch."""
    lon, lat = _PATCH.healpix_to_lonlat(patch)
    pixels = sorted(int(p) for p in _HEALPIX_12.cone_search_lonlat(
        lon, lat, (CONE_ARCSEC + _PATCH_REACH_ARCSEC) * u.arcsec))
    # Neighbouring pixels are consecutive source_id ranges: join them.
    runs = [[pixels[0], pixels[0]]]
    for p in pixels[1:]:
        if p == runs[-1][1] + 1:
            runs[-1][1] = p
        else:
            runs.append([p, p])
    ranges = " OR ".join(f"source_id BETWEEN {lo << 35} AND {((hi + 1) << 35) - 1}" for lo, hi in runs)
    rows = conn.execute(
        "SELECT source_id, phot_g_mean_mag, ra, dec, coalesce(pmra, 0), coalesce(pmdec, 0), ref_epoch "
        f"FROM gaia_dr4_source_mirror WHERE in_gaia_source AND ({ranges})").fetchall()
    return {"ids": np.array([row[0] for row in rows], dtype=np.int64),
            "mags": np.array([np.nan if row[1] is None else row[1] for row in rows], dtype=float),
            "stars": np.array([row[2:] for row in rows], dtype=float).reshape(-1, 5)}


def decide(archive: str, ra: float, dec: float, year: float, pool: dict[str, np.ndarray], bsc: list[tuple]):
    """(DR4 id or None, star_id or None, separation or None, reason)."""
    sep = separation(ra, dec, year, pool["stars"].T)
    candidates = [Candidate(None, None, "gaia_untracked", float(sep[i]),
                            None if np.isnan(pool["mags"][i]) else float(pool["mags"][i]), int(pool["ids"][i]))
                  for i in np.flatnonzero(sep <= RADIUS)]
    for star_id, *star in bsc:
        if abs(star[1] - dec) < 0.2:
            bsc_sep = float(separation(ra, dec, year, star))
            if bsc_sep <= RADIUS:
                candidates.append(Candidate(star_id, None, "bsc5", bsc_sep, None))
    winner, reason = pick_best_candidate(archive, candidates)
    if winner is None:
        return None, None, None, reason
    return winner.gaia_dr4_source_id, winner.star_id, round(winner.separation_arcsec, 2), reason


def run_decide(conn: psycopg.Connection, path: str, groups: dict[tuple, dict], limit: int | None = None) -> None:
    done = set()
    if os.path.exists(path):
        with open(path) as f:
            done = {tuple(json.loads(line)["key"]) for line in f if line.endswith("\n")}
    bsc = conn.execute("SELECT star_id, ra, dec, pmra, pmdec, ref_epoch FROM stars WHERE source_catalog = 'bsc5'").fetchall()
    # Sky order, so neighbouring fields are read from cache.
    todo = [k for k in groups if k not in done]
    if todo:
        patches = patch_of(np.array([k[1] for k in todo]), np.array([k[2] for k in todo])).tolist()
        todo = sorted(zip(patches, todo))[:limit]
    logger.info("%d positions, %d decided earlier, %d to do", len(groups), len(groups.keys() & done), len(todo))
    start = time.monotonic()
    patch, pool = None, None
    with open(path, "a") as f:
        for i, (key_patch, key) in enumerate(todo, 1):
            if key_patch != patch:
                patch, pool = key_patch, patch_pool(conn, key_patch)
            dr4_id, star_id, sep, reason = decide(*key, pool, bsc)
            f.write(json.dumps({"key": key, "instrument": groups[key]["instrument"], "dr4": dr4_id, "star": star_id,
                                "sep": sep, "reason": reason, "holdings": groups[key]["holdings"]}) + "\n")
            if i % 1000 == 0:
                f.flush()
                logger.info("%d of %d decided, %.2f s each", i, len(todo), (time.monotonic() - start) / i)


def load_decisions(path: str) -> list[dict]:
    with open(path) as f:
        return [json.loads(line) for line in f if line.endswith("\n")]


def _chunks(values, size=UPDATE_CHUNK):
    values = sorted(values)
    return (values[i : i + size] for i in range(0, len(values), size))


def plan(conn: psycopg.Connection, decisions: list[dict], star_of_dr4: dict[int, int]) -> tuple[list[tuple], Counter, dict]:
    """([(holding id, old star, new star, separation)], counts, counts by
    instrument). Uses the star each holding has now."""
    current = {}
    for chunk in _chunks(h[0] for d in decisions for h in d["holdings"]):
        current.update((r[0], r[1:]) for r in conn.execute(
            "SELECT id, star_id, match_method, match_status, theta_arcsec FROM spectroscopy_holdings WHERE id = ANY(%s) "
            "AND match_method IN ('positional_easy_match', 'shitty_positional_match')", (chunk,)))
    stars, dr4_of = {}, {}
    for chunk in _chunks({c[0] for c in current.values() if c[0] is not None}):
        for star_id, dr4_id, dr3_id, *star in conn.execute(
                "SELECT star_id, gaia_dr4_source_id, gaia_source_id, ra, dec, pmra, pmdec, ref_epoch FROM stars "
                "WHERE star_id = ANY(%s)", (chunk,)):
            stars[star_id], dr4_of[star_id] = star, dr4_id or dr3_id
    changes, counts, by_instrument = [], Counter(), defaultdict(Counter)
    for d in decisions:
        _, ra, dec, year = d["key"]
        won = d["dr4"] is not None or d["star"] is not None
        new = d["star"] if d["star"] is not None else star_of_dr4.get(d["dr4"])
        for hid, _ in d["holdings"]:
            if hid not in current:
                counts["left alone: matched since"] += 1
                continue
            old, method, status, theta = current[hid]
            if won and new is None and old is not None and dr4_of[old] == d["dr4"]:
                target, what = old, "same star"  # its DR4 id isn't filled in yet
            elif won:
                target = new
                what = "same star" if new is not None and new == old else "attach" if old is None else "move"
            elif old is None:
                target, what = None, "still no star"
            elif separation(ra, dec, year, stars[old]) > RADIUS:
                target, what = None, "detach"
            else:
                target, what = old, "keep, no clear winner"
            counts[what] += 1
            by_instrument[po.instrument_key(d["key"][0], d["instrument"])][what] += 1
            sep = d["sep"] if won else theta if target is not None else None
            if target == old and (method, status) == ("shitty_positional_match", "needs_review") and (
                    not won or (theta is not None and abs(theta - sep) < 0.02)):
                continue  # already so: a re-apply only writes what changed
            changes.append((hid, old, target, sep))
    return changes, counts, by_instrument


def tracked_by_dr4(conn: psycopg.Connection, decisions: list[dict]) -> dict[int, int]:
    out = {}
    for chunk in _chunks({d["dr4"] for d in decisions if d["dr4"] is not None}):
        out.update(conn.execute("SELECT gaia_dr4_source_id, star_id FROM stars WHERE gaia_dr4_source_id = ANY(%s)", (chunk,)).fetchall())
    return out


def report(counts: Counter, by_instrument: dict) -> None:
    logger.info("holdings: %s", dict(counts))
    for key, c in sorted(by_instrument.items(), key=lambda kv: -sum(kv[1].values())):
        logger.info("  %s: %s", key, dict(c))


def write(conn: psycopg.Connection, changes: list[tuple]) -> int:
    conn.execute(BACKUP_SQL)
    conn.commit()
    updated = 0
    for i in range(0, len(changes), UPDATE_CHUNK):
        chunk = changes[i : i + UPDATE_CHUNK]
        cur = conn.execute(
            """
            WITH new AS (
                SELECT * FROM unnest(%s::bigint[], %s::bigint[], %s::bigint[], %s::real[]) AS t(id, old_star, new_star, sep)
            ), locked AS (
                SELECT h.id, h.star_id, h.match_method, h.match_status, h.theta_arcsec, new.new_star, new.sep
                FROM spectroscopy_holdings h JOIN new ON new.id = h.id
                WHERE h.star_id IS NOT DISTINCT FROM new.old_star
                  AND h.match_method IN ('positional_easy_match', 'shitty_positional_match')
                ORDER BY h.id FOR UPDATE OF h
            ), saved AS (
                INSERT INTO pointing_rematch_backup
                    (holding_id, old_star_id, match_method, match_status, theta_arcsec, new_star_id)
                SELECT id, star_id, match_method, match_status, theta_arcsec, new_star FROM locked
                ON CONFLICT (holding_id) DO UPDATE SET new_star_id = EXCLUDED.new_star_id
            )
            UPDATE spectroscopy_holdings h
            SET star_id = l.new_star, match_method = 'shitty_positional_match', match_status = 'needs_review',
                theta_arcsec = l.sep, updated_at = now()
            FROM locked l WHERE h.id = l.id
            """, [list(column) for column in zip(*chunk)])
        updated += cur.rowcount
        conn.commit()
        logger.info("updated %d of %d", updated, len(changes))
        time.sleep(PAUSE_S)
    return updated


def undo(conn: psycopg.Connection) -> int:
    cur = conn.execute(
        """
        UPDATE spectroscopy_holdings h
        SET star_id = b.old_star_id, match_method = b.match_method, match_status = b.match_status,
            theta_arcsec = b.theta_arcsec, updated_at = now()
        FROM pointing_rematch_backup b
        WHERE h.id = b.holding_id AND h.star_id IS NOT DISTINCT FROM b.new_star_id
          AND h.match_method = 'shitty_positional_match'
        """)
    conn.commit()
    return cur.rowcount


def main() -> None:
    from datetime import date

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=["decide", "apply"])
    parser.add_argument("decisions")
    parser.add_argument("--export", help="decide: folder with spectroscopy_holdings.parquet")
    parser.add_argument("--only", nargs="+", metavar="KEY", help="decide: only these, e.g. eso/FEROS (covers eso_raw)")
    parser.add_argument("--since", type=date.fromisoformat, help="decide: only spectra taken from this date on")
    parser.add_argument("--limit", type=int, help="decide: stop after this many positions")
    parser.add_argument("--max-changes", type=int, help="apply: write nothing if more rows than this would change")
    parser.add_argument("--undo", action="store_true", help="apply: restore the saved values instead")
    args = parser.parse_args()
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.execute("SET max_parallel_workers_per_gather = 0")  # leave morgan's other core alone
        conn.commit()
        if args.step == "decide":
            if not args.export:
                parser.error("decide needs --export")
            conn.read_only = True
            con = duckdb.connect()
            con.execute("SET threads = 1")
            con.execute("SET memory_limit = '2GB'")
            voted = {tuple(r) for r in conn.execute("SELECT archive_code, archive_obs_id FROM skip_classifications")}
            parquet = os.path.join(args.export, "spectroscopy_holdings.parquet")
            votes = con.execute("SELECT id, archive_code, archive_obs_id FROM read_parquet(?) WHERE archive_obs_id IN "
                                "(SELECT unnest(?::TEXT[]))", [parquet, sorted({v[1] for v in voted})]).fetchall()
            cursor = con.execute(HOLDINGS_SQL, [parquet])
            groups = group_holdings(iter(cursor.fetchone, None), po.load(conn), args.only and set(args.only), args.since,
                                    {i for i, *key in votes if tuple(key) in voted})
            conn.commit()
            run_decide(conn, args.decisions, groups, args.limit)
            decisions = load_decisions(args.decisions)
            _, counts, by_instrument = plan(conn, decisions, tracked_by_dr4(conn, decisions))
            report(counts, by_instrument)
            logger.info("done: nothing written to the database")
            return
        if args.undo:
            logger.info("done: %d rows restored", undo(conn))
            return
        decisions = load_decisions(args.decisions)
        known = tracked_by_dr4(conn, decisions)
        changes, counts, by_instrument = plan(conn, decisions, known)
        report(counts, by_instrument)
        if args.max_changes is not None and len(changes) > args.max_changes:
            raise SystemExit(f"{len(changes)} changes is over --max-changes {args.max_changes}; nothing written")
        missing = {d["dr4"] for d in decisions if d["dr4"] is not None} - known.keys()
        registered, lookup = {}, Dr3CounterpartLookup()
        for chunk in _chunks(missing, 500):
            registered.update(register_dr4_sources(conn, chunk, lookup))
            conn.commit()
        logger.info("%d of %d untracked DR4 stars registered", len(registered), len(missing))
        usable = [d for d in decisions if d["dr4"] is None or d["dr4"] in known or d["dr4"] in registered]
        changes, _, _ = plan(conn, usable, {**known, **registered})
        logger.info("done: %d rows updated", write(conn, changes))


if __name__ == "__main__":
    main()
