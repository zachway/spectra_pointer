"""Re-check existing holdings against Gaia DR4 with this project's own matcher
(step 2, part 4 of the DR4 migration -- see docs/gaia_dr4_migration.md).

Since scripts.switch_stars_to_dr4, stars carry DR4 astrometry, so every new
sync matches against DR4. This replays what's already stored. Results go to
dr4_rematch (migration 0022); spectroscopy_holdings only changes through
`apply`.

Subcommands:

  positional   positional_easy_match holdings with a raw position (matched,
               needs_review, skipped): re-run the matcher's tight-radius test
               (per-instrument radius, proper motion propagated to the
               observation epoch) against stars' current (DR4) astrometry.
               Outcome per holding: same | new_match (had no star, now one) |
               changed (a different star) | lost (no star within radius any
               more) | ambiguous (several) | none. Resumable: holdings
               already checked are skipped.

  direct       report-only, per archive: direct_gaia_column holdings' raw
               position vs their star's DR4 position at the observation
               epoch -- the internal check on ESA's DR3->DR4 mapping. Prints
               counts by separation; writes holdings beyond --threshold
               (default 3") as outcome 'disagrees'.

  names        report-only: the same for name_resolved holdings, flagging
               those beyond the matcher's own name sanity radius (600").

  apply        applies only outcome 'new_match' (a positional holding with no
               star gets the single star now within radius), and never to a
               holding with triage votes. --dry-run counts.

  report       counts by population and outcome, then the DR3 validation of
               the fallback's proposals (population 'shitty'): for a
               'changed' holding whose DR4 winner is an untracked source,
               how ESA's dr3_neighbourhood relates that winner to the old
               star's DR3 id -- probable match, neighbour only, or
               unrelated. The DR4 match is made from DR4 data alone; this is
               only a check on it.

The wide-radius fallback's 9.08M no-star holdings are re-run separately:
scripts.shitty_positional_match --no-star-only (it uses the DR4 pool).

Usage (on morgan, in tmux):
    DATABASE_URL=... python3 -m scripts.rematch_dr4 positional
    DATABASE_URL=... python3 -m scripts.rematch_dr4 direct
    DATABASE_URL=... python3 -m scripts.rematch_dr4 names
    DATABASE_URL=... python3 -m scripts.rematch_dr4 report
    DATABASE_URL=... python3 -m scripts.rematch_dr4 apply --dry-run
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections import defaultdict

import astropy_healpix as ah
import numpy as np
import psycopg
from astropy import units as u

from sync import matcher

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# Sky cells for grouping positional holdings: HEALPix level 8, ~14' across.
CELL_LEVEL = 8
_HEALPIX = ah.HEALPix(nside=2 ** CELL_LEVEL, order="nested")
EPOCH_BUCKET_YEARS = 0.1
# Stars' stored epochs: DR4 2017.5 (all_source epochs vary ~2014.7-2019.5),
# DR3 2016.0; padding the candidate query against both ends covers any.
REF_EPOCH_RANGE = (2014.0, 2020.0)
COMMIT_EVERY_ROWS = 20_000

DIRECT_THRESHOLD_ARCSEC = 3.0

POSITIONAL_SQL = """
SELECT h.id, h.archive_code, h.instrument, h.star_id, h.raw_ra, h.raw_dec, h.obs_date
FROM spectroscopy_holdings h
WHERE h.match_method = 'positional_easy_match'
  AND h.raw_ra IS NOT NULL AND h.raw_dec IS NOT NULL AND h.obs_date IS NOT NULL
  AND h.raw_dec BETWEEN -90 AND 90
  AND NOT EXISTS (SELECT 1 FROM dr4_rematch d WHERE d.holding_id = h.id AND d.population = 'positional')
"""

UPSERT_SQL = """
INSERT INTO dr4_rematch (holding_id, population, outcome, old_star_id, new_star_id, n_candidates, sep_arcsec)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (holding_id, population) DO UPDATE SET
    outcome = EXCLUDED.outcome, old_star_id = EXCLUDED.old_star_id, new_star_id = EXCLUDED.new_star_id,
    n_candidates = EXCLUDED.n_candidates, sep_arcsec = EXCLUDED.sep_arcsec, checked_at = now(), applied_at = NULL
"""


def classify(old_star_id: int | None, hits: list[tuple[int, float]]) -> tuple[str, int | None, int, float | None]:
    """(outcome, new star, candidates, separation) for one holding, given the
    stars within its radius as (star_id, separation_arcsec), nearest first."""
    n = len(hits)
    if n == 0:
        return ("lost" if old_star_id is not None else "none"), None, 0, None
    if n > 1:
        return "ambiguous", None, n, hits[0][1]
    star_id, sep = hits[0]
    if star_id == old_star_id:
        return "same", star_id, 1, sep
    return ("new_match" if old_star_id is None else "changed"), star_id, 1, sep


def _sep_arcsec(ra1, dec1, ra2, dec2) -> np.ndarray:
    ra1, dec1, ra2, dec2 = (np.radians(np.asarray(x, dtype=float)) for x in (ra1, dec1, ra2, dec2))
    a = np.sin((dec2 - dec1) / 2) ** 2 + np.cos(dec1) * np.cos(dec2) * np.sin((ra2 - ra1) / 2) ** 2
    return np.degrees(2 * np.arcsin(np.sqrt(np.clip(a, 0, 1)))) * 3600.0


def evaluate_group(conn: psycopg.Connection, recs: list[tuple]) -> list[tuple]:
    """recs: (id, archive_code, instrument, star_id, raw_ra, raw_dec, obs_date)
    from one sky cell and one observation year. Returns dr4_rematch rows."""
    jyears = np.array([matcher._to_jyear(r[6]) for r in recs])
    radii = np.array([matcher._match_radius_arcsec(r[1], r[2]) for r in recs])
    max_years = max(abs(j - e) for j in jyears for e in REF_EPOCH_RANGE)
    pad_deg = (radii.max() + matcher.MAX_PM_ARCSEC_PER_YEAR * max_years) / 3600.0
    pool = matcher._load_candidate_stars(conn, [r[4] for r in recs], [r[5] for r in recs], pad_deg)

    out = []
    if not pool:
        for r in recs:
            outcome, new, n, sep = classify(r[3], [])
            out.append((r[0], "positional", outcome, r[3], new, n, sep))
        return out

    buckets = np.round(jyears / EPOCH_BUCKET_YEARS) * EPOCH_BUCKET_YEARS
    uniq = sorted(set(buckets.tolist()))
    col = {b: i for i, b in enumerate(uniq)}
    ids, pra, pdec = matcher.propagate_many_epochs(pool, uniq)
    ids = np.asarray(ids)
    for i, r in enumerate(recs):
        c = col[buckets[i]]
        seps = _sep_arcsec(r[4], r[5], pra[:, c], pdec[:, c])
        within = np.flatnonzero(seps <= radii[i])
        hits = sorted(((int(ids[j]), float(seps[j])) for j in within), key=lambda h: h[1])
        outcome, new, n, sep = classify(r[3], hits)
        out.append((r[0], "positional", outcome, r[3], new, n, sep))
    return out


def run_positional(conn: psycopg.Connection, limit: int | None = None) -> dict[str, int]:
    with conn.cursor() as cur:
        cur.execute(POSITIONAL_SQL + (f" LIMIT {int(limit)}" if limit else ""))
        recs = cur.fetchall()
    conn.commit()
    logger.info("%d positional holdings to check", len(recs))
    if not recs:
        return {}
    cells = _HEALPIX.lonlat_to_healpix(np.array([r[4] for r in recs]) * u.deg, np.array([r[5] for r in recs]) * u.deg)
    groups: dict[tuple[int, int], list[tuple]] = defaultdict(list)
    for r, cell in zip(recs, cells):
        groups[(int(cell), int(matcher._to_jyear(r[6])))].append(r)

    counts: dict[str, int] = defaultdict(int)
    pending: list[tuple] = []
    t0, done = time.time(), 0
    for n, key in enumerate(sorted(groups), 1):
        rows = evaluate_group(conn, groups[key])
        for row in rows:
            counts[row[2]] += 1
        pending.extend(rows)
        if len(pending) >= COMMIT_EVERY_ROWS or n == len(groups):
            with conn.cursor() as cur:
                cur.executemany(UPSERT_SQL, pending)
            conn.commit()
            done += len(pending)
            pending = []
            logger.info("%d/%d holdings checked (%d/%d groups), %.0fs: %s", done, len(recs), n, len(groups),
                        time.time() - t0, dict(counts))
    return dict(counts)


# --- report-only checks (direct_gaia_column, name_resolved) -------------------

SEPARATION_SQL = """
CREATE TEMP TABLE rematch_seps ON COMMIT DROP AS
SELECT h.id, h.star_id,
       3600 * q3c_dist(h.raw_ra, h.raw_dec,
                       s.ra + COALESCE(s.pmra, 0) / 3.6e6 * e.dt / GREATEST(cos(radians(s.dec)), 1e-6),
                       s.dec + COALESCE(s.pmdec, 0) / 3.6e6 * e.dt) AS sep
FROM spectroscopy_holdings h
JOIN stars s ON s.star_id = h.star_id
CROSS JOIN LATERAL (
    SELECT CASE WHEN h.obs_date IS NULL THEN 0
                ELSE 1970.0 + extract(epoch FROM h.obs_date::timestamp) / 31557600.0 - s.ref_epoch END AS dt
) e
WHERE h.archive_code = %(archive)s AND h.match_method = %(method)s AND h.star_id IS NOT NULL
  AND h.raw_ra IS NOT NULL AND h.raw_dec BETWEEN -90 AND 90
"""


def run_separation_check(conn: psycopg.Connection, population: str, threshold: float,
                         archives: list[str] | None = None) -> list[tuple]:
    """Per archive: (archive, holdings, >1", >3", >10", >threshold written)."""
    method = "direct_gaia_column" if population == "direct" else "name_resolved"
    with conn.cursor() as cur:
        cur.execute("SELECT DISTINCT archive_code FROM spectroscopy_holdings WHERE match_method = %s ORDER BY 1",
                    (method,))
        todo = [r[0] for r in cur.fetchall() if archives is None or r[0] in archives]
    conn.commit()
    summary = []
    for archive in todo:
        t0 = time.time()
        with conn.cursor() as cur:
            cur.execute(SEPARATION_SQL, {"archive": archive, "method": method})
            cur.execute("SELECT count(*), count(*) FILTER (WHERE sep > 1), count(*) FILTER (WHERE sep > 3), "
                        "count(*) FILTER (WHERE sep > 10) FROM rematch_seps")
            total, gt1, gt3, gt10 = cur.fetchone()
            cur.execute(
                "INSERT INTO dr4_rematch (holding_id, population, outcome, old_star_id, sep_arcsec) "
                "SELECT id, %s, 'disagrees', star_id, sep FROM rematch_seps WHERE sep > %s "
                "ON CONFLICT (holding_id, population) DO UPDATE SET sep_arcsec = EXCLUDED.sep_arcsec, "
                "old_star_id = EXCLUDED.old_star_id, checked_at = now()",
                (population, threshold),
            )
            flagged = cur.rowcount
        conn.commit()
        summary.append((archive, total, gt1, gt3, gt10, flagged))
        logger.info("%s %s: %d holdings, >1\": %d, >3\": %d, >10\": %d, flagged (>%g\"): %d [%.0fs]",
                    population, archive, total, gt1, gt3, gt10, threshold, flagged, time.time() - t0)
    return summary


# --- apply / report -----------------------------------------------------------

APPLY_SQL = """
UPDATE spectroscopy_holdings h
SET star_id = d.new_star_id, match_status = 'matched', theta_arcsec = d.sep_arcsec, updated_at = now()
FROM dr4_rematch d
WHERE d.holding_id = h.id AND d.population = 'positional' AND d.outcome = 'new_match' AND d.applied_at IS NULL
  AND h.star_id IS NULL AND h.match_method = 'positional_easy_match'
  AND NOT EXISTS (SELECT 1 FROM skip_classifications c
                  WHERE c.archive_code = h.archive_code AND c.archive_obs_id = h.archive_obs_id)
RETURNING h.id
"""


def apply_new_matches(conn: psycopg.Connection, dry_run: bool = False) -> int:
    with conn.cursor() as cur:
        cur.execute(APPLY_SQL)
        ids = [r[0] for r in cur.fetchall()]
        if ids:
            cur.execute("UPDATE dr4_rematch SET applied_at = now() WHERE population = 'positional' "
                        "AND holding_id = ANY(%s)", (ids,))
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return len(ids)


def report(conn: psycopg.Connection) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute("SELECT population, outcome, count(*), count(applied_at) FROM dr4_rematch "
                    "GROUP BY 1, 2 ORDER BY 1, 3 DESC")
        return cur.fetchall()


SHITTY_DR3_VALIDATION_SQL = """
SELECT relation, count(*) FROM (
    SELECT d.holding_id,
           CASE WHEN bool_or(n.probable_match) THEN 'dr3 probable match'
                WHEN count(n.dr3_source_id) > 0 THEN 'dr3 neighbour, not probable'
                ELSE 'unrelated to old star' END AS relation
    FROM dr4_rematch d
    JOIN stars s ON s.star_id = d.old_star_id
    LEFT JOIN gaia_dr3_dr4_neighbourhood n
           ON n.dr3_source_id = s.gaia_source_id AND n.dr4_source_id = d.new_dr4_source_id
    WHERE d.population = 'shitty' AND d.outcome = 'changed' AND d.new_dr4_source_id IS NOT NULL
    GROUP BY d.holding_id
) x GROUP BY 1 ORDER BY 2 DESC
"""


def shitty_dr3_validation(conn: psycopg.Connection) -> list[tuple]:
    """(relation, holdings): see the module docstring's `report`."""
    with conn.cursor() as cur:
        cur.execute(SHITTY_DR3_VALIDATION_SQL)
        return cur.fetchall()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("positional")
    p.add_argument("--limit", type=int, default=None, help="check at most this many holdings (a trial)")
    for name in ("direct", "names"):
        p = sub.add_parser(name)
        p.add_argument("--only", nargs="+", metavar="ARCHIVE_CODE")
        p.add_argument("--threshold", type=float,
                       default=DIRECT_THRESHOLD_ARCSEC if name == "direct" else matcher.NAME_MATCH_SANITY_RADIUS_ARCSEC)
    p = sub.add_parser("apply")
    p.add_argument("--dry-run", action="store_true")
    sub.add_parser("report")
    args = parser.parse_args(argv)

    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        if args.cmd == "positional":
            logger.info("done: %s", run_positional(conn, args.limit))
        elif args.cmd in ("direct", "names"):
            pop = "direct" if args.cmd == "direct" else "name"
            rows = run_separation_check(conn, pop, args.threshold, args.only)
            # No backslashes inside f-string braces: morgan runs Python 3.9.
            print("{:24s} {:>11s} {:>9s} {:>9s} {:>9s} {:>9s}".format(
                "archive", "holdings", '>1"', '>3"', '>10"', "flagged"))
            for r in rows:
                print(f"{r[0]:24s} {r[1]:>11,} {r[2]:>9,} {r[3]:>9,} {r[4]:>9,} {r[5]:>9,}")
        elif args.cmd == "apply":
            n = apply_new_matches(conn, args.dry_run)
            logger.info("%d holding(s) %s", n, "would be matched (dry run)" if args.dry_run else "matched")
        else:
            for pop, outcome, n, applied in report(conn):
                print(f"{pop:12s} {outcome:12s} {n:>12,} {applied:>12,} applied")
            validation = shitty_dr3_validation(conn)
            if validation:
                print("\nshitty 'changed' to an untracked DR4 source, vs the old star's DR3 id:")
                for relation, n in validation:
                    print(f"  {relation:30s} {n:>12,}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
