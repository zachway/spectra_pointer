"""Make Gaia DR4 the astrometry stars are matched with.

For every star with a DR4 id (dr4_match_status 'matched' or 'split') whose
DR4 row is in gaia_dr4_star_astrometry (filled by
scripts.load_gaia_dr4_mirror), copy its current DR3 values into the dr3_*
columns and write DR4 into the columns sync.matcher and the positional
fallback read: ra, dec, ref_epoch, pmra, pmdec (as one set, so position,
epoch and motion always come from the same release), plus parallax and
G/BP/RP (DR4 where DR4 has a value, otherwise the DR3 value is kept).
astrometry_release becomes 'dr4'. See db/migrations/0019_gaia_dr4_astrometry.sql.

Not switched:
  - stars without a DR4 id (no_probable_match, no_counterpart, merged) and
    BSC5 stars: they keep their DR3 / BSC astrometry;
  - a star whose DR4 solution has no proper motion (a 2-parameter
    solution) while its DR3 one does: propagating a DR4 position with zero
    motion would be worse than keeping DR3.

Runs in star_id batches, each its own transaction, so an interruption
leaves a consistent table and a re-run just continues.

--new-stars (weekly): copies DR4 rows for newly assigned stars from
gaia_dr4_source_mirror into gaia_dr4_star_astrometry and switches just
those stars. It does nothing until the full switch has been run once by
hand, so the weekly cron never makes the initial bulk switch.
--undo: puts the DR3 values back for every 'dr4' star.

Usage:
    DATABASE_URL=... python3 -m scripts.switch_stars_to_dr4 --dry-run
    DATABASE_URL=... python3 -m scripts.switch_stars_to_dr4
    DATABASE_URL=... python3 -m scripts.switch_stars_to_dr4 --new-stars
    DATABASE_URL=... python3 -m scripts.switch_stars_to_dr4 --undo
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time

import psycopg

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

BATCH_STARS = 500_000

ELIGIBLE = """
    s.astrometry_release = 'dr3'
    AND s.dr4_match_status IN ('matched', 'split')
    AND (g.pmra IS NOT NULL OR s.pmra IS NULL)
"""

SWITCH_SQL = f"""
UPDATE stars s SET
    dr3_ra = s.ra, dr3_dec = s.dec, dr3_ref_epoch = s.ref_epoch, dr3_pmra = s.pmra, dr3_pmdec = s.pmdec,
    dr3_parallax = s.parallax, dr3_phot_g_mean_mag = s.phot_g_mean_mag,
    dr3_phot_bp_mean_mag = s.phot_bp_mean_mag, dr3_phot_rp_mean_mag = s.phot_rp_mean_mag,
    ra = g.ra, dec = g.dec, ref_epoch = g.ref_epoch, pmra = g.pmra, pmdec = g.pmdec,
    parallax = COALESCE(g.parallax, s.parallax),
    phot_g_mean_mag = COALESCE(g.phot_g_mean_mag, s.phot_g_mean_mag),
    phot_bp_mean_mag = COALESCE(g.phot_bp_mean_mag, s.phot_bp_mean_mag),
    phot_rp_mean_mag = COALESCE(g.phot_rp_mean_mag, s.phot_rp_mean_mag),
    astrometry_release = 'dr4'
FROM gaia_dr4_star_astrometry g
WHERE g.source_id = s.gaia_dr4_source_id
  AND {ELIGIBLE}
  AND s.star_id BETWEEN %(lo)s AND %(hi)s
"""

COUNT_SQL = f"""
SELECT count(*) FROM stars s JOIN gaia_dr4_star_astrometry g ON g.source_id = s.gaia_dr4_source_id
WHERE {ELIGIBLE}
"""

KEPT_DR3_SQL = """
SELECT count(*) FROM stars s JOIN gaia_dr4_star_astrometry g ON g.source_id = s.gaia_dr4_source_id
WHERE s.astrometry_release = 'dr3' AND s.dr4_match_status IN ('matched', 'split')
  AND g.pmra IS NULL AND s.pmra IS NOT NULL
"""

UNDO_SQL = """
UPDATE stars SET
    ra = dr3_ra, dec = dr3_dec, ref_epoch = dr3_ref_epoch, pmra = dr3_pmra, pmdec = dr3_pmdec,
    parallax = dr3_parallax, phot_g_mean_mag = dr3_phot_g_mean_mag,
    phot_bp_mean_mag = dr3_phot_bp_mean_mag, phot_rp_mean_mag = dr3_phot_rp_mean_mag,
    dr3_ra = NULL, dr3_dec = NULL, dr3_ref_epoch = NULL, dr3_pmra = NULL, dr3_pmdec = NULL,
    dr3_parallax = NULL, dr3_phot_g_mean_mag = NULL, dr3_phot_bp_mean_mag = NULL, dr3_phot_rp_mean_mag = NULL,
    astrometry_release = 'dr3'
WHERE astrometry_release = 'dr4' AND dr3_ra IS NOT NULL  -- switched by this script, not DR4-only stars
  AND star_id BETWEEN %(lo)s AND %(hi)s
"""

# Newly assigned stars (weekly): their DR4 rows aren't in
# gaia_dr4_star_astrometry yet. One lookup per id against the mirror's BRIN
# index -- fine for the few hundred a week brings.
NEW_STAR_IDS_SQL = """
SELECT s.gaia_dr4_source_id FROM stars s
WHERE s.astrometry_release = 'dr3' AND s.dr4_match_status IN ('matched', 'split')
  AND NOT EXISTS (SELECT 1 FROM gaia_dr4_star_astrometry g WHERE g.source_id = s.gaia_dr4_source_id)
"""

COPY_ONE_SQL = """
INSERT INTO gaia_dr4_star_astrometry
SELECT source_id, ra, dec, ref_epoch, pmra, pmdec, parallax,
       phot_g_mean_mag, phot_bp_mean_mag, phot_rp_mean_mag, in_gaia_source
FROM gaia_dr4_source_mirror WHERE source_id = %s
ON CONFLICT (source_id) DO NOTHING
"""


def _batches(conn: psycopg.Connection, sql: str) -> int:
    if not conn.autocommit:
        raise ValueError("needs an autocommit connection so each batch commits on its own")
    lo_id, hi_id = conn.execute("SELECT min(star_id), max(star_id) FROM stars").fetchone()
    if lo_id is None:
        return 0
    changed = 0
    t0 = time.time()
    for lo in range(lo_id, hi_id + 1, BATCH_STARS):
        with conn.transaction():
            n = conn.execute(sql, {"lo": lo, "hi": lo + BATCH_STARS - 1}).rowcount
        changed += n
        if n:
            logger.info("star_id %d-%d: %d updated (%d so far, %.0fs)", lo, lo + BATCH_STARS - 1, n, changed,
                        time.time() - t0)
    return changed


SWITCH_IDS_SQL = SWITCH_SQL.replace("AND s.star_id BETWEEN %(lo)s AND %(hi)s", "AND s.gaia_dr4_source_id = ANY(%(ids)s)")


def switch_new_stars(conn: psycopg.Connection) -> int:
    """The weekly step: switch only stars newly given a DR4 id since the
    last run -- the ones whose DR4 rows this call copies from the mirror.
    Does nothing until the full switch (no flags) has been run once by
    hand, so a cron run never makes the initial ~17.5M-star switch."""
    # A star moved from DR3 (dr3_ra kept) -- not merely any 'dr4' star:
    # DR4-only stars are 'dr4' from the start (ingest/dr4.py).
    if conn.execute(
        "SELECT NOT EXISTS (SELECT 1 FROM stars WHERE astrometry_release = 'dr4' AND dr3_ra IS NOT NULL)"
    ).fetchone()[0]:
        logger.info("the full DR4 switch hasn't been run yet; --new-stars does nothing until it has")
        return 0
    ids = [r[0] for r in conn.execute(NEW_STAR_IDS_SQL).fetchall()]
    found = []
    for source_id in ids:
        if conn.execute(COPY_ONE_SQL, (source_id,)).rowcount:
            found.append(source_id)
    logger.info("new stars: %d DR4 id(s) looked up in the mirror, %d found", len(ids), len(found))
    if not found:
        return 0
    with conn.transaction():
        n = conn.execute(SWITCH_IDS_SQL, {"ids": found}).rowcount
    logger.info("new stars: %d switched to DR4", n)
    return n


def switch(conn: psycopg.Connection, new_stars: bool = False, dry_run: bool = False) -> int:
    if new_stars:
        return switch_new_stars(conn)
    eligible = conn.execute(COUNT_SQL).fetchone()[0]
    kept = conn.execute(KEPT_DR3_SQL).fetchone()[0]
    logger.info("%d star(s) to switch to DR4; %d kept on DR3 (DR4 has no proper motion, DR3 does)", eligible, kept)
    if dry_run:
        return eligible
    return _batches(conn, SWITCH_SQL)


def undo(conn: psycopg.Connection) -> int:
    return _batches(conn, UNDO_SQL)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--new-stars", action="store_true", help="also fetch DR4 rows for newly assigned stars (weekly)")
    group.add_argument("--undo", action="store_true", help="put DR3 astrometry back on every 'dr4' star")
    parser.add_argument("--dry-run", action="store_true", help="only report how many stars would switch")
    args = parser.parse_args(argv)
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        if args.undo:
            n = undo(conn)
            logger.info("done: %d star(s) back on DR3", n)
        else:
            n = switch(conn, new_stars=args.new_stars, dry_run=args.dry_run)
            logger.info("done: %d star(s) %s", n, "would switch (dry run)" if args.dry_run else "switched to DR4")
    return 0


if __name__ == "__main__":
    sys.exit(main())
