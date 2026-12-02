"""Pick one Gaia DR4 source_id per tracked star from ESA's DR3 -> DR4
neighbourhood rows (gaia_dr3_dr4_neighbourhood, loaded by
scripts.load_dr3_neighbourhood), and record how it was chosen on stars.

Step 1 of the DR4 migration -- see db/migrations/0018_gaia_dr4_mapping.sql
for what each dr4_match_status means. This takes ESA's cross-match as
given; step 2 (a later PR) re-matches holdings against DR4 positions and
is where disagreements with it show up.

Rules, per star with a DR3 gaia_source_id:
  - candidates are its neighbourhood rows flagged probable_match;
  - best candidate: smallest |magnitude_difference|, then smallest
    angular_distance (for a DR3 blend that DR4 splits, the component
    closest in brightness to the DR3 source is the primary);
  - one probable candidate -> 'matched'; several -> 'split' (best assigned);
    rows but none probable -> 'no_probable_match'; no rows -> 'no_counterpart';
  - two stars picking the same DR4 source (a DR3 pair DR4 treats as one):
    a star that already holds it keeps it, otherwise the better-matching
    star gets it (same ordering), the others become 'merged' with
    dr4_merged_into_star_id pointing at it.

'no_counterpart' (no neighbourhood row at all): the TAP loader marks those
itself, per chunk, since it knows which ids it asked about. After a bulk-
file load, pass --complete once every file is in to mark them here --
without it, a star with no rows is left alone, since its rows may just not
be loaded yet.

By default only stars not yet checked (dr4_checked_at IS NULL) are
assigned, so it can be re-run after each load (e.g. for stars added since).
--redo recomputes every star that has neighbourhood rows.

Usage:
    DATABASE_URL=... python3 -m scripts.assign_gaia_dr4_ids --dry-run
    DATABASE_URL=... python3 -m scripts.assign_gaia_dr4_ids
"""

from __future__ import annotations

import argparse
import logging
import os
import sys

import psycopg

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# Stars to assign this run: those with neighbourhood rows, plus (with
# --complete) those without, which then have no counterpart. A star with no
# rows otherwise is either not loaded yet or was already marked
# 'no_counterpart' by the TAP loader -- left alone either way.
TARGETS_SQL = """
CREATE TEMP TABLE dr4_targets ON COMMIT DROP AS
SELECT s.star_id, s.gaia_source_id AS dr3_source_id,
       EXISTS (SELECT 1 FROM gaia_dr3_dr4_neighbourhood n WHERE n.dr3_source_id = s.gaia_source_id) AS has_rows
FROM stars s
WHERE s.gaia_source_id IS NOT NULL
  AND (%(redo)s OR s.dr4_checked_at IS NULL)
"""

DROP_UNASSIGNABLE_SQL = "DELETE FROM dr4_targets WHERE NOT has_rows AND NOT %(complete)s"

# Per target: probable-candidate count, any-row flag, and its best probable
# candidate.
PICKS_SQL = """
CREATE TEMP TABLE dr4_picks ON COMMIT DROP AS
WITH ranked AS (
    SELECT t.star_id, n.dr4_source_id, n.angular_distance, n.magnitude_difference,
           count(*) OVER (PARTITION BY t.star_id) AS n_probable,
           row_number() OVER (
               PARTITION BY t.star_id
               ORDER BY abs(n.magnitude_difference) NULLS LAST, n.angular_distance NULLS LAST, n.dr4_source_id
           ) AS rnk
    FROM dr4_targets t
    JOIN gaia_dr3_dr4_neighbourhood n ON n.dr3_source_id = t.dr3_source_id AND n.probable_match
)
SELECT t.star_id, t.has_rows, r.dr4_source_id, r.angular_distance, r.magnitude_difference,
       COALESCE(r.n_probable, 0) AS n_probable
FROM dr4_targets t
LEFT JOIN ranked r ON r.star_id = t.star_id AND r.rnk = 1
"""

# Who gets each picked DR4 source: an existing holder outside this run
# first, then the better match among this run's claimants.
WINNERS_SQL = """
CREATE TEMP TABLE dr4_winners ON COMMIT DROP AS
SELECT DISTINCT ON (dr4_source_id) dr4_source_id, star_id AS winner_star_id
FROM (
    SELECT s.gaia_dr4_source_id AS dr4_source_id, s.star_id, 0 AS priority,
           NULL::real AS dmag, NULL::real AS dist
    FROM stars s
    WHERE s.gaia_dr4_source_id IN (SELECT dr4_source_id FROM dr4_picks WHERE dr4_source_id IS NOT NULL)
      AND s.star_id NOT IN (SELECT star_id FROM dr4_targets)
    UNION ALL
    SELECT dr4_source_id, star_id, 1, abs(magnitude_difference), angular_distance
    FROM dr4_picks
    WHERE dr4_source_id IS NOT NULL
) c
ORDER BY dr4_source_id, priority, dmag NULLS LAST, dist NULLS LAST, star_id
"""

CLEAR_SQL = """
UPDATE stars SET gaia_dr4_source_id = NULL, dr4_match_status = NULL, dr4_angular_distance = NULL,
                 dr4_magnitude_difference = NULL, dr4_n_probable = NULL,
                 dr4_merged_into_star_id = NULL, dr4_checked_at = NULL
WHERE star_id IN (SELECT star_id FROM dr4_targets)
"""

UPDATE_SQL = """
UPDATE stars s SET
    gaia_dr4_source_id = CASE WHEN w.winner_star_id = p.star_id THEN p.dr4_source_id END,
    dr4_match_status = CASE
        WHEN p.dr4_source_id IS NULL AND p.has_rows THEN 'no_probable_match'
        WHEN p.dr4_source_id IS NULL THEN 'no_counterpart'
        WHEN w.winner_star_id <> p.star_id THEN 'merged'
        WHEN p.n_probable > 1 THEN 'split'
        ELSE 'matched'
    END,
    dr4_angular_distance = p.angular_distance,
    dr4_magnitude_difference = p.magnitude_difference,
    dr4_n_probable = p.n_probable,
    dr4_merged_into_star_id = CASE WHEN w.winner_star_id <> p.star_id THEN w.winner_star_id END,
    dr4_checked_at = now()
FROM dr4_picks p
LEFT JOIN dr4_winners w ON w.dr4_source_id = p.dr4_source_id
WHERE s.star_id = p.star_id
"""

SUMMARY_SQL = """
SELECT COALESCE(dr4_match_status, '(not checked)'), count(*)
FROM stars WHERE gaia_source_id IS NOT NULL
GROUP BY 1 ORDER BY 2 DESC
"""


def assign(conn: psycopg.Connection, *, redo: bool = False, complete: bool = False, dry_run: bool = False) -> dict[str, int]:
    """Run the assignment in one transaction; returns status -> star count
    over all DR3 stars (as it stands after this run, or would with dry_run)."""
    with conn.transaction() as tx:
        with conn.cursor() as cur:
            params = {"redo": redo, "complete": complete}
            # ON COMMIT DROP only fires at the outermost commit; inside a
            # caller's open transaction (transaction() is then a savepoint)
            # an earlier call's tables would still exist.
            cur.execute("DROP TABLE IF EXISTS dr4_targets, dr4_picks, dr4_winners")
            cur.execute(TARGETS_SQL, params)
            cur.execute(DROP_UNASSIGNABLE_SQL, params)
            cur.execute("SELECT count(*), count(*) FILTER (WHERE has_rows) FROM dr4_targets")
            n_targets, n_with_rows = cur.fetchone()
            logger.info("%d star(s) to assign (%d with neighbourhood rows)", n_targets, n_with_rows)
            cur.execute(PICKS_SQL)
            if redo:
                cur.execute(CLEAR_SQL)
            cur.execute(WINNERS_SQL)
            cur.execute(UPDATE_SQL)
            logger.info("%d star(s) updated", cur.rowcount)
            cur.execute(SUMMARY_SQL)
            summary = dict(cur.fetchall())
        if dry_run:
            raise psycopg.Rollback(tx)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--redo", action="store_true", help="clear and recompute every star, not only unchecked ones")
    parser.add_argument("--complete", action="store_true",
                        help="the bulk-file load is complete: a star with no neighbourhood rows has no DR4 counterpart")
    parser.add_argument("--dry-run", action="store_true", help="report the outcome and roll back")
    args = parser.parse_args(argv)
    # autocommit, so assign()'s transaction() is a real transaction that
    # commits when it ends (not a savepoint in an implicit outer one).
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        summary = assign(conn, redo=args.redo, complete=args.complete, dry_run=args.dry_run)
    for status, n in summary.items():
        print(f"{status:20s} {n:>12,}")
    if args.dry_run:
        print("(dry run: rolled back)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
