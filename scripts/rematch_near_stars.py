"""One-off: rerun sync.matcher's tight position match (1", exactly one tracked
star) on given unmatched holdings.

A star tracked after a spectrum was last matched is never compared with it
again until the archive is re-walked. After the 2026-12-22 name reprocess
(scripts.reprocess_resolved_names) that left ~7,900 spectra within 1" of a
newly tracked star but unmatched, e.g. LMC N66's "LMC-N66-CS" HST spectra,
whose names SIMBAD doesn't know.

Takes a CSV of holding ids (column id). Only holdings that still have no star,
have no triage votes and have a usable position are considered. The match uses
sync.matcher's own candidate query, proper motion and radius, so an ambiguous
one stays unmatched. Rows are written by reprocess_resolved_names.attach, with
the same backup table and --undo.

Usage:
    python3 -m scripts.rematch_near_stars ids.csv [--apply]
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
from collections import Counter, defaultdict

import psycopg
from astropy import units as u
from astropy.coordinates import SkyCoord

from scripts.reprocess_resolved_names import attach
from sync import matcher

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SELECT_SQL = """
SELECT h.id, h.archive_code, h.instrument, h.obs_date, h.raw_ra, h.raw_dec
FROM spectroscopy_holdings h
WHERE h.id = ANY(%s) AND h.star_id IS NULL
  AND h.match_method IN ('positional_easy_match', 'shitty_positional_match')
  AND h.raw_ra IS NOT NULL AND h.raw_dec BETWEEN -90 AND 90 AND h.obs_date IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM skip_classifications c
                  WHERE c.archive_code = h.archive_code AND c.archive_obs_id = h.archive_obs_id)
"""


def find_matches(conn: psycopg.Connection, ids: list[int]) -> tuple[list[tuple[int, None, int, float]], Counter]:
    """([(holding id, None, star_id, separation)], counts by outcome)."""
    groups = defaultdict(list)
    for holding_id, archive, instrument, obs_date, ra, dec in conn.execute(SELECT_SQL, (ids,)).fetchall():
        key = (matcher._to_jyear(obs_date), matcher._match_radius_arcsec(archive, instrument))
        groups[key].append((holding_id, ra, dec))

    matches, counts = [], Counter()
    for (epoch, radius), rows in groups.items():
        years = max(abs(epoch - matcher.GAIA_DR3_REF_EPOCH), abs(epoch - matcher.BSC5_REF_EPOCH))
        reach = (radius + matcher.MAX_PM_ARCSEC_PER_YEAR * years) / 3600.0
        stars = matcher._load_candidate_stars(conn, [r[1] for r in rows], [r[2] for r in rows], reach)
        found = defaultdict(list)
        if stars:
            star_ids, positions = matcher._propagate(stars, epoch)
            targets = SkyCoord(ra=[r[1] for r in rows] * u.deg, dec=[r[2] for r in rows] * u.deg)
            star_i, row_i, sep, _ = targets.search_around_sky(positions, radius * u.arcsec)
            for s, r, d in zip(star_i, row_i, sep):
                found[r].append((star_ids[s], float(d.arcsec)))
        for i, (holding_id, _, _) in enumerate(rows):
            if len(found[i]) == 1:
                matches.append((holding_id, None, *found[i][0]))
            counts[{0: "no star", 1: "matched"}.get(len(found[i]), "ambiguous")] += 1
    return matches, counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("ids_csv")
    parser.add_argument("--apply", action="store_true", help="write the matches (default: report only)")
    args = parser.parse_args()
    with open(args.ids_csv, newline="") as f:
        ids = [int(r["id"]) for r in csv.DictReader(f)]
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.execute("SET max_parallel_workers_per_gather = 0")
        matches, counts = find_matches(conn, ids)
        logger.info("%d ids: %s", len(ids), dict(counts))
        if not args.apply:
            conn.rollback()
            logger.info("done: report only, nothing written")
            return
        logger.info("done: %d rows updated", attach(conn, matches, "positional_easy_match"))


if __name__ == "__main__":
    main()
