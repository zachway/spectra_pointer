"""Rebuild pointing_offsets (sync/pointing_offsets.py) from an export.

Reads stars.parquet and spectroscopy_holdings.parquet, so prod Postgres only
gets the result. Run by scripts/weekly_sync_export.sh after each export; the
whole history is recomputed, so late or corrected matches are picked up.

Logs the instruments whose usable weeks changed most, and any that were
usually correctable but have no usable estimate now: those stay unmatched by
the positional fallback until their offset settles.

Usage:
    python3 -m scripts.update_pointing_offsets EXPORT_DIR [--dry-run]
"""

from __future__ import annotations

import argparse
import logging
import os

import duckdb
import numpy as np
import psycopg

from sync import pointing_offsets as po

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# Never modelled: their recorded positions were wrong at the source and are
# being replaced (scripts.backfill_nifs_floyds_positions). FLOYDS takes days,
# and an offset measured on the old positions must not be applied to new ones.
EXCLUDED = ("gemini/NIFS", "lco_floyds/FLOYDS")

# One row per star, week and instrument is plenty: estimate() takes one value
# per star anyway. Proper motion is applied to the observation date.
CALIBRATORS_SQL = """
WITH h AS (
    SELECT CASE archive_code WHEN 'eso_raw' THEN 'eso' ELSE archive_code END || '/' || coalesce(instrument, '') AS k,
           star_id, date_diff('day', DATE '1970-01-05', obs_date) // 7 AS week,
           year(obs_date) + (dayofyear(obs_date) - 1) / 365.25 AS epoch, raw_ra, raw_dec
    FROM read_parquet(?)
    WHERE match_method = 'name_resolved' AND match_status = 'matched' AND obs_date >= DATE '1970-01-05'
      AND raw_ra IS NOT NULL AND raw_dec BETWEEN -90 AND 90
), o AS (
    SELECT k, week, h.star_id,
           ((raw_ra - (ra + coalesce(pmra, 0) * (epoch - ref_epoch) / 3.6e6 / cos(radians(dec))) + 540) % 360 - 180)
               * cos(radians(dec)) * 3600 AS dra,
           (raw_dec - (dec + coalesce(pmdec, 0) * (epoch - ref_epoch) / 3.6e6)) * 3600 AS ddec
    FROM h JOIN read_parquet(?) s USING (star_id)
    WHERE k NOT IN (SELECT unnest(?::TEXT[]))
)
SELECT k, week, star_id, median(dra) AS dra, median(ddec) AS ddec FROM o GROUP BY ALL ORDER BY k, week
"""


def compute(export_dir: str) -> list[tuple]:
    con = duckdb.connect()
    con.execute("SET threads = 1")
    con.execute("SET memory_limit = '3GB'")
    d = con.execute(CALIBRATORS_SQL, [os.path.join(export_dir, "spectroscopy_holdings.parquet"),
                                      os.path.join(export_dir, "stars.parquet"), list(EXCLUDED)]).fetchnumpy()
    keys = np.asarray(d["k"]).astype(str)
    if not len(keys):
        return []
    weeks, stars = np.asarray(d["week"]).astype(int), np.asarray(d["star_id"])
    offsets = np.column_stack([np.asarray(d["dra"]), np.asarray(d["ddec"])])
    cuts = [0, *(np.flatnonzero(keys[1:] != keys[:-1]) + 1), len(keys)]
    return [(str(keys[a]), *row) for a, b in zip(cuts[:-1], cuts[1:])
            for row in po.estimate(weeks[a:b], stars[a:b], offsets[a:b])]


def summarize(rows: list[tuple]) -> dict[str, tuple[int, int, int | None, int]]:
    """key -> (weeks, usable weeks, last usable week, last week)."""
    out: dict = {}
    for key, week, dra, ddec, scatter, *_ in rows:
        n, usable, last_ok, last = out.get(key, (0, 0, None, week))
        ok = po.is_usable(float(np.hypot(dra, ddec)), scatter)
        out[key] = (n + 1, usable + ok, week if ok and (last_ok is None or week > last_ok) else last_ok, max(last, week))
    return out


def report(old: list[tuple], new: list[tuple]) -> None:
    before, after = summarize(old), summarize(new)
    logger.info("%d weekly estimates for %d instruments, %d usable", len(new), len(after),
                sum(s[1] for s in after.values()))
    changed = sorted(((after.get(k, (0, 0))[1] - before.get(k, (0, 0))[1], k) for k in before.keys() | after.keys()),
                     key=lambda c: -abs(c[0]))
    for change, key in changed[:15]:
        if change:
            logger.info("  %s: %+d usable weeks (%d of %d)", key, change, *after.get(key, (0, 0))[1::-1])
    for key, (n, usable, last_ok, last) in sorted(after.items()):
        if n >= po.HOLD_MIN_WEEKS and usable > n / 2 and last_ok != last:
            logger.warning("  %s: usually correctable, but not in its latest week", key)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("export_dir")
    parser.add_argument("--dry-run", action="store_true", help="report only")
    args = parser.parse_args()
    rows = compute(args.export_dir)
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        columns = "instrument_key, week, dra_arcsec, ddec_arcsec, scatter_arcsec, n_stars"
        report(conn.execute(f"SELECT {columns} FROM pointing_offsets").fetchall(), rows)
        if args.dry_run:
            return
        if not rows:
            raise SystemExit("no estimates: is the export complete? pointing_offsets left as it was")
        with conn.cursor() as cur:
            cur.execute("DELETE FROM pointing_offsets")
            with cur.copy(f"COPY pointing_offsets ({columns}) FROM STDIN") as copy:
                for row in rows:
                    copy.write_row(row)
    logger.info("done: pointing_offsets replaced")


if __name__ == "__main__":
    main()
