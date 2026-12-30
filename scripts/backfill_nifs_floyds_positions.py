"""One-off: replace the wrong recorded positions of existing Gemini NIFS and
LCO FLOYDS spectra (~180" and ~165" off) with the ones new syncs now read
(sync.archives.gemini.nifs_positions, sync.archives._lco_common.header_position).

  fetch   read-only on the database. Asks the two archives for the positions
          and appends them to POSITIONS (JSON lines); rerun to resume.
          FLOYDS goes one header at a time, --interval seconds apart, spectra
          without a name match first: LCO allows ~3,000 requests a day.
  apply   writes them to raw_ra/raw_dec. Spectra matched only by position were
          matched at the wrong place, so they also lose that match and go back
          to 'skipped' for the positional fallback:
              python3 -m scripts.shitty_positional_match --only gemini lco_floyds --skipped-only
          Holdings with triage votes keep their match. Old values are saved in
          position_backfill_backup; --undo restores them.

Usage:
    python3 -m scripts.backfill_nifs_floyds_positions fetch POSITIONS [--interval 40]
    python3 -m scripts.backfill_nifs_floyds_positions apply POSITIONS [--undo]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import time
from datetime import timedelta

import psycopg

from sync.archives import _lco_common
from sync.archives.gemini import nifs_positions
from sync.retry import is_transient

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

NIFS_NIGHTS = 7
UPDATE_CHUNK = 5000
PAUSE_S = 3  # morgan has 2 cores, shared with the syncs and exports

HOLDINGS_SQL = """
SELECT archive_code, archive_obs_id, archive_url, obs_date FROM spectroscopy_holdings
WHERE archive_code = 'lco_floyds' OR (archive_code = 'gemini' AND instrument = 'NIFS')
ORDER BY match_method = 'name_resolved', obs_date DESC
"""

BACKUP_SQL = """
CREATE TABLE IF NOT EXISTS position_backfill_backup (
    holding_id    BIGINT PRIMARY KEY,
    raw_ra        DOUBLE PRECISION,
    raw_dec       DOUBLE PRECISION,
    star_id       BIGINT,
    match_method  TEXT NOT NULL,
    match_status  TEXT NOT NULL,
    theta_arcsec  REAL,
    saved_at      TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""


def with_retries(fn, *args, attempts: int = 5, wait_s: float = 20):
    for attempt in range(1, attempts + 1):
        try:
            return fn(*args)
        except Exception as exc:
            if attempt == attempts or not is_transient(exc):
                raise
            time.sleep(wait_s * attempt)


def nifs_batches(rows: list[tuple]) -> list[list[tuple]]:
    """rows, sorted by date, in runs of up to NIFS_NIGHTS nights."""
    batches: list[list[tuple]] = []
    for row in sorted(rows, key=lambda r: r[3]):
        if batches and row[3] - batches[-1][0][3] < timedelta(days=NIFS_NIGHTS):
            batches[-1].append(row)
        else:
            batches.append([row])
    return batches


def fetch_nifs(batch: list[tuple]) -> list[tuple]:
    found = with_retries(nifs_positions, batch[0][3] - timedelta(days=1), batch[-1][3] + timedelta(days=1))
    return [(r[0], r[1], *found.get(r[1].rsplit("/", 1)[-1], (None, None))) for r in batch]


def fetch_floyds(row: tuple, headers: _lco_common.HeaderPositions) -> list[tuple]:
    frame_id = int(re.search(r"/frames/(\d+)/", row[2]).group(1))
    try:
        position = with_retries(headers.get, row[1], frame_id)
    except Exception as exc:
        # One frame LCO can't serve shouldn't stop 30,000 others; it isn't
        # recorded, so a rerun tries it again.
        logger.warning("FLOYDS frame %d: %s", frame_id, exc)
        return []
    return [(row[0], row[1], *(position or (None, None)))]


def run_fetch(rows: list[tuple], path: str, interval_s: float = 0) -> None:
    done = {(r[0], r[1]) for r in load(path)} if os.path.exists(path) else set()
    todo = [r for r in rows if (r[0], r[1]) not in done]
    logger.info("%d holdings, %d fetched earlier", len(rows), len(rows) - len(todo))
    headers = _lco_common.HeaderPositions()
    with open(path, "a") as f:
        def save(positions):
            f.writelines(json.dumps(p) + "\n" for p in positions)
            f.flush()

        for batch in nifs_batches([r for r in todo if r[0] == "gemini" and r[3] is not None]):
            save(fetch_nifs(batch))
        floyds = [r for r in todo if r[0] == "lco_floyds"]
        for i, row in enumerate(floyds, 1):
            cached = row[1] in headers.known
            save(fetch_floyds(row, headers))
            if i % 500 == 0:
                logger.info("FLOYDS: %d of %d", i, len(floyds))
            if not cached:
                time.sleep(interval_s)


def load(path: str) -> list[tuple]:
    with open(path) as f:
        return [tuple(json.loads(line)) for line in f if line.endswith("\n")]


def apply(conn: psycopg.Connection, positions: list[tuple]) -> tuple[int, int]:
    """(holdings with a new position, of those the ones sent back to 'skipped')."""
    conn.execute(BACKUP_SQL)
    conn.commit()
    updated = reset = 0
    for i in range(0, len(positions), UPDATE_CHUNK):
        chunk = positions[i : i + UPDATE_CHUNK]
        rows = conn.execute(
            """
            WITH new AS (
                SELECT * FROM unnest(%s::text[], %s::text[], %s::float8[], %s::float8[]) AS t(archive_code, obs_id, ra, dec)
            ), locked AS (
                SELECT h.id, h.raw_ra, h.raw_dec, h.star_id, h.match_method, h.match_status, h.theta_arcsec,
                       new.ra AS new_ra, new.dec AS new_dec,
                       h.match_method IN ('positional_easy_match', 'shitty_positional_match')
                           AND NOT EXISTS (SELECT 1 FROM skip_classifications c WHERE c.archive_code = h.archive_code
                                           AND c.archive_obs_id = h.archive_obs_id) AS redo
                FROM spectroscopy_holdings h
                JOIN new ON new.archive_code = h.archive_code AND new.obs_id = h.archive_obs_id
                WHERE (h.raw_ra, h.raw_dec) IS DISTINCT FROM (new.ra, new.dec)
                ORDER BY h.id FOR UPDATE OF h
            ), saved AS (
                INSERT INTO position_backfill_backup
                    (holding_id, raw_ra, raw_dec, star_id, match_method, match_status, theta_arcsec)
                SELECT id, raw_ra, raw_dec, star_id, match_method, match_status, theta_arcsec FROM locked
                ON CONFLICT (holding_id) DO NOTHING
            )
            UPDATE spectroscopy_holdings h
            SET raw_ra = l.new_ra, raw_dec = l.new_dec, updated_at = now(),
                star_id = CASE WHEN l.redo THEN NULL ELSE h.star_id END,
                match_method = CASE WHEN l.redo THEN 'positional_easy_match' ELSE h.match_method END,
                match_status = CASE WHEN l.redo THEN 'skipped' ELSE h.match_status END,
                theta_arcsec = CASE WHEN l.redo THEN NULL ELSE h.theta_arcsec END
            FROM locked l WHERE h.id = l.id
            RETURNING l.redo
            """, [list(column) for column in zip(*chunk)]).fetchall()
        conn.commit()
        updated += len(rows)
        reset += sum(r[0] for r in rows)
        logger.info("%d of %d", min(i + UPDATE_CHUNK, len(positions)), len(positions))
        time.sleep(PAUSE_S)
    return updated, reset


def undo(conn: psycopg.Connection) -> int:
    cur = conn.execute(
        """
        UPDATE spectroscopy_holdings h
        SET raw_ra = b.raw_ra, raw_dec = b.raw_dec, star_id = b.star_id, match_method = b.match_method,
            match_status = b.match_status, theta_arcsec = b.theta_arcsec, updated_at = now()
        FROM position_backfill_backup b
        WHERE h.id = b.holding_id
          AND (h.match_method = b.match_method OR h.match_method IN ('positional_easy_match', 'shitty_positional_match'))
        """)
    conn.commit()
    return cur.rowcount


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=["fetch", "apply"])
    parser.add_argument("positions")
    parser.add_argument("--interval", type=float, default=40, help="fetch: seconds between FLOYDS requests")
    parser.add_argument("--undo", action="store_true", help="apply: restore the saved values instead")
    args = parser.parse_args()
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        if args.step == "fetch":
            rows = conn.execute(HOLDINGS_SQL).fetchall()
            conn.rollback()  # no transaction held open during the downloads
            run_fetch(rows, args.positions, args.interval)
            found = load(args.positions)
            logger.info("done: %d positions, %d holdings the archive has none for; database not changed",
                        sum(p[2] is not None for p in found), sum(p[2] is None for p in found))
        elif args.undo:
            logger.info("done: %d rows restored", undo(conn))
        else:
            logger.info("done: %d positions replaced, %d of them to be matched again", *apply(conn, load(args.positions)))


if __name__ == "__main__":
    main()
