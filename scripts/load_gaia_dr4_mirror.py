"""Load every Gaia DR4 source (the full ~2.8 billion all_source set) into
gaia_dr4_source_mirror, from the Flatiron Institute's DR4 mirror, and copy
the rows for our own stars' DR4 ids into gaia_dr4_star_astrometry.

Step 2 of the DR4 migration (see docs/gaia_dr4_migration.md and
db/migrations/0019_gaia_dr4_astrometry.sql). scripts.switch_stars_to_dr4
then moves stars' astrometry to DR4 from gaia_dr4_star_astrometry; the
mirror is the DR4 counterpart of gaia_source_lite_mirror for the
positional fallback and offline star registration.

Source: All-source/AllSourceAstrometry (2,817 files) and
All-source/AllSourcePhotometry (3,409 files) on
https://users.flatironinstitute.org/~gaia/dr4/, both split into the same
1,788 region=<name> directories (nested HEALPix cells), with different
numbers of files per region. Per region, DuckDB reads only the needed
columns of both tables over HTTP (range requests; ~4 s for a 2.6M-source
region), joins them on source_id, and writes a sorted CSV; Postgres then
COPYs it, the rows for our stars are copied to gaia_dr4_star_astrometry,
and the region is logged -- all in one transaction, so an interrupted run
resumes at the next unlogged region.

Columns kept: source_id, ra, dec, ref_epoch (per source in DR4 -- sources
outside gaia_source often have a position at their own epoch), pmra,
pmdec, parallax (astrometry); phot_g/bp/rp_mean_mag (photometry, NULL where
absent, ~17% of sources); in_gaia_source.

Usage:
    DATABASE_URL=... python3 -m scripts.load_gaia_dr4_mirror --limit-regions 2
    DATABASE_URL=... python3 -m scripts.load_gaia_dr4_mirror            # everything, ~hours
"""

from __future__ import annotations

import argparse
import logging
import os
import shutil
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import psycopg

from scripts.load_dr3_neighbourhood import _http_session, list_mirror_files, region_cell_range, region_of

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

FLATIRON_ALL_SOURCE_URL = "https://users.flatironinstitute.org/~gaia/dr4/All-source"
DEFAULT_WORKERS = 4
REGION_RETRIES = 3

MIRROR_COLUMNS = (
    "source_id", "ra", "dec", "ref_epoch", "pmra", "pmdec", "parallax",
    "phot_g_mean_mag", "phot_bp_mean_mag", "phot_rp_mean_mag", "in_gaia_source",
)

REGION_SQL = """
COPY (
    SELECT a.source_id, a.ra, a.dec, a.ref_epoch, a.pmra, a.pmdec, a.parallax,
           p.phot_g_mean_mag, p.phot_bp_mean_mag, p.phot_rp_mean_mag, a.in_gaia_source
    FROM (SELECT source_id, ra, dec, ref_epoch, pmra, pmdec, parallax, in_gaia_source
          FROM read_parquet({astrometry})) a
    LEFT JOIN (SELECT source_id, phot_g_mean_mag, phot_bp_mean_mag, phot_rp_mean_mag
               FROM read_parquet({photometry})) p USING (source_id)
    ORDER BY a.source_id
) TO '{out}' (FORMAT csv, HEADER false)
"""


def regions_to_files(base_url: str, session) -> dict[str, tuple[list[str], list[str]]]:
    """region -> (astrometry file URLs, photometry file URLs)."""
    out: dict[str, tuple[list[str], list[str]]] = {}
    for table, slot in (("AllSourceAstrometry", 0), ("AllSourcePhotometry", 1)):
        for _md5, rel in list_mirror_files(f"{base_url}/{table}", session):
            out.setdefault(region_of(rel), ([], []))[slot].append(f"{base_url}/{table}/{rel}")
    missing = [r for r, (a, p) in out.items() if not a or not p]
    if missing:
        raise ValueError(f"regions missing astrometry or photometry files: {missing[:5]}")
    return out


# Per DuckDB connection (one per worker thread). DuckDB's default memory
# limit is 80% of the machine's RAM *per connection*: the first full run
# (2026-12-02) had 4 workers grow to 24.5 GB on morgan's 31 GB and was
# OOM-killed after 557 of 1,788 regions. Capped, a big region's sort
# spills to temp_dir instead.
DUCKDB_MEMORY_LIMIT = "2GB"
DUCKDB_THREADS = 2


def _duckdb_per_thread(temp_dir: str):
    import duckdb

    local = threading.local()

    def con():
        if not hasattr(local, "con"):
            c = duckdb.connect()
            c.execute("INSTALL httpfs")
            c.execute("LOAD httpfs")
            c.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
            c.execute(f"SET threads = {DUCKDB_THREADS}")
            c.execute(f"SET temp_directory = '{temp_dir}'")
            c.execute("SET preserve_insertion_order = false")
            local.con = c
        return local.con

    return con


def stage_region(con, astrometry: list[str], photometry: list[str], out: str) -> None:
    """Join one region's astrometry and photometry files into a sorted CSV."""
    con.execute(REGION_SQL.format(astrometry=repr(astrometry), photometry=repr(photometry), out=out))


def load_region(conn: psycopg.Connection, region: str, csv_path: str) -> tuple[int, int]:
    """COPY one region's CSV into the mirror, copy our stars' rows, log it --
    one transaction. Returns (rows, star rows)."""
    if not conn.autocommit:
        raise ValueError("load_region needs an autocommit connection so each region commits on its own")
    lo, hi = region_cell_range(region)
    cols = ", ".join(MIRROR_COLUMNS)
    with conn.transaction():
        with conn.cursor() as cur:
            rows = 0
            with cur.copy(f"COPY gaia_dr4_source_mirror ({cols}) FROM STDIN WITH (FORMAT csv)") as copy:
                with open(csv_path, "rb") as fh:
                    while block := fh.read(1 << 22):
                        rows += block.count(b"\n")  # numeric/boolean columns only: no embedded newlines
                        copy.write(block)
            cur.execute(
                f"""
                INSERT INTO gaia_dr4_star_astrometry ({cols})
                SELECT {', '.join('m.' + c for c in MIRROR_COLUMNS)}
                FROM stars s
                JOIN gaia_dr4_source_mirror m ON m.source_id = s.gaia_dr4_source_id
                WHERE s.gaia_dr4_source_id BETWEEN %(lo)s AND %(hi)s
                  AND m.source_id BETWEEN %(lo)s AND %(hi)s
                ON CONFLICT (source_id) DO NOTHING
                """,
                {"lo": lo << 35, "hi": (hi << 35) - 1},
            )
            star_rows = cur.rowcount
            cur.execute(
                "INSERT INTO gaia_dr4_source_mirror_load_log (region, row_count, star_rows) VALUES (%s, %s, %s)",
                (region, rows, star_rows),
            )
    return rows, star_rows


def load_mirror(conn: psycopg.Connection, base_url: str = FLATIRON_ALL_SOURCE_URL, workers: int = DEFAULT_WORKERS,
                limit_regions: int | None = None, regions: list[str] | None = None,
                files_by_region: dict | None = None) -> tuple[int, list[str]]:
    """Load every not-yet-logged region. Returns (rows loaded, failed regions)."""
    if files_by_region is None:
        files_by_region = regions_to_files(base_url, _http_session())
    with conn.cursor() as cur:
        cur.execute("SELECT region FROM gaia_dr4_source_mirror_load_log")
        done = {r[0] for r in cur}
    todo = sorted(r for r in files_by_region if r not in done and (regions is None or r in regions))
    if limit_regions is not None:
        todo = todo[:limit_regions]
    logger.info("%d regions listed, %d loaded, %d to load now", len(files_by_region), len(done), len(todo))

    tmpdir = tempfile.mkdtemp(prefix="gaia_dr4_mirror_")
    duck = _duckdb_per_thread(os.path.join(tmpdir, "duckdb_spill"))

    def work(region: str) -> str:
        out = os.path.join(tmpdir, f"{region}.csv")
        astrometry, photometry = files_by_region[region]
        for attempt in range(1, REGION_RETRIES + 1):
            try:
                stage_region(duck(), astrometry, photometry, out)
                return out
            except Exception as e:
                if attempt == REGION_RETRIES:
                    raise
                logger.warning("region %s failed (%s), retry %d/%d", region, e, attempt, REGION_RETRIES - 1)
                time.sleep(15 * attempt)
        raise AssertionError("unreachable")

    loaded, star_total, failed = 0, 0, []
    t0 = time.time()
    try:
        # Workers stage regions (HTTP + DuckDB); this thread does the
        # Postgres COPYs one region at a time on its own connection. At most
        # `workers` staged CSVs wait at once, so disk use stays bounded.
        with ThreadPoolExecutor(max_workers=workers) as pool:
            pending = iter(todo)
            futures = {}
            for region in [next(pending, None) for _ in range(workers)]:
                if region is not None:
                    futures[pool.submit(work, region)] = region
            n = 0
            while futures:
                fut = next(as_completed(futures))
                region = futures.pop(fut)
                nxt = next(pending, None)
                if nxt is not None:
                    futures[pool.submit(work, nxt)] = nxt
                n += 1
                try:
                    out = fut.result()
                except Exception as e:
                    logger.error("region %s failed: %s", region, e)
                    failed.append(region)
                    continue
                try:
                    rows, star_rows = load_region(conn, region, out)
                finally:
                    os.remove(out)
                loaded += rows
                star_total += star_rows
                if n % 10 == 0 or n == len(todo):
                    rate = loaded / max(time.time() - t0, 1)
                    logger.info("%d/%d regions, %d rows (%d for our stars), %.0f rows/s", n, len(todo), loaded,
                                star_total, rate)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
    return loaded, failed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mirror-url", default=FLATIRON_ALL_SOURCE_URL, help="the mirror's All-source directory")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help="regions staged in parallel")
    parser.add_argument("--limit-regions", type=int, default=None, help="stop after this many regions")
    parser.add_argument("--regions", nargs="*", default=None, help="only these region names")
    args = parser.parse_args(argv)
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        loaded, failed = load_mirror(conn, args.mirror_url, args.workers, args.limit_regions, args.regions)
    logger.info("done: %d rows loaded", loaded)
    if failed:
        logger.error("%d region(s) failed (re-run to retry): %s", len(failed), ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
