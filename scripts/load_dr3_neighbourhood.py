"""Load ESA's Gaia DR3 -> DR4 cross-release table (gaiadr4.dr3_neighbourhood)
for the DR3 source_ids we track, into gaia_dr3_dr4_neighbourhood.

Step 1 of the DR4 migration (see db/migrations/0018_gaia_dr4_mapping.sql);
scripts.assign_gaia_dr4_ids then picks one DR4 source_id per star from it.

The full table is ~2.45 billion rows (29 GB) covering all of E/DR3; we
track ~17.6 million DR3 sources, so only their rows are kept. Three sources:

  --source flatiron   (preferred)
      The Flatiron Institute's DR4 mirror (a Gaia Partner Data Center),
      which serves ESA's bulk VOParquet files over plain HTTP: 1,788 files
      of ~12 MB under Cross_match/Dr3Neighbourhood/data/region=*/, listed
      with checksums in its _MD5SUM.txt. Files are fetched a few at a time
      (--workers), checked against their MD5, read with DuckDB, filtered to
      our pending DR3 ids, and each loaded in one transaction, logged by
      its path, so a re-run skips files already in. No Gaia archive
      queries. Once every file is in, run scripts.assign_gaia_dr4_ids
      --complete. (ESA's own CDN copy was still empty on release day.)

  --source files URL_OR_PATH ...
      ESA's bulk CSV(.gz) files, once published (not yet on the CDN on
      release day, 2026-12-02). Columns are found by header name; '#'
      comment lines (ECSV header) are skipped. Each file is filtered to our
      DR3 ids and loaded in one transaction, and logged by file name, so a
      re-run skips files already loaded.

  --source tap
      Upload our pending DR3 ids to the Gaia archive in chunks and join
      against gaiadr4.dr3_neighbourhood server-side, one async job at a
      time (~--chunk-size ids each, so ~90 jobs for the whole catalog at
      the default). Uses the Gaia archive, which this project tries to
      avoid for bulk work -- prefer the bulk files when they exist.

"Pending" means: a star with a DR3 gaia_source_id, no dr4_checked_at yet,
and no rows here yet. Each chunk/file inserts its rows and its load-log
entry in one transaction, so an interrupted run just leaves the rest
pending, and a later run (e.g. after a week of newly added stars) only
fetches what's missing. A TAP chunk also marks the ids it asked about but
got no row for as dr4_match_status 'no_counterpart' in that transaction,
so they aren't fetched again.

The TAP path logs in to the Gaia archive (prompting for the password, or
GAIA_USER / GAIA_PASSWORD from the environment): anonymous users share a
single 50-job queue, which was full on DR4 release day. --anonymous skips it.

Usage:
    DATABASE_URL=... python3 -m scripts.load_dr3_neighbourhood --source flatiron --limit-files 2
    DATABASE_URL=... python3 -m scripts.load_dr3_neighbourhood --source flatiron
    DATABASE_URL=... python3 -m scripts.load_dr3_neighbourhood --source flatiron --new-stars   # weekly
    DATABASE_URL=... python3 -m scripts.load_dr3_neighbourhood --source tap --limit-chunks 1
    DATABASE_URL=... python3 -m scripts.load_dr3_neighbourhood --source files https://cdn.gea.esac.esa.int/Gaia/gdr4/.../*.csv.gz
"""

from __future__ import annotations

import argparse
import csv
import getpass
import gzip
import hashlib
import io
import logging
import os
import shutil
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.request import urlopen

import numpy as np
import psycopg

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

GAIA_TAP_URL = "https://gea.esac.esa.int/tap-server/tap"
# Same endpoints astroquery.gaia's login()/logout() use: a form POST that
# sets a JSESSIONID cookie for the rest of the session.
GAIA_LOGIN_URL = "https://gea.esac.esa.int/tap-server/login"
GAIA_LOGOUT_URL = "https://gea.esac.esa.int/tap-server/logout"

# Flatiron's DR4 mirror of ESA's bulk files (layout and names unchanged from
# ESA's repository; found 2026-12-02 via https://users.flatironinstitute.org/~gaia/).
FLATIRON_NEIGHBOURHOOD_URL = "https://users.flatironinstitute.org/~gaia/dr4/Cross_match/Dr3Neighbourhood"
DEFAULT_WORKERS = 4
DOWNLOAD_RETRIES = 3

# Columns as published in gaiadr4.dr3_neighbourhood (checked against the
# archive's TAP /tables metadata on 2026-12-02): source_id is the DR4 id.
TAP_QUERY = """
SELECT n.dr3_source_id, n.source_id AS dr4_source_id, n.angular_distance,
       n.magnitude_difference, n.proper_motion_propagation, n.probable_match
FROM gaiadr4.dr3_neighbourhood AS n
JOIN TAP_UPLOAD.ids AS u ON u.dr3_source_id = n.dr3_source_id
"""

# ~1.35 neighbourhood rows per DR3 source on average (2.45B / 1.81B), so a
# 200k-id chunk returns ~270k rows: well under the archive's async row
# limit for anonymous users, and a small upload.
DEFAULT_CHUNK_SIZE = 200_000

FILE_BATCH_ROWS = 1_000_000

INSERT_COLUMNS = (
    "dr3_source_id", "dr4_source_id", "angular_distance",
    "magnitude_difference", "proper_motion_propagation", "probable_match",
)

PENDING_IDS_SQL = """
SELECT s.gaia_source_id
FROM stars s
WHERE s.gaia_source_id IS NOT NULL
  AND s.dr4_checked_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM gaia_dr3_dr4_neighbourhood n WHERE n.dr3_source_id = s.gaia_source_id)
ORDER BY s.gaia_source_id
"""


# For the Flatiron files: every not-yet-checked star, rows or not. The
# files are partitioned by DR4 source_id, so one DR3 star's neighbours can
# be spread over several files -- after an interruption, a star that got
# rows from one file may still be missing rows from another, so "has rows"
# can't mean "done" here. Duplicates are skipped at insert instead.
UNCHECKED_IDS_SQL = """
SELECT gaia_source_id FROM stars
WHERE gaia_source_id IS NOT NULL AND dr4_checked_at IS NULL
ORDER BY gaia_source_id
"""


def pending_dr3_ids(conn: psycopg.Connection, sql: str = PENDING_IDS_SQL) -> np.ndarray:
    with conn.cursor() as cur:
        cur.execute(sql)
        return np.fromiter((r[0] for r in cur), dtype=np.int64)


def _to_bool(value) -> bool | None:
    if value is None:
        return None
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    text = str(value).strip().lower()
    if text in ("", "null", "nan", "--"):
        return None
    return text in ("true", "t", "1")


def _to_float(value) -> float | None:
    if value is None or np.ma.is_masked(value):
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return None if np.isnan(f) else f


def insert_rows(conn: psycopg.Connection, rows: list[tuple], chunk_key: str, looked_up_ids=None,
                skip_existing: bool = False) -> int:
    """One transaction: the rows plus their load-log entry. Returns the
    number of rows inserted.

    skip_existing (Flatiron files): leave out (dr3, dr4) pairs already in
    the table, e.g. from the TAP path or a file loaded before an
    interruption.

    looked_up_ids (TAP chunks): every DR3 id this chunk asked about. Any of
    them with no row at all has no DR4 neighbour, and is marked so on stars
    here -- otherwise it would stay pending and be fetched again on every
    run. (For bulk files that's only knowable once all files are loaded:
    scripts.assign_gaia_dr4_ids --complete.)

    Needs an autocommit connection: otherwise an earlier statement (e.g.
    pending_dr3_ids' SELECT) has already opened a transaction, transaction()
    here becomes a savepoint inside it, and nothing commits until the whole
    run ends -- which is what happened on the first prod run (2026-12-02)."""
    if not conn.autocommit:
        raise ValueError("insert_rows needs an autocommit connection so each chunk commits on its own")
    cols = ", ".join(INSERT_COLUMNS)
    with conn.transaction():
        with conn.cursor() as cur:
            if skip_existing:
                cur.execute(
                    "CREATE TEMP TABLE IF NOT EXISTS nb_incoming "
                    "(LIKE gaia_dr3_dr4_neighbourhood) ON COMMIT DELETE ROWS"
                )
                with cur.copy(f"COPY nb_incoming ({cols}) FROM STDIN") as copy:
                    for row in rows:
                        copy.write_row(row)
                cur.execute(
                    f"INSERT INTO gaia_dr3_dr4_neighbourhood ({cols}) "
                    f"SELECT DISTINCT ON (i.dr3_source_id, i.dr4_source_id) {', '.join('i.' + c for c in INSERT_COLUMNS)} "
                    "FROM nb_incoming i WHERE NOT EXISTS ("
                    "  SELECT 1 FROM gaia_dr3_dr4_neighbourhood n"
                    "  WHERE n.dr3_source_id = i.dr3_source_id AND n.dr4_source_id = i.dr4_source_id)"
                )
                inserted = cur.rowcount
            else:
                with cur.copy(f"COPY gaia_dr3_dr4_neighbourhood ({cols}) FROM STDIN") as copy:
                    for row in rows:
                        copy.write_row(row)
                inserted = len(rows)
            cur.execute(
                "INSERT INTO gaia_dr3_dr4_neighbourhood_load_log (chunk_key, row_count) VALUES (%s, %s)",
                (chunk_key, inserted),
            )
            if looked_up_ids is not None:
                with_rows = {r[0] for r in rows}
                without = [int(i) for i in looked_up_ids if int(i) not in with_rows]
                if without:
                    cur.execute(
                        "UPDATE stars SET dr4_match_status = 'no_counterpart', dr4_n_probable = 0, "
                        "dr4_checked_at = now() WHERE gaia_source_id = ANY(%s) AND dr4_checked_at IS NULL",
                        (without,),
                    )
    return inserted


def _normalize_row(dr3, dr4, dist, dmag, pmprop, probable) -> tuple:
    return (int(dr3), int(dr4), _to_float(dist), _to_float(dmag), _to_bool(pmprop), _to_bool(probable))


# --- TAP --------------------------------------------------------------------

def fetch_chunk_via_tap(service, ids: np.ndarray) -> list[tuple]:
    from astropy.table import Table

    upload = Table([ids], names=["dr3_source_id"])
    job = service.submit_job(TAP_QUERY, uploads={"ids": upload})
    try:
        job.run()
        job.wait(phases=["COMPLETED", "ERROR", "ABORTED"], timeout=3600)
        job.raise_if_error()
        table = job.fetch_result().to_table()
    finally:
        try:
            job.delete()
        except Exception:
            logger.warning("could not delete TAP job %s", getattr(job, "job_id", "?"))
    return [
        _normalize_row(r["dr3_source_id"], r["dr4_source_id"], r["angular_distance"],
                       r["magnitude_difference"], r["proper_motion_propagation"], r["probable_match"])
        for r in table
    ]


def gaia_session(login: bool):
    """A requests session for the Gaia archive, logged in unless
    login=False. Anonymous users share one 50-job queue, which was full on
    DR4 release day (HTTP 429); a logged-in user gets their own.

    Credentials: GAIA_USER / GAIA_PASSWORD from the environment, else
    prompted for (the password without echo). Never logged or stored."""
    from sync.base import _TimeoutSession

    session = _TimeoutSession(timeout=(30, 600))
    if not login:
        return session
    user = os.environ.get("GAIA_USER") or input("Gaia archive username: ").strip()
    password = os.environ.get("GAIA_PASSWORD") or getpass.getpass("Gaia archive password: ")
    resp = session.post(GAIA_LOGIN_URL, data={"username": user, "password": password})
    if resp.status_code != 200 or "JSESSIONID" not in session.cookies:
        raise RuntimeError(f"Gaia archive login failed for {user!r} (HTTP {resp.status_code})")
    logger.info("logged in to the Gaia archive as %s", user)
    return session


def gaia_logout(session) -> None:
    try:
        session.post(GAIA_LOGOUT_URL)
    except Exception:
        logger.warning("Gaia archive logout failed (the session expires on its own)")


def load_via_tap(conn: psycopg.Connection, chunk_size: int, limit_chunks: int | None, fetch=None,
                 login: bool = True) -> int:
    ids = pending_dr3_ids(conn)
    n_chunks = (len(ids) + chunk_size - 1) // chunk_size
    logger.info("%d pending DR3 ids -> %d chunk(s) of up to %d", len(ids), n_chunks, chunk_size)
    if n_chunks == 0:
        return 0
    session = None
    if fetch is None:
        import pyvo

        session = gaia_session(login)
        service = pyvo.dal.TAPService(GAIA_TAP_URL, session=session)
        fetch = lambda chunk: fetch_chunk_via_tap(service, chunk)  # noqa: E731
    loaded = 0
    try:
        for i in range(n_chunks):
            if limit_chunks is not None and i >= limit_chunks:
                break
            chunk = ids[i * chunk_size:(i + 1) * chunk_size]
            key = f"tap:{chunk[0]}-{chunk[-1]}"
            t0 = time.time()
            rows = fetch(chunk)
            insert_rows(conn, rows, key, looked_up_ids=chunk)
            loaded += len(rows)
            logger.info("chunk %d/%d %s: %d ids -> %d rows in %.0fs", i + 1, n_chunks, key, len(chunk), len(rows), time.time() - t0)
    finally:
        if session is not None and login:
            gaia_logout(session)
    return loaded


# --- bulk files ---------------------------------------------------------------

def _open_text(source: str) -> io.TextIOBase:
    raw = urlopen(source, timeout=600) if source.startswith(("http://", "https://")) else open(source, "rb")
    if source.endswith(".gz"):
        raw = gzip.GzipFile(fileobj=raw)
    return io.TextIOWrapper(raw, encoding="utf-8", newline="")


def filter_file(lines, wanted_sorted: np.ndarray) -> list[tuple]:
    """Rows of one bulk CSV whose dr3_source_id is in wanted_sorted."""
    reader = csv.reader(line for line in lines if not line.startswith("#"))
    header = next(reader)
    col = {name.strip(): i for i, name in enumerate(header)}
    try:
        idx = [col["dr3_source_id"], col["source_id"], col["angular_distance"],
               col["magnitude_difference"], col["proper_motion_propagation"], col["probable_match"]]
    except KeyError as e:
        raise ValueError(f"bulk file is missing column {e}; header was {header}") from None

    out: list[tuple] = []
    batch: list[list[str]] = []

    def flush():
        if not batch:
            return
        dr3 = np.fromiter((int(r[idx[0]]) for r in batch), dtype=np.int64, count=len(batch))
        pos = np.searchsorted(wanted_sorted, dr3)
        pos[pos == len(wanted_sorted)] = 0
        hit = wanted_sorted[pos] == dr3 if len(wanted_sorted) else np.zeros(len(batch), bool)
        for j in np.flatnonzero(hit):
            r = batch[j]
            out.append(_normalize_row(*(r[k] for k in idx)))
        batch.clear()

    for row in reader:
        if not row:
            continue
        batch.append(row)
        if len(batch) >= FILE_BATCH_ROWS:
            flush()
    flush()
    return out


def load_from_files(conn: psycopg.Connection, sources: list[str]) -> int:
    wanted = pending_dr3_ids(conn)
    logger.info("%d pending DR3 ids; %d file(s) given", len(wanted), len(sources))
    with conn.cursor() as cur:
        cur.execute("SELECT chunk_key FROM gaia_dr3_dr4_neighbourhood_load_log")
        done = {r[0] for r in cur}
    loaded = 0
    for source in sources:
        key = os.path.basename(source.rstrip("/"))
        if key in done:
            logger.info("skip %s (already loaded)", key)
            continue
        t0 = time.time()
        with _open_text(source) as fh:
            rows = filter_file(fh, wanted)
        insert_rows(conn, rows, key)
        loaded += len(rows)
        logger.info("%s: %d rows kept in %.0fs", key, len(rows), time.time() - t0)
    return loaded


# --- Flatiron mirror (VOParquet) ---------------------------------------------

def _http_session():
    from sync.base import _TimeoutSession

    return _TimeoutSession(timeout=(30, 300))


def _per_thread(session_factory):
    """A callable returning one HTTP session per thread (download workers
    shouldn't share a requests.Session)."""
    import threading

    local = threading.local()

    def session():
        if not hasattr(local, "s"):
            local.s = session_factory()
        return local.s

    return session


def list_mirror_files(base_url: str, session) -> list[tuple[str, str]]:
    """(md5, path relative to base_url) for each parquet file listed in the
    table's _MD5SUM.txt (the mirror's directories aren't browsable)."""
    resp = session.get(f"{base_url}/_MD5SUM.txt")
    resp.raise_for_status()
    files = []
    for line in resp.text.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[1].endswith(".parquet"):
            files.append((parts[0], parts[1][2:] if parts[1].startswith("./") else parts[1]))
    return files


def download_checked(session, url: str, md5: str, dest: str) -> None:
    """Download url to dest, retrying, and fail unless its MD5 matches."""
    for attempt in range(1, DOWNLOAD_RETRIES + 1):
        try:
            digest = hashlib.md5()
            with session.get(url, stream=True) as resp:
                resp.raise_for_status()
                with open(dest, "wb") as fh:
                    for block in resp.iter_content(1 << 20):
                        digest.update(block)
                        fh.write(block)
            if digest.hexdigest() != md5:
                raise ValueError(f"MD5 mismatch for {url}")
            return
        except Exception as e:
            if attempt == DOWNLOAD_RETRIES:
                raise
            logger.warning("download of %s failed (%s), retry %d/%d", url, e, attempt, DOWNLOAD_RETRIES - 1)
            time.sleep(10 * attempt)


def filter_parquet(path: str, wanted_sorted: np.ndarray) -> list[tuple]:
    """Rows of one dr3_neighbourhood parquet file whose dr3_source_id is in
    wanted_sorted, as insert tuples."""
    import duckdb

    con = duckdb.connect()
    try:
        cols = con.execute(
            "SELECT dr3_source_id, source_id, angular_distance, magnitude_difference, "
            "proper_motion_propagation, probable_match FROM read_parquet(?)",
            [path],
        ).fetchnumpy()
    finally:
        con.close()
    dr3 = np.asarray(cols["dr3_source_id"], dtype=np.int64)
    if len(dr3) == 0 or len(wanted_sorted) == 0:
        return []
    pos = np.searchsorted(wanted_sorted, dr3)
    pos[pos == len(wanted_sorted)] = 0
    hits = np.flatnonzero(wanted_sorted[pos] == dr3)
    return [
        _normalize_row(dr3[j], cols["source_id"][j], cols["angular_distance"][j],
                       cols["magnitude_difference"][j], cols["proper_motion_propagation"][j],
                       cols["probable_match"][j])
        for j in hits
    ]


def load_from_mirror(conn: psycopg.Connection, base_url: str = FLATIRON_NEIGHBOURHOOD_URL,
                     workers: int = DEFAULT_WORKERS, limit_files: int | None = None,
                     session_factory=_http_session) -> tuple[int, list[str]]:
    """Load every not-yet-loaded file from the mirror. Returns (rows
    inserted, paths of files that failed); failed files stay unlogged, so a
    re-run retries them."""
    session = _per_thread(session_factory)
    files = list_mirror_files(base_url, session())
    with conn.cursor() as cur:
        cur.execute("SELECT chunk_key FROM gaia_dr3_dr4_neighbourhood_load_log")
        done = {r[0] for r in cur}
    todo = [(md5, rel) for md5, rel in files if rel not in done]
    if limit_files is not None:
        todo = todo[:limit_files]
    wanted = pending_dr3_ids(conn, UNCHECKED_IDS_SQL)
    logger.info("%d files listed, %d already loaded, %d to load now; %d unchecked DR3 ids",
                len(files), len(files) - len([f for f in files if f[1] not in done]), len(todo), len(wanted))
    return _load_mirror_files(conn, base_url, todo, wanted, workers, session, key_for=lambda rel: rel)


def _load_mirror_files(conn, base_url, todo, wanted, workers, session, key_for) -> tuple[int, list[str]]:
    """Download, MD5-check and filter each (md5, rel) file to `wanted`, and
    insert each in its own transaction under load-log key key_for(rel).
    Returns (rows inserted, paths that failed)."""
    tmpdir = tempfile.mkdtemp(prefix="dr3_neighbourhood_")

    def work(md5: str, rel: str) -> list[tuple]:
        dest = os.path.join(tmpdir, rel.replace("/", "_"))
        try:
            download_checked(session(), f"{base_url}/{rel}", md5, dest)
            return filter_parquet(dest, wanted)
        finally:
            if os.path.exists(dest):
                os.remove(dest)

    loaded, failed = 0, []
    t0 = time.time()
    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(work, md5, rel): rel for md5, rel in todo}
            for n, fut in enumerate(as_completed(futures), 1):
                rel = futures[fut]
                try:
                    rows = fut.result()
                except Exception as e:
                    logger.error("%s failed: %s", rel, e)
                    failed.append(rel)
                    continue
                loaded += insert_rows(conn, rows, key_for(rel), skip_existing=True)
                if n % 25 == 0 or n == len(todo):
                    logger.info("%d/%d files, %d rows inserted, %.0fs elapsed", n, len(todo), loaded, time.time() - t0)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
    return loaded, failed


# --- new stars only (weekly) --------------------------------------------------

# The mirror's region=<name> directories are nested HEALPix cells: a hex
# base pixel (0-B) followed by base-4 child digits, at depth 2-6. Checked
# 2026-12-02: the 1,788 regions tile all 12*4**12 level-12 cells with no gap
# or overlap. A source_id's bits 35 and up are its level-12 cell.
HEALPIX_LEVEL = 12


def region_of(rel: str) -> str:
    """The region=<name> of a mirror file path."""
    import re

    m = re.search(r"region=([0-9A-Fa-f][0-3]*)/", rel)
    if not m:
        raise ValueError(f"unexpected mirror path {rel!r}")
    return m.group(1)


def region_cell_range(region: str) -> tuple[int, int]:
    """(first level-12 HEALPix cell, end cell exclusive) of a region name.
    Source ids in it run from first << 35 to (end << 35) - 1."""
    idx = int(region[0], 16)
    for ch in region[1:]:
        idx = idx * 4 + int(ch)
    scale = 4 ** (HEALPIX_LEVEL - (len(region) - 1))
    return idx * scale, (idx + 1) * scale


def region_spans(files: list[tuple[str, str]]) -> list[tuple[int, int, str, str]]:
    """(first level-12 cell, end cell (exclusive), md5, rel) per file, sorted."""
    spans = []
    for md5, rel in files:
        lo, hi = region_cell_range(region_of(rel))
        spans.append((lo, hi, md5, rel))
    spans.sort()
    return spans


def cells_with_neighbours(dr3_ids: np.ndarray) -> np.ndarray:
    """Level-12 cells of these DR3 sources plus their 8 neighbours (~52"
    each), so a DR4 counterpart just across a cell edge is still covered."""
    from astropy_healpix import HEALPix

    cells = np.asarray(dr3_ids, dtype=np.int64) >> 35
    hp = HEALPix(nside=2 ** HEALPIX_LEVEL, order="nested")
    neighbours = hp.neighbours(cells).ravel()
    return np.unique(np.concatenate([cells, neighbours[neighbours >= 0]]))


def files_for_cells(spans, cells: np.ndarray) -> list[tuple[str, str]]:
    """(md5, rel) of the files whose region holds any of these cells."""
    starts = np.array([s[0] for s in spans], dtype=np.int64)
    ends = np.array([s[1] for s in spans], dtype=np.int64)
    idx = np.searchsorted(starts, cells, side="right") - 1
    inside = (idx >= 0) & (cells < ends[np.clip(idx, 0, None)])
    return [(spans[i][2], spans[i][3]) for i in np.unique(idx[inside])]


def load_new_stars_from_mirror(conn: psycopg.Connection, base_url: str = FLATIRON_NEIGHBOURHOOD_URL,
                               workers: int = DEFAULT_WORKERS, session_factory=_http_session) -> tuple[int, list[str], int]:
    """The weekly step: neighbourhood rows for stars added since the last
    run (a DR3 id, no rows, no decision), from just the mirror files that
    can hold them. Returns (rows inserted, failed paths, stars marked
    no_counterpart). Stars still without rows are marked no_counterpart
    only if every file loaded -- otherwise they stay pending for next time."""
    targets = pending_dr3_ids(conn)
    if len(targets) == 0:
        logger.info("no new stars without DR4 neighbourhood rows")
        return 0, [], 0
    session = _per_thread(session_factory)
    spans = region_spans(list_mirror_files(base_url, session()))
    todo = files_for_cells(spans, cells_with_neighbours(targets))
    stamp = time.strftime("%Y-%m-%dT%H:%M:%S")
    logger.info("%d new star(s) -> %d mirror file(s)", len(targets), len(todo))
    loaded, failed = _load_mirror_files(conn, base_url, todo, targets, workers, session,
                                        key_for=lambda rel: f"new-stars {stamp} {rel}")
    marked = 0
    if not failed:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE stars s SET dr4_match_status = 'no_counterpart', dr4_n_probable = 0, dr4_checked_at = now() "
                "WHERE s.gaia_source_id = ANY(%s) AND s.dr4_checked_at IS NULL "
                "AND NOT EXISTS (SELECT 1 FROM gaia_dr3_dr4_neighbourhood n WHERE n.dr3_source_id = s.gaia_source_id)",
                ([int(i) for i in targets],),
            )
            marked = cur.rowcount
    logger.info("new stars: %d rows inserted, %d marked no_counterpart, %d file(s) failed", loaded, marked, len(failed))
    return loaded, failed, marked


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", choices=("flatiron", "tap", "files"), required=True)
    parser.add_argument("files", nargs="*", help="bulk CSV(.gz) paths or URLs (--source files)")
    parser.add_argument("--mirror-url", default=FLATIRON_NEIGHBOURHOOD_URL,
                        help="dr3_neighbourhood table directory on the mirror (--source flatiron)")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help="parallel downloads (--source flatiron)")
    parser.add_argument("--limit-files", type=int, default=None, help="stop after this many files (--source flatiron)")
    parser.add_argument("--new-stars", action="store_true",
                        help="(--source flatiron) only stars with no rows and no DR4 decision yet, from just the "
                             "files covering them; marks those with no neighbour no_counterpart. The weekly step.")
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE, help="DR3 ids per TAP job")
    parser.add_argument("--limit-chunks", type=int, default=None, help="stop after this many TAP jobs")
    parser.add_argument("--anonymous", action="store_true",
                        help="don't log in to the Gaia archive (anonymous users share one 50-job queue)")
    args = parser.parse_args(argv)

    failed: list[str] = []
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        if args.source == "flatiron" and args.new_stars:
            loaded, failed, _ = load_new_stars_from_mirror(conn, args.mirror_url, args.workers)
        elif args.source == "flatiron":
            loaded, failed = load_from_mirror(conn, args.mirror_url, args.workers, args.limit_files)
        elif args.source == "tap":
            loaded = load_via_tap(conn, args.chunk_size, args.limit_chunks, login=not args.anonymous)
        else:
            if not args.files:
                parser.error("--source files needs at least one file path or URL")
            loaded = load_from_files(conn, args.files)
    logger.info("done: %d neighbourhood rows loaded", loaded)
    if failed:
        logger.error("%d file(s) failed and were not loaded (re-run to retry): %s", len(failed), ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
