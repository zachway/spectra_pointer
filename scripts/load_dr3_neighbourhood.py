"""Load ESA's Gaia DR3 -> DR4 cross-release table (gaiadr4.dr3_neighbourhood)
for the DR3 source_ids we track, into gaia_dr3_dr4_neighbourhood.

Step 1 of the DR4 migration (see db/migrations/0018_gaia_dr4_mapping.sql);
scripts.assign_gaia_dr4_ids then picks one DR4 source_id per star from it.

The full table is ~2.45 billion rows (29 GB) covering all of E/DR3; we
track ~17.6 million DR3 sources, so only their rows are kept. Two sources:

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
    DATABASE_URL=... python3 -m scripts.load_dr3_neighbourhood --source tap --limit-chunks 1
    DATABASE_URL=... python3 -m scripts.load_dr3_neighbourhood --source files https://cdn.gea.esac.esa.int/Gaia/gdr4/.../*.csv.gz
"""

from __future__ import annotations

import argparse
import csv
import getpass
import gzip
import io
import logging
import os
import sys
import time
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


def pending_dr3_ids(conn: psycopg.Connection) -> np.ndarray:
    with conn.cursor() as cur:
        cur.execute(PENDING_IDS_SQL)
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


def insert_rows(conn: psycopg.Connection, rows: list[tuple], chunk_key: str, looked_up_ids=None) -> None:
    """One transaction: the rows plus their load-log entry.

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
    with conn.transaction():
        with conn.cursor() as cur:
            with cur.copy(f"COPY gaia_dr3_dr4_neighbourhood ({', '.join(INSERT_COLUMNS)}) FROM STDIN") as copy:
                for row in rows:
                    copy.write_row(row)
            cur.execute(
                "INSERT INTO gaia_dr3_dr4_neighbourhood_load_log (chunk_key, row_count) VALUES (%s, %s)",
                (chunk_key, len(rows)),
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", choices=("tap", "files"), required=True)
    parser.add_argument("files", nargs="*", help="bulk CSV(.gz) paths or URLs (--source files)")
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE, help="DR3 ids per TAP job")
    parser.add_argument("--limit-chunks", type=int, default=None, help="stop after this many TAP jobs")
    parser.add_argument("--anonymous", action="store_true",
                        help="don't log in to the Gaia archive (anonymous users share one 50-job queue)")
    args = parser.parse_args(argv)

    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        if args.source == "tap":
            loaded = load_via_tap(conn, args.chunk_size, args.limit_chunks, login=not args.anonymous)
        else:
            if not args.files:
                parser.error("--source files needs at least one file path or URL")
            loaded = load_from_files(conn, args.files)
    logger.info("done: %d neighbourhood rows loaded", loaded)
    return 0


if __name__ == "__main__":
    sys.exit(main())
