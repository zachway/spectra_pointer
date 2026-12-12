"""Registering Gaia DR4 sources as tracked stars (step 2 of the DR4 migration,
see docs/gaia_dr4_migration.md).

When a matcher picks a DR4 source that isn't tracked yet, register_dr4_sources
turns it into a star, without ever tracking the same object twice:

  1. a star that already carries that DR4 id is reused;
  2. otherwise ESA's DR3 -> DR4 table (gaiadr4.dr3_neighbourhood) is asked
     whether the DR4 source has a probable DR3 counterpart. If it has one,
     the star is the DR3 one: reused if tracked, else registered by its DR3
     id the usual way (ingest.add_star.add_stars_batch, offline); either way
     the DR4 id is attached when the star doesn't have one yet, and the
     weekly scripts.switch_stars_to_dr4 --new-stars gives it DR4 astrometry;
  3. only a DR4 source with no DR3 counterpart becomes a DR4-only star
     (gaia_source_id NULL, dr4_match_status 'dr4_only', astrometry from the
     local gaia_dr4_source_mirror) -- db/migrations/0021_dr4_only_stars.sql.
     Except: if any of its dr3_neighbourhood rows (probable or not) is a
     tracked star, it isn't registered at all. That star may be this same
     object without a DR4 id (ESA flags no probable match for many bright
     stars, observed 2026-12-11), so a DR4-only star could track it twice.
     The DR3 side only vetoes here; it never picks the star.

The DR3 counterpart lookup reads dr3_neighbourhood from the Flatiron mirror.
Its files are partitioned by *DR4* source_id (region = nested HEALPix cell,
see scripts.load_dr3_neighbourhood), so a DR4 id maps straight to the one
file holding its rows; files are cached per process, since a matcher works
through the sky cell by cell.
"""

from __future__ import annotations

import logging
import os
import tempfile
from collections import OrderedDict

import numpy as np
import psycopg

logger = logging.getLogger(__name__)

DEFAULT_CACHED_FILES = 32

DR4_ONLY_INSERT_SQL = """
INSERT INTO stars (source_catalog, gaia_source_id, gaia_dr4_source_id, ra, dec, ref_epoch, pmra, pmdec,
                   parallax, phot_g_mean_mag, phot_bp_mean_mag, phot_rp_mean_mag,
                   astrometry_release, dr4_match_status, dr4_n_probable, dr4_checked_at)
SELECT 'gaia', NULL, m.source_id, m.ra, m.dec, m.ref_epoch, m.pmra, m.pmdec,
       m.parallax, m.phot_g_mean_mag, m.phot_bp_mean_mag, m.phot_rp_mean_mag,
       'dr4', 'dr4_only', 0, now()
FROM gaia_dr4_source_mirror m
WHERE m.source_id = %s
LIMIT 1
ON CONFLICT (gaia_dr4_source_id) WHERE gaia_dr4_source_id IS NOT NULL DO NOTHING
RETURNING star_id
"""


class Dr3CounterpartLookup:
    """DR4 source_id -> its probable DR3 counterparts (dr3_counterparts), or
    every DR3 neighbour (dr3_neighbours), from ESA's dr3_neighbourhood on the
    Flatiron mirror. `fetch_region(md5, rel)` can be
    replaced in tests; it returns (dr4 ids, dr3 ids, probable flags) arrays."""

    def __init__(self, base_url: str | None = None, session_factory=None, cached_files: int = DEFAULT_CACHED_FILES,
                 fetch_region=None):
        from scripts import load_dr3_neighbourhood as nb

        self._nb = nb
        self.base_url = base_url or nb.FLATIRON_NEIGHBOURHOOD_URL
        self._session_factory = session_factory or nb._http_session
        self._session = None
        self._spans = None
        self._cache: OrderedDict[str, tuple[np.ndarray, np.ndarray, np.ndarray]] = OrderedDict()
        self._cached_files = cached_files
        self._fetch_region = fetch_region or self._download_region

    def _session_(self):
        if self._session is None:
            self._session = self._session_factory()
        return self._session

    def _region_spans(self):
        if self._spans is None:
            self._spans = self._nb.region_spans(self._nb.list_mirror_files(self.base_url, self._session_()))
        return self._spans

    def _download_region(self, md5: str, rel: str):
        import duckdb

        with tempfile.TemporaryDirectory(prefix="dr3nb_") as tmp:
            path = os.path.join(tmp, "f.parquet")
            self._nb.download_checked(self._session_(), f"{self.base_url}/{rel}", md5, path)
            cols = duckdb.connect().execute(
                "SELECT source_id, dr3_source_id, probable_match FROM read_parquet(?)", [path]
            ).fetchnumpy()
        return (np.asarray(cols["source_id"], dtype=np.int64), np.asarray(cols["dr3_source_id"], dtype=np.int64),
                np.asarray(cols["probable_match"]))

    def _tables(self, md5: str, rel: str) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """One region file's rows as (dr4, dr3, probable) arrays sorted by DR4
        id. Plain arrays, not dicts of Python ints: a region holds ~1M rows,
        and dicts for 32 cached files grew a --propose-starred run to 12 GB
        (2026-12-12), which got an export on morgan OOM-killed beside it."""
        if rel in self._cache:
            self._cache.move_to_end(rel)
            return self._cache[rel]
        dr4, dr3, probable = self._fetch_region(md5, rel)
        dr4 = np.asarray(dr4, dtype=np.int64)
        order = np.argsort(dr4, kind="stable")
        self._cache[rel] = (dr4[order], np.asarray(dr3, dtype=np.int64)[order],
                            np.asarray(probable, dtype=bool)[order])
        while len(self._cache) > self._cached_files:
            self._cache.popitem(last=False)
        return self._cache[rel]

    def dr3_counterparts(self, dr4_ids) -> dict[int, list[int]]:
        """DR4 id -> list of probable DR3 counterpart ids (empty if none)."""
        return self._lookup(dr4_ids, probable_only=True)

    def dr3_neighbours(self, dr4_ids) -> dict[int, list[int]]:
        """DR4 id -> every DR3 id in its dr3_neighbourhood rows, probable or not."""
        return self._lookup(dr4_ids, probable_only=False)

    def _lookup(self, dr4_ids, probable_only: bool) -> dict[int, list[int]]:
        ids = np.asarray(sorted(set(int(i) for i in dr4_ids)), dtype=np.int64)
        out: dict[int, list[int]] = {int(i): [] for i in ids}
        if len(ids) == 0:
            return out
        spans = self._region_spans()
        starts = np.array([s[0] for s in spans], dtype=np.int64)
        which = np.searchsorted(starts, ids >> 35, side="right") - 1
        for w in np.unique(which):
            lo, hi, md5, rel = spans[w]
            dr4, dr3, probable = self._tables(md5, rel)
            mine = ids[which == w]
            left = np.searchsorted(dr4, mine, side="left")
            right = np.searchsorted(dr4, mine, side="right")
            for i, a, b in zip(mine, left, right):
                keep = probable[a:b] if probable_only else slice(None)
                out[int(i)] = [int(d) for d in dr3[a:b][keep]]
        return out


def register_dr4_sources(conn: psycopg.Connection, dr4_ids, lookup: Dr3CounterpartLookup) -> dict[int, int]:
    """Make each DR4 source a tracked star (see module docstring). Returns
    DR4 id -> star_id for every id that could be registered (a DR4-only
    source missing from gaia_dr4_source_mirror can't be, and is left out).
    Commits nothing itself: the caller's transaction covers it."""
    from ingest.add_star import add_stars_batch

    ids = sorted(set(int(i) for i in dr4_ids))
    result: dict[int, int] = {}
    if not ids:
        return result
    with conn.cursor() as cur:
        cur.execute("SELECT gaia_dr4_source_id, star_id FROM stars WHERE gaia_dr4_source_id = ANY(%s)", (ids,))
        result.update({r[0]: r[1] for r in cur.fetchall()})
    remaining = [i for i in ids if i not in result]
    if not remaining:
        return result

    counterparts = lookup.dr3_counterparts(remaining)
    with conn.cursor() as cur:
        for dr4_id in remaining:
            dr3_ids = counterparts.get(dr4_id, [])
            if dr3_ids:
                cur.execute("SELECT star_id, gaia_source_id FROM stars WHERE gaia_source_id = ANY(%s) "
                            "ORDER BY star_id LIMIT 1", (dr3_ids,))
                row = cur.fetchone()
                if row is None:
                    add_stars_batch(conn, [dr3_ids[0]], offline=True)
                    cur.execute("SELECT star_id, gaia_source_id FROM stars WHERE gaia_source_id = %s", (dr3_ids[0],))
                    row = cur.fetchone()
                if row is None:
                    logger.warning("DR4 %d: DR3 counterpart %d isn't in the local DR3 mirror; not registered",
                                   dr4_id, dr3_ids[0])
                    continue
                star_id = row[0]
                # Attach the DR4 id unless the star already has one (e.g. it's
                # the primary of a DR4 split); the weekly switch then gives it
                # DR4 astrometry.
                cur.execute(
                    "UPDATE stars SET gaia_dr4_source_id = %s, dr4_match_status = 'matched', dr4_n_probable = 1, "
                    "dr4_checked_at = now() WHERE star_id = %s AND gaia_dr4_source_id IS NULL "
                    "AND NOT EXISTS (SELECT 1 FROM stars o WHERE o.gaia_dr4_source_id = %s)",
                    (dr4_id, star_id, dr4_id),
                )
                result[dr4_id] = star_id
            else:
                neighbours = lookup.dr3_neighbours([dr4_id]).get(dr4_id, [])
                if neighbours:
                    cur.execute("SELECT star_id FROM stars WHERE gaia_source_id = ANY(%s) LIMIT 1", (neighbours,))
                    if cur.fetchone() is not None:
                        logger.debug("DR4 %d: no probable DR3 counterpart, but a DR3 neighbour is tracked; "
                                     "not registered", dr4_id)
                        continue
                cur.execute(DR4_ONLY_INSERT_SQL, (dr4_id,))
                row = cur.fetchone()
                if row is None:  # lost a race to another registration, or not in the mirror
                    cur.execute("SELECT star_id FROM stars WHERE gaia_dr4_source_id = %s", (dr4_id,))
                    row = cur.fetchone()
                if row is None:
                    logger.warning("DR4 %d: no DR3 counterpart and not in gaia_dr4_source_mirror; not registered",
                                   dr4_id)
                    continue
                result[dr4_id] = row[0]
    return result
