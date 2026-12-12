"""ingest.dr4: registering DR4 sources as stars, with DR4-only stars only for
sources that have no DR3 counterpart (step 2 of the Gaia DR4 migration)."""

import numpy as np
import pytest

from conftest import TEST_ID_LOW
from ingest import dr4
from scripts.load_dr3_neighbourhood import region_cell_range

REGION = "8"
R_LO = region_cell_range(REGION)[0] << 35  # first DR4 source_id in the region


def _cleanup(conn):
    with conn.cursor() as cur:
        cur.execute("DELETE FROM stars WHERE gaia_source_id IS NULL AND gaia_dr4_source_id BETWEEN %s AND %s",
                    (R_LO, R_LO + 10_000))
        cur.execute("UPDATE stars SET gaia_dr4_source_id = NULL WHERE gaia_dr4_source_id BETWEEN %s AND %s",
                    (R_LO, R_LO + 10_000))
        cur.execute("DELETE FROM gaia_dr4_source_mirror WHERE source_id BETWEEN %s AND %s", (R_LO, R_LO + 10_000))
        cur.execute("DELETE FROM gaia_source_lite_mirror WHERE source_id BETWEEN %s AND %s",
                    (TEST_ID_LOW, TEST_ID_LOW + 10_000))
    conn.commit()


@pytest.fixture
def rconn(conn):
    _cleanup(conn)
    yield conn
    conn.rollback()
    _cleanup(conn)


class FakeLookup(dr4.Dr3CounterpartLookup):
    """The real lookup logic over an in-memory neighbourhood for one region."""

    def __init__(self, rows):
        super().__init__(fetch_region=lambda md5, rel: self._rows)
        self._rows = (np.array([r[0] for r in rows], dtype=np.int64),
                      np.array([r[1] for r in rows], dtype=np.int64),
                      np.array([r[2] for r in rows], dtype=bool))
        lo, hi = region_cell_range(REGION)
        self._spans = [(0, lo, "m", "data/region=0/x.parquet"), (lo, hi, "m", f"data/region={REGION}/x.parquet")]


def _star(conn, **where):
    (col, val), = where.items()
    return conn.execute(
        f"SELECT star_id, gaia_source_id, gaia_dr4_source_id, dr4_match_status, astrometry_release, ra "
        f"FROM stars WHERE {col} = %s", (val,)
    ).fetchone()


def test_register_dr4_sources_every_path(rconn):
    tracked_dr3 = TEST_ID_LOW + 1      # tracked, its DR4 counterpart is DR4 +1
    untracked_dr3 = TEST_ID_LOW + 2    # in the DR3 mirror but not tracked; DR4 +2
    rconn.execute("INSERT INTO stars (gaia_source_id, ra, dec) VALUES (%s, 1.0, 2.0)", (tracked_dr3,))
    rconn.execute("INSERT INTO stars (gaia_source_id, gaia_dr4_source_id, ra, dec) VALUES (%s, %s, 3.0, 4.0)",
                  (TEST_ID_LOW + 3, R_LO + 3))  # already carries DR4 +3
    rconn.execute("INSERT INTO gaia_source_lite_mirror VALUES (%s, 5.0, 6.0, 1.0, 1.0, 12.0)", (untracked_dr3,))
    rconn.execute("INSERT INTO gaia_dr4_source_mirror VALUES (%s, 7.0, 8.0, 2016.6, NULL, NULL, NULL, 20.5, NULL, NULL, false)",
                  (R_LO + 4,))  # DR4 +4: no DR3 counterpart -> DR4-only
    lookup = FakeLookup([
        (R_LO + 1, tracked_dr3, True),
        (R_LO + 2, untracked_dr3, True),
        (R_LO + 4, 123, False),        # a neighbour, but not a probable match
        (R_LO + 5, 456, False),        # DR4 +5: no counterpart and not in the mirror
        (R_LO + 6, TEST_ID_LOW + 3, False),  # DR4 +6: not probable, but its DR3 neighbour is tracked
    ])
    rconn.execute("INSERT INTO gaia_dr4_source_mirror VALUES (%s, 3.0, 4.0, 2016.6, NULL, NULL, NULL, 9.0, NULL, NULL, true)",
                  (R_LO + 6,))

    got = dr4.register_dr4_sources(rconn, [R_LO + i for i in (1, 2, 3, 4, 5, 6)], lookup)
    rconn.commit()

    assert got[R_LO + 1] == _star(rconn, gaia_source_id=tracked_dr3)[0]
    assert _star(rconn, gaia_source_id=tracked_dr3)[2:4] == (R_LO + 1, "matched")
    s2 = _star(rconn, gaia_source_id=untracked_dr3)
    assert got[R_LO + 2] == s2[0] and s2[2:5] == (R_LO + 2, "matched", "dr3")  # switch happens weekly
    assert got[R_LO + 3] == _star(rconn, gaia_source_id=TEST_ID_LOW + 3)[0]
    s4 = _star(rconn, gaia_dr4_source_id=R_LO + 4)
    assert got[R_LO + 4] == s4[0] and s4[1:6] == (None, R_LO + 4, "dr4_only", "dr4", 7.0)
    assert R_LO + 5 not in got
    # Not a DR4-only star: the tracked DR3 neighbour may be this same object.
    assert R_LO + 6 not in got and _star(rconn, gaia_dr4_source_id=R_LO + 6) is None

    # Registering again reuses the same stars.
    assert dr4.register_dr4_sources(rconn, [R_LO + 4, R_LO + 2], lookup) == {R_LO + 4: got[R_LO + 4],
                                                                              R_LO + 2: got[R_LO + 2]}


def test_dr4_only_star_needs_a_dr4_id():
    # The relaxed CHECK still refuses a Gaia star with neither id.
    import os

    import psycopg

    with psycopg.connect(os.environ.get("DATABASE_URL", "postgresql:///spectra_test")) as c:
        with pytest.raises(psycopg.errors.CheckViolation):
            c.execute("INSERT INTO stars (source_catalog, ra, dec) VALUES ('gaia', 1.0, 2.0)")


def test_lookup_caches_region_files():
    calls = []
    lookup = FakeLookup([(R_LO + 1, 11, True)])
    real = lookup._fetch_region
    lookup._fetch_region = lambda md5, rel: (calls.append(rel), real(md5, rel))[1]
    assert lookup.dr3_counterparts([R_LO + 1, R_LO + 9]) == {R_LO + 1: [11], R_LO + 9: []}
    lookup.dr3_counterparts([R_LO + 1])
    assert lookup.dr3_neighbours([R_LO + 1]) == {R_LO + 1: [11]}
    assert calls == [f"data/region={REGION}/x.parquet"]


def test_lookup_unsorted_rows_with_several_neighbours():
    lookup = FakeLookup([(R_LO + 3, 31, False), (R_LO + 1, 11, True), (R_LO + 3, 32, True),
                         (R_LO + 1, 12, False), (R_LO + 2, 21, False)])
    assert lookup.dr3_counterparts([R_LO + 1, R_LO + 2, R_LO + 3, R_LO + 4]) == {
        R_LO + 1: [11], R_LO + 2: [], R_LO + 3: [32], R_LO + 4: []}
    assert lookup.dr3_neighbours([R_LO + 1, R_LO + 2, R_LO + 3]) == {
        R_LO + 1: [11, 12], R_LO + 2: [21], R_LO + 3: [31, 32]}
