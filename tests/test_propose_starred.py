"""shitty_positional_match --propose-starred: re-check the fallback's matches
that have a star against the DR4 pool, writing decisions to dr4_rematch and
changing nothing else (step 2, part 4 of the Gaia DR4 migration)."""

from datetime import date

import pytest

from conftest import TEST_ID_LOW
from ingest import dr4 as ingest_dr4
from scripts import shitty_positional_match
from sync import positional_fallback

BASE = (8 * 4 ** 12) << 35  # synthetic DR4 ids
S4, T4, U4, N4 = BASE + 21, BASE + 22, BASE + 23, BASE + 24


class FakeLookup:
    def __init__(self, mapping, neighbours=None):
        self.mapping = mapping
        self.neighbours = neighbours or {}

    def dr3_counterparts(self, ids):
        return {int(i): self.mapping.get(int(i), []) for i in ids}

    def dr3_neighbours(self, ids):
        return {int(i): self.mapping.get(int(i), []) + self.neighbours.get(int(i), []) for i in ids}


@pytest.fixture
def pconn(conn, monkeypatch):
    lookup = FakeLookup({U4: [TEST_ID_LOW + 93]})
    monkeypatch.setattr(positional_fallback, "gaia_release_for_fallback", lambda c: "dr4")
    monkeypatch.setattr(positional_fallback, "Dr3CounterpartLookup", lambda: lookup)
    monkeypatch.setattr(ingest_dr4, "Dr3CounterpartLookup", lambda: lookup)
    yield conn
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute("DELETE FROM spectroscopy_holdings WHERE archive_code = 'unit_test'")
        cur.execute("UPDATE stars SET gaia_dr4_source_id = NULL WHERE gaia_dr4_source_id BETWEEN %s AND %s",
                    (BASE, BASE + 100))
    conn.commit()


def _star(conn, off, ra, dec, dr4_id=None):
    return conn.execute(
        "INSERT INTO stars (gaia_source_id, gaia_dr4_source_id, ra, dec, ref_epoch, pmra, pmdec, phot_g_mean_mag, "
        "astrometry_release) VALUES (%s, %s, %s, %s, 2017.5, 0, 0, 10.0, 'dr4') RETURNING star_id",
        (TEST_ID_LOW + off, dr4_id, ra, dec),
    ).fetchone()[0]


def _holding(conn, obs_id, ra, dec, star_id):
    return conn.execute(
        "INSERT INTO spectroscopy_holdings (star_id, archive_code, archive_obs_id, archive_url, obs_date, "
        "match_method, match_status, raw_ra, raw_dec, theta_arcsec) VALUES (%s, 'unit_test', %s, 'http://x', %s, "
        "'shitty_positional_match', 'needs_review', %s, %s, 5.0) RETURNING id",
        (star_id, obs_id, date(2020, 1, 1), ra, dec),
    ).fetchone()[0]


def test_propose_starred_records_decisions_and_changes_nothing(pconn, monkeypatch):
    s = _star(pconn, 90, 100.0, 10.0, dr4_id=S4)      # holding's own star, also its DR4 winner -> same
    a = _star(pconn, 91, 110.0, 10.5)                   # far-away old star for the next holdings
    t = _star(pconn, 92, 110.0, 10.0, dr4_id=T4)      # a different tracked star -> changed
    u = _star(pconn, 93, 120.0, 11.0)                   # DR3 counterpart of untracked winner U4 -> changed to u
    pconn.commit()
    h_same = _holding(pconn, "ps-same", 100.0, 10.0, s)
    h_changed = _holding(pconn, "ps-changed", 110.0, 10.0, a)
    h_counterpart = _holding(pconn, "ps-counterpart", 120.0, 10.0, a)
    h_dr4only = _holding(pconn, "ps-dr4only", 130.0, 10.0, a)
    h_lost = _holding(pconn, "ps-lost", 140.0, 10.0, a)
    pconn.commit()
    pool = [(S4, 100.0, 10.0, 0.0, 0.0, 10.0, 2017.5), (T4, 110.0, 10.0, 0.0, 0.0, 10.0, 2017.5),
            (U4, 120.0, 10.0, 0.0, 0.0, 10.0, 2017.5), (N4, 130.0, 10.0, 0.0, 0.0, 10.0, 2017.5)]
    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool", lambda pixels, release="dr3": pool)
    n_stars = pconn.execute("SELECT count(*) FROM stars").fetchone()[0]
    before = pconn.execute("SELECT id, star_id, theta_arcsec FROM spectroscopy_holdings "
                           "WHERE archive_code = 'unit_test' ORDER BY id").fetchall()

    shitty_positional_match.run(pconn, only_archives=["unit_test"], propose_starred=True)

    def res(h):
        return pconn.execute("SELECT outcome, old_star_id, new_star_id, new_dr4_source_id FROM dr4_rematch "
                             "WHERE holding_id = %s AND population = 'shitty'", (h,)).fetchone()

    assert res(h_same) == ("same", s, s, None)
    assert res(h_changed) == ("changed", a, t, None)
    assert res(h_counterpart) == ("changed", a, u, None)
    assert res(h_dr4only) == ("changed", a, None, N4)
    assert res(h_lost) == ("lost", a, None, None)
    # Nothing registered, no holding touched.
    assert pconn.execute("SELECT count(*) FROM stars").fetchone()[0] == n_stars
    assert pconn.execute("SELECT id, star_id, theta_arcsec FROM spectroscopy_holdings "
                         "WHERE archive_code = 'unit_test' ORDER BY id").fetchall() == before
    # Resumable: a re-run finds nothing left to check.
    assert shitty_positional_match.run(pconn, only_archives=["unit_test"], propose_starred=True) == {}


def test_dr3_only_old_star_is_validated_not_lost(pconn, monkeypatch):
    # The holding's star has no DR4 id; its own DR4 source wins (not a tie
    # with the DR3 star), is proposed by DR4 id, and the report's DR3 check
    # finds it is the old star's (non-probable) DR3 neighbour.
    from scripts import rematch_dr4

    old = _star(pconn, 94, 150.0, 10.0)
    pconn.execute("UPDATE stars SET astrometry_release = 'dr3' WHERE star_id = %s", (old,))
    pconn.execute("INSERT INTO gaia_dr3_dr4_neighbourhood (dr3_source_id, dr4_source_id, angular_distance, "
                  "magnitude_difference, probable_match) VALUES (%s, %s, 250, 0.02, false)", (TEST_ID_LOW + 94, N4))
    pconn.commit()
    h = _holding(pconn, "ps-dr3only", 150.0, 10.0, old)
    pconn.commit()
    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool",
                        lambda pixels, release="dr3": [(N4, 150.0, 10.0, 0.0, 0.0, 10.0, 2017.5)])
    try:
        shitty_positional_match.run(pconn, only_archives=["unit_test"], propose_starred=True)
        assert pconn.execute("SELECT outcome, new_star_id, new_dr4_source_id FROM dr4_rematch WHERE holding_id = %s "
                             "AND population = 'shitty'", (h,)).fetchone() == ("changed", None, N4)
        assert ("dr3 neighbour, not probable", 1) in rematch_dr4.shitty_dr3_validation(pconn)
    finally:
        pconn.rollback()
        pconn.execute("DELETE FROM gaia_dr3_dr4_neighbourhood WHERE dr4_source_id = %s", (N4,))
        pconn.commit()


def test_propose_starred_needs_the_dr4_mirror(conn, monkeypatch):
    monkeypatch.setattr(positional_fallback, "gaia_release_for_fallback", lambda c: "dr3")
    with pytest.raises(SystemExit, match="DR4 mirror"):
        shitty_positional_match.run(conn, propose_starred=True)
