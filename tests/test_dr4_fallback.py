"""The positional fallback on the Gaia DR4 mirror (step 2 of the DR4
migration): DR4 candidate pool with per-source epochs, pool sources that are
already-tracked stars collapse into them, and untracked winners are
registered through ingest.dr4 (DR3 counterpart first, DR4-only otherwise)."""

from datetime import date

import pytest

from conftest import TEST_ID_LOW
from sync import positional_fallback
from sync.base import RawObservation
from sync.positional_fallback import run_shitty_positional_match

BASE = (8 * 4 ** 12) << 35  # DR4 ids in HEALPix base pixel 8 (synthetic)
DR4_NEW = BASE + 11          # no DR3 counterpart -> DR4-only star
DR4_TRACKED = BASE + 12      # an already-tracked star's DR4 id
DR4_WITH_DR3 = BASE + 13     # DR3 counterpart exists, not tracked yet
DR3_OF_13 = TEST_ID_LOW + 61
TRACKED_DR3 = TEST_ID_LOW + 60
NORTH_5 = 20.0 + 5.0 / 3600.0  # 5" north of the record


class FakeLookup:
    def __init__(self, mapping, neighbours=None):
        self.mapping = mapping
        self.neighbours = neighbours or {}

    def dr3_counterparts(self, ids):
        return {int(i): self.mapping.get(int(i), []) for i in ids}

    def dr3_neighbours(self, ids):
        return {int(i): self.mapping.get(int(i), []) + self.neighbours.get(int(i), []) for i in ids}


@pytest.fixture
def dr4conn(conn, monkeypatch):
    monkeypatch.setattr(positional_fallback, "gaia_release_for_fallback", lambda c: "dr4")
    monkeypatch.setattr(positional_fallback, "Dr3CounterpartLookup", lambda: FakeLookup({DR4_WITH_DR3: [DR3_OF_13]}))
    yield conn
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute("DELETE FROM spectroscopy_holdings WHERE archive_code = 'unit_test'")
        cur.execute("DELETE FROM stars WHERE gaia_source_id IS NULL AND gaia_dr4_source_id BETWEEN %s AND %s",
                    (BASE, BASE + 100))
        cur.execute("UPDATE stars SET gaia_dr4_source_id = NULL WHERE gaia_dr4_source_id BETWEEN %s AND %s",
                    (BASE, BASE + 100))
        cur.execute("DELETE FROM gaia_dr4_source_mirror WHERE source_id BETWEEN %s AND %s", (BASE, BASE + 100))
        cur.execute("DELETE FROM gaia_source_lite_mirror WHERE source_id = %s", (DR3_OF_13,))
    conn.commit()


def _record(obs_id):
    return RawObservation(archive_obs_id=obs_id, archive_url=f"http://example.test/{obs_id}",
                          ra=50.0, dec=20.0, obs_date=date(2020, 1, 1))


def _holding_star(conn, obs_id):
    return conn.execute(
        "SELECT s.gaia_source_id, s.gaia_dr4_source_id, s.dr4_match_status, h.match_status, h.theta_arcsec "
        "FROM spectroscopy_holdings h JOIN stars s ON s.star_id = h.star_id "
        "WHERE h.archive_code = 'unit_test' AND h.archive_obs_id = %s", (obs_id,),
    ).fetchone()


def test_untracked_dr4_source_without_dr3_counterpart_becomes_a_dr4_only_star(dr4conn, monkeypatch):
    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool",
                        lambda pixels, release="dr3": [(DR4_NEW, 50.0, NORTH_5, 0.0, 0.0, 10.0, 2016.61)])
    dr4conn.execute("INSERT INTO gaia_dr4_source_mirror VALUES (%s, 50.0, %s, 2016.61, NULL, NULL, NULL, 10.0, "
                    "NULL, NULL, false)", (DR4_NEW, NORTH_5))
    dr4conn.commit()
    counts = run_shitty_positional_match(dr4conn, {"unit_test": [_record("dr4-1")]})
    assert counts["shitty_matched"] == 1
    gaia_dr3, gaia_dr4, status, h_status, theta = _holding_star(dr4conn, "dr4-1")
    assert (gaia_dr3, gaia_dr4, status, h_status) == (None, DR4_NEW, "dr4_only", "needs_review")
    assert theta == pytest.approx(5.0)


def test_pool_source_that_is_a_tracked_star_collapses_into_it(dr4conn, monkeypatch):
    dr4conn.execute(
        "INSERT INTO stars (gaia_source_id, gaia_dr4_source_id, ra, dec, ref_epoch, pmra, pmdec, phot_g_mean_mag, "
        "astrometry_release, dr4_match_status, dr4_checked_at) "
        "VALUES (%s, %s, 50.0, %s, 2017.5, 0.0, 0.0, 10.0, 'dr4', 'matched', now())",
        (TRACKED_DR3, DR4_TRACKED, NORTH_5),
    )
    dr4conn.commit()
    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool",
                        lambda pixels, release="dr3": [(DR4_TRACKED, 50.0, NORTH_5, 0.0, 0.0, 10.0, 2017.5)])
    counts = run_shitty_positional_match(dr4conn, {"unit_test": [_record("dr4-2")]})
    # One candidate (not the star twice, which would be an ambiguous tie).
    assert counts["shitty_matched"] == 1
    assert _holding_star(dr4conn, "dr4-2")[:2] == (TRACKED_DR3, DR4_TRACKED)
    assert dr4conn.execute("SELECT count(*) FROM stars WHERE gaia_dr4_source_id = %s",
                           (DR4_TRACKED,)).fetchone()[0] == 1


def test_untracked_dr4_source_with_dr3_counterpart_is_registered_through_dr3(dr4conn, monkeypatch):
    dr4conn.execute("INSERT INTO gaia_source_lite_mirror VALUES (%s, 50.0, %s, 0.0, 0.0, 10.0)", (DR3_OF_13, NORTH_5))
    dr4conn.commit()
    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool",
                        lambda pixels, release="dr3": [(DR4_WITH_DR3, 50.0, NORTH_5, 0.0, 0.0, 10.0, 2017.5)])
    counts = run_shitty_positional_match(dr4conn, {"unit_test": [_record("dr4-3")]})
    assert counts["shitty_matched"] == 1
    gaia_dr3, gaia_dr4, status, _, _ = _holding_star(dr4conn, "dr4-3")
    assert (gaia_dr3, gaia_dr4, status) == (DR3_OF_13, DR4_WITH_DR3, "matched")


def test_dr3_only_star_does_not_compete_with_its_own_dr4_source(dr4conn, monkeypatch):
    # A tracked Gaia star with no DR4 id (ESA flagged no probable match) next
    # to its own DR4 source: the DR4 match sees only the DR4 source -- not
    # the same object twice, a 0-mag tie. The winner has no probable DR3
    # counterpart, but its DR3 neighbour is the tracked star, so it isn't
    # registered as a DR4-only duplicate: the holding waits for review.
    dr4conn.execute(
        "INSERT INTO stars (gaia_source_id, ra, dec, ref_epoch, pmra, pmdec, phot_g_mean_mag, astrometry_release, "
        "dr4_match_status) VALUES (%s, 50.0, %s, 2016.0, 0.0, 0.0, 8.5, 'dr3', 'no_probable_match')",
        (TRACKED_DR3, NORTH_5),
    )
    dr4conn.execute("INSERT INTO gaia_dr4_source_mirror VALUES (%s, 50.0, %s, 2017.5, 0, 0, NULL, 8.48, "
                    "NULL, NULL, true)", (DR4_NEW, NORTH_5))
    dr4conn.commit()
    monkeypatch.setattr(positional_fallback, "Dr3CounterpartLookup",
                        lambda: FakeLookup({}, neighbours={DR4_NEW: [TRACKED_DR3]}))
    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool",
                        lambda pixels, release="dr3": [(DR4_NEW, 50.0, NORTH_5, 0.0, 0.0, 8.48, 2017.5)])
    picked = []
    real_pick = positional_fallback.pick_best_candidate
    monkeypatch.setattr(positional_fallback, "pick_best_candidate",
                        lambda a, c: (picked.append(c), real_pick(a, c))[1])
    run_shitty_positional_match(dr4conn, {"unit_test": [_record("dr4-4")]})
    assert [(c.star_id, c.gaia_dr4_source_id) for c in picked[0]] == [(None, DR4_NEW)]
    row = dr4conn.execute("SELECT star_id, match_status FROM spectroscopy_holdings "
                          "WHERE archive_code = 'unit_test' AND archive_obs_id = 'dr4-4'").fetchone()
    assert row == (None, "needs_review")
    assert dr4conn.execute("SELECT count(*) FROM stars WHERE gaia_dr4_source_id = %s", (DR4_NEW,)).fetchone()[0] == 0


def test_dr4_pool_is_gaia_source_only_unless_asked(conn, monkeypatch):
    pix = 150_000
    lo, _ = positional_fallback._healpix_source_id_range(pix)
    good, other = lo + 1, lo + 2
    conn.execute("DELETE FROM gaia_dr4_source_mirror WHERE source_id IN (%s, %s)", (good, other))
    conn.execute("INSERT INTO gaia_dr4_source_mirror VALUES (%s, 1.0, 2.0, 2017.5, 0, 0, NULL, 15.0, NULL, NULL, true), "
                 "(%s, 1.0, 2.0, 2016.6, NULL, NULL, NULL, 19.0, NULL, NULL, false)", (good, other))
    conn.commit()
    try:
        monkeypatch.delenv("SHITTY_MATCH_DR4_POOL", raising=False)
        assert [r[0] for r in positional_fallback._gaia_healpix_pool([pix], "dr4")] == [good]
        monkeypatch.setenv("SHITTY_MATCH_DR4_POOL", "all")
        assert sorted(r[0] for r in positional_fallback._gaia_healpix_pool([pix], "dr4")) == [good, other]
    finally:
        conn.execute("DELETE FROM gaia_dr4_source_mirror WHERE source_id IN (%s, %s)", (good, other))
        conn.commit()


def test_release_choice(conn, monkeypatch):
    monkeypatch.delenv("SHITTY_MATCH_GAIA_RELEASE", raising=False)
    conn.execute("DELETE FROM gaia_dr4_source_mirror_load_log")
    conn.commit()
    assert positional_fallback.gaia_release_for_fallback(conn) == "dr3"  # mirror incomplete
    monkeypatch.setattr(positional_fallback, "DR4_MIRROR_REGIONS", 1)
    conn.execute("INSERT INTO gaia_dr4_source_mirror_load_log (region, row_count, star_rows) VALUES ('x', 0, 0)")
    conn.commit()
    try:
        assert positional_fallback.gaia_release_for_fallback(conn) == "dr4"
        monkeypatch.setenv("SHITTY_MATCH_GAIA_RELEASE", "dr3")
        assert positional_fallback.gaia_release_for_fallback(conn) == "dr3"
    finally:
        conn.execute("DELETE FROM gaia_dr4_source_mirror_load_log")
        conn.commit()
