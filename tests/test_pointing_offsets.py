import json
from datetime import date, timedelta

import duckdb
import numpy as np
import pytest

from scripts import rematch_pointing_offsets as rematch
from scripts import update_pointing_offsets as update
from sync import pointing_offsets as po
from sync import positional_fallback
from sync.base import RawObservation
from tests.test_matcher import _insert_star

DAY = date(2025, 5, 22)
WEEK = po.week_of(DAY)
OFFSET = (-85.0, 38.0)  # FEROS in 2025
TEST_ID = 900000000000000200


@pytest.fixture
def db(conn):
    conn.execute("INSERT INTO archives (archive_code, display_name) VALUES ('eso', 'ESO') ON CONFLICT DO NOTHING")
    conn.execute("DELETE FROM pointing_offsets")
    conn.commit()
    yield conn
    conn.rollback()
    conn.execute("DELETE FROM pointing_offsets")
    conn.execute("DELETE FROM spectroscopy_holdings WHERE archive_code IN ('eso', 'eso_raw')")
    conn.execute("DELETE FROM stars WHERE gaia_source_id BETWEEN %s AND %s", (TEST_ID, TEST_ID + 50))
    conn.execute("DROP TABLE IF EXISTS pointing_rematch_backup")
    conn.commit()


def _recorded(ra, dec, offset=OFFSET):
    """Where the instrument would say a star at (ra, dec) is."""
    return ra + offset[0] / 3600 / np.cos(np.radians(dec)), dec + offset[1] / 3600


def test_week_of():
    assert po.week_of(date(1970, 1, 5)) == 0
    assert po.week_of(date(1970, 1, 11)) == 0
    assert po.week_of(date(1970, 1, 12)) == 1
    assert po.week_of(date(1970, 1, 4)) == -1


@pytest.mark.parametrize("ra, dec", [(100.0, 0.0), (270.8, -61.0), (0.001, 20.0), (359.999, 80.0)])
def test_shift_undoes_the_offset(ra, dec):
    got = po.shift(*_recorded(ra, dec), *OFFSET)
    assert ((got[0] - ra + 180) % 360 - 180) * 3600 == pytest.approx(0, abs=0.01)
    assert got[1] == pytest.approx(dec, abs=1e-6)


def test_estimate_counts_each_star_once():
    # Ten stars at the real offset, one observed 200 times somewhere else.
    stars = np.array([*range(10), *[99] * 200])
    offsets = np.array([OFFSET] * 10 + [(300.0, 300.0)] * 200)
    rows = {r[0]: r for r in po.estimate(np.full(210, WEEK), stars, offsets)}
    assert sorted(rows) == [WEEK + d for d in range(-2, 3)]  # usable two weeks past the last spectrum
    assert rows[WEEK][1:3] == pytest.approx(OFFSET)
    assert rows[WEEK][4] == 11


def test_estimate_needs_enough_stars():
    n = po.MIN_STARS - 1
    assert po.estimate(np.full(50, WEEK), np.arange(50) % n, np.zeros((50, 2))) == []
    assert po.estimate(np.array([]), np.array([]), np.zeros((0, 2))) == []


def test_only_real_tight_offsets_are_used():
    model = po.OffsetModel([("eso/FEROS", WEEK, *OFFSET, 8.0), ("eso/EMMI", WEEK, 6.0, 6.0, 9.0), ("eso/UVES", WEEK, 1.0, 1.0, 0.2)])
    ra, dec = _recorded(270.8, -17.5)
    for archive in ("eso", "eso_raw"):  # one model for the raw and reduced copies
        assert model.corrected(archive, "FEROS", DAY, ra, dec) == pytest.approx((270.8, -17.5), abs=1e-6)
    assert model.corrected("eso", "EMMI", DAY, ra, dec) is None
    assert model.corrected("eso", "UVES", DAY, ra, dec) is None
    assert model.corrected("eso", "FEROS", DAY + timedelta(weeks=1), ra, dec) is None
    assert model.corrected("eso", None, DAY, ra, dec) is None


def test_usually_off_instrument_waits_for_an_estimate():
    rows = [("eso/FEROS", WEEK - i, *OFFSET, 8.0) for i in range(12)]
    rows += [("eso/HARPS", WEEK - i, 8.0, 0.0, 3.0) for i in range(12)]  # small: the 60" search copes
    model = po.OffsetModel(rows)
    later = DAY + timedelta(weeks=8)
    assert model.on_hold("eso_raw", "FEROS", later)
    assert not model.on_hold("eso_raw", "FEROS", DAY)
    assert not model.on_hold("eso", "HARPS", later)
    assert not po.OffsetModel(rows[:3]).on_hold("eso", "FEROS", later)


def _save(conn, rows):
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO pointing_offsets (instrument_key, week, dra_arcsec, ddec_arcsec, scatter_arcsec, n_stars) "
                        "VALUES (%s, %s, %s, %s, %s, 20)", rows)
    conn.commit()


def _record(obs_id, ra, dec, day=DAY):
    return RawObservation(archive_obs_id=obs_id, archive_url="http://example.test", instrument="FEROS",
                          obs_date=day, ra=ra, dec=dec, raw_target_name="no such name")


def test_fallback_searches_the_corrected_position(db, monkeypatch):
    ra, dec = 140.0, -35.0
    rec_ra, rec_dec = _recorded(ra, dec)
    with db.cursor() as cur:
        _insert_star(cur, TEST_ID, ra, dec)            # the target, 93" from the recorded position
        _insert_star(cur, TEST_ID + 1, rec_ra, rec_dec)  # a neighbour right on it
        cur.execute("UPDATE stars SET phot_g_mean_mag = 10 WHERE gaia_source_id IN (%s, %s)", (TEST_ID, TEST_ID + 1))
    _save(db, [("eso/FEROS", WEEK - i, *OFFSET, 8.0) for i in range(12)])
    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool", lambda *a: [])
    positional_fallback.run_shitty_positional_match(
        db, {"eso_raw": [_record("p1", rec_ra, rec_dec), _record("p2", rec_ra, rec_dec, DAY + timedelta(weeks=8))]})
    rows = db.execute("SELECT archive_obs_id, gaia_source_id, raw_ra, raw_dec, theta_arcsec, match_status FROM spectroscopy_holdings "
                      "JOIN stars USING (star_id) WHERE archive_code = 'eso_raw'").fetchall()
    # p2 has no estimate for its week, so nothing is written for it.
    assert [(r[0], r[1], r[5]) for r in rows] == [("p1", TEST_ID, "needs_review")]
    assert rows[0][2:4] == (rec_ra, rec_dec)  # the archive's own position is kept
    assert rows[0][4] < 1


def _export(tmp_path, holdings, stars):
    con = duckdb.connect()
    con.execute("CREATE TABLE h (id BIGINT, star_id BIGINT, archive_code TEXT, archive_obs_id TEXT, instrument TEXT, obs_date DATE, "
                "match_method TEXT, match_status TEXT, theta_arcsec REAL, raw_ra DOUBLE, raw_dec DOUBLE)")
    con.executemany("INSERT INTO h VALUES (?,?,?,?,?,?,?,?,?,?,?)", holdings)
    con.execute("CREATE TABLE s (star_id BIGINT, ra DOUBLE, dec DOUBLE, pmra DOUBLE, pmdec DOUBLE, ref_epoch DOUBLE)")
    con.executemany("INSERT INTO s VALUES (?,?,?,?,?,?)", stars)
    con.execute(f"COPY h TO '{tmp_path}/spectroscopy_holdings.parquet' (FORMAT PARQUET)")
    con.execute(f"COPY s TO '{tmp_path}/stars.parquet' (FORMAT PARQUET)")


def test_compute_learns_from_name_matches_only(tmp_path):
    stars = [(i, 10.0 * i + 5, -20.0, 0.0, 0.0, 2016.0) for i in range(30)]
    stars[0] = (0, 5.0, -20.0, 1000.0, 0.0, 2016.0)  # fast: 9.4" by 2025, must not count as offset
    holdings = []
    for i, ra, dec, *_ in stars:
        true_ra = ra + (1.0 * (2025.386 - 2016) / 3600 / np.cos(np.radians(dec)) if i == 0 else 0)
        method = "name_resolved" if i < 10 else "shitty_positional_match"
        offset = OFFSET if i < 10 else (0.0, 0.0)
        holdings.append((i, i, "eso" if i % 2 else "eso_raw", str(i), "FEROS", DAY, method, "matched", None, *_recorded(true_ra, dec, offset)))
    holdings += [(100 + h[0], h[1], "gemini", h[3], "NIFS", *h[5:]) for h in holdings[:10]]
    _export(tmp_path, holdings, stars)
    computed = update.compute(str(tmp_path))
    assert {r[0] for r in computed} == {"eso/FEROS"}  # NIFS is excluded
    rows = {r[1]: r for r in computed}
    assert rows[WEEK][2:4] == pytest.approx(OFFSET, abs=0.05)
    assert rows[WEEK][4] < 0.1 and rows[WEEK][5] == 10
    update.report([], list(rows.values()))


def test_rematch_decides_and_applies(db, tmp_path, monkeypatch):
    monkeypatch.setattr(rematch, "PAUSE_S", 0)
    ra, dec = 140.0, -35.0
    rec = _recorded(ra, dec)
    empty = _recorded(200.0, 10.0)  # nothing at its true position
    with db.cursor() as cur:
        _insert_star(cur, TEST_ID, ra, dec)
        _insert_star(cur, TEST_ID + 1, *rec)
        _insert_star(cur, TEST_ID + 2, *empty)
        cur.execute("UPDATE stars SET gaia_dr4_source_id = gaia_source_id WHERE gaia_source_id = %s", (TEST_ID,))
    star = dict(db.execute("SELECT gaia_source_id, star_id FROM stars WHERE gaia_source_id BETWEEN %s AND %s",
                           (TEST_ID, TEST_ID + 2)).fetchall())
    with db.cursor() as cur:
        for obs, star_id, (r, d), method, status, theta in (
                ("wrong", star[TEST_ID + 1], rec, "positional_easy_match", "matched", 40.0),
                ("none", None, rec, "shitty_positional_match", "needs_review", None),
                ("stray", star[TEST_ID + 2], empty, "positional_easy_match", "matched", 40.0),
                ("tight", star[TEST_ID + 1], rec, "positional_easy_match", "matched", 0.3),
                ("voted", None, rec, "shitty_positional_match", "needs_review", None),
                ("named", star[TEST_ID + 1], rec, "name_resolved", "matched", None)):
            cur.execute("INSERT INTO spectroscopy_holdings (star_id, archive_code, archive_obs_id, archive_url, instrument, obs_date, "
                        "match_method, match_status, theta_arcsec, raw_ra, raw_dec) VALUES (%s,'eso',%s,'u','FEROS',%s,%s,%s,%s,%s,%s)",
                        (star_id, obs, DAY, method, status, theta, r, d))
    db.commit()
    _export(tmp_path, db.execute(
        "SELECT id, star_id, archive_code, archive_obs_id, instrument, obs_date, match_method, match_status, theta_arcsec, raw_ra, raw_dec "
        "FROM spectroscopy_holdings WHERE archive_code = 'eso'").fetchall(), [(1, 1.0, 1.0, 0.0, 0.0, 2016.0)])
    model = po.OffsetModel([("eso/FEROS", WEEK, *OFFSET, 8.0)])
    rows = duckdb.connect().execute(rematch.HOLDINGS_SQL, [f"{tmp_path}/spectroscopy_holdings.parquet"]).fetchall()
    voted = {db.execute("SELECT id FROM spectroscopy_holdings WHERE archive_obs_id = 'voted'").fetchone()[0]}
    groups = rematch.group_holdings(rows, model, voted=voted)
    assert sorted(len(g["holdings"]) for g in groups.values()) == [1, 2]  # one decision for the shared position

    calls = []

    def fake_decide(archive, dec_ra, dec_dec, year, pool, bsc):
        calls.append(dec_ra)
        return (TEST_ID, None, 0.4, "x") if abs(dec_ra - ra) < 0.01 else (None, None, None, "x")
    monkeypatch.setattr(rematch, "decide", fake_decide)
    path = str(tmp_path / "decisions.jsonl")
    rematch.run_decide(db, path, groups, limit=1)
    rematch.run_decide(db, path, groups)
    rematch.run_decide(db, path, groups)
    assert len(calls) == 2  # resumed, nothing decided twice

    decisions = rematch.load_decisions(path)
    changes, counts, _ = rematch.plan(db, decisions, rematch.tracked_by_dr4(db, decisions))
    assert dict(counts) == {"move": 1, "attach": 1, "detach": 1}
    before = _state(db)
    assert rematch.write(db, changes) == 3
    after = _state(db)
    assert after["wrong"] == after["none"] == (TEST_ID, "shitty_positional_match", "needs_review")
    assert after["stray"] == (None, "shitty_positional_match", "needs_review")
    assert {k: after[k] for k in ("tight", "voted", "named")} == {k: before[k] for k in ("tight", "voted", "named")}
    assert rematch.plan(db, decisions, rematch.tracked_by_dr4(db, decisions))[0] == []  # nothing left to write
    assert rematch.undo(db) == 3
    assert _state(db) == before


def _state(conn):
    return {r[0]: r[1:] for r in conn.execute(
        "SELECT archive_obs_id, gaia_source_id, match_method, match_status FROM spectroscopy_holdings "
        "LEFT JOIN stars USING (star_id) WHERE archive_code = 'eso'")}


def test_decide_uses_the_gaia_mirror(db):
    lon, lat = 140.0, -35.0
    pixel = int(rematch._HEALPIX_12.lonlat_to_healpix(lon * rematch.u.deg, lat * rematch.u.deg))
    with db.cursor() as cur:
        cur.execute("INSERT INTO gaia_dr4_source_mirror (source_id, ra, dec, ref_epoch, pmra, pmdec, phot_g_mean_mag, in_gaia_source) VALUES "
                    "(%s, %s, %s, 2016, 0, 0, 9, true), (%s, %s, %s, 2016, 0, 0, 14, true), (%s, %s, %s, 2016, 0, 0, 5, false)",
                    ((pixel << 35) + 1, lon, lat, (pixel << 35) + 2, lon, lat, (pixel << 35) + 3, lon, lat))
    try:
        pool = rematch.patch_pool(db, int(rematch.patch_of(lon, lat)))
        assert len(pool["ids"]) == 2  # not the one outside gaia_source
        dr4_id, star_id, sep, _ = rematch.decide("eso", lon, lat, 2025.4, pool, [])
        assert (dr4_id, star_id) == ((pixel << 35) + 1, None) and sep < 0.1
        assert rematch.decide("eso", lon, lat, 2025.4, pool, [(7, lon, lat, 0.0, 0.0, 2016.0)])[:2] == (None, 7)
    finally:
        db.rollback()


def test_patch_pool_reaches_past_every_edge():
    """A star CONE_ARCSEC from any position in a patch is in its cone."""
    rng = np.random.default_rng(1)
    for ra, dec in zip(rng.uniform(0, 360, 300), np.degrees(np.arcsin(rng.uniform(-1, 1, 300)))):
        lon, lat = rematch._PATCH.healpix_to_lonlat(rematch.patch_of(ra, dec))
        centre = (lon.to_value("deg"), lat.to_value("deg"))
        assert rematch.separation(ra, dec, 2016.0, (*centre, 0, 0, 2016.0)) < rematch._PATCH_REACH_ARCSEC
