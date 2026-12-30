from datetime import date

import duckdb
import pytest
from astropy import units as u

from ingest import add_star
from scripts import reprocess_target_name_ids as reprocess
from sync import matcher, target_ids
from sync.base import RawObservation
from sync.target_ids import TargetId
from tests.test_matcher import _insert_star

BH15 = 4144158418573343744  # Gaia BH15, and where FEROS recorded it on 2025-05-22
BH15_RA, BH15_DEC = 270.82126, -17.47511
FEROS_RA, FEROS_DEC = 270.792777, -17.46382
# In conftest's cleanup range, so tests may insert it.
TEST_ID = 900000000000000123


@pytest.fixture(autouse=True)
def _clean_up(request):
    """conftest cleans before each test, not after; test_webapp_routes, which
    runs next, counts whatever is left."""
    conn = request.getfixturevalue("conn") if "conn" in request.fixturenames else None
    yield
    if conn is not None:
        conn.rollback()
        conn.execute("DELETE FROM spectroscopy_holdings WHERE archive_code IN ('eso', 'noirlab')")
        conn.execute("DELETE FROM stars WHERE gaia_source_id BETWEEN %s AND %s", (TEST_ID, TEST_ID + 10))
        conn.execute("DROP TABLE IF EXISTS reprocess_names_backup, reprocess_names_alias_backup")
        conn.commit()


def _pixel_centre(source_id):
    lon, lat = target_ids._HEALPIX_12.healpix_to_lonlat([source_id >> 35])
    return float(lon.to_value(u.deg)[0]), float(lat.to_value(u.deg)[0])


@pytest.mark.parametrize("name, expected", [
    ("feh_TARG4144158418573343744", TargetId(BH15, None, False)),
    ("4144158418573343744M", TargetId(BH15, None, False)),
    ("DR3_TARG4144158418573343744", TargetId(BH15, 3, True)),
    ("Gaia_DR2_4144158418573343744", TargetId(BH15, 2, True)),
    ("GAIA DR4 4144158418573343744", TargetId(BH15, 4, True)),
    ("GAIA4144158418573343744", TargetId(BH15, None, True)),
    ("HD 128620", None),
    (None, None),
    ("4144158418573343744 4235627310590648832", None),  # which one?
    ("41441584185733437441234", None),
    ("9999999999999999999", None),  # no such pixel
])
def test_parse(name, expected):
    assert target_ids.parse(name) == expected


def test_position_check():
    assert target_ids.usable_id(f"feh_TARG{BH15}", FEROS_RA, FEROS_DEC).source_id == BH15
    assert target_ids.usable_id(f"feh_TARG{BH15}", FEROS_RA, FEROS_DEC + 1) is None
    # An SDSS objID is as long as a source_id, but points somewhere else.
    assert target_ids.usable_id("1237679562834968871", 350.0, 10.0) is None


def test_no_position_needs_a_gaia_label():
    assert target_ids.usable_id(f"GAIA_DR2_{BH15}  700", None, None).source_id == BH15
    assert target_ids.usable_id(str(BH15), None, None) is None
    assert target_ids.usable_id(str(BH15), 0.0, -99.0) is None


def test_limit_is_the_name_match_limit():
    assert target_ids.POSITION_LIMIT_ARCSEC == matcher.NAME_MATCH_SANITY_RADIUS_ARCSEC


def _record(obs_id, name, ra, dec, instrument="FEROS"):
    return RawObservation(archive_obs_id=obs_id, archive_url="http://example.test", instrument=instrument,
                          obs_date=date(2025, 5, 22), ra=ra, dec=dec, raw_target_name=name)


def _holding(conn, obs_id, archive="eso"):
    return conn.execute(
        "SELECT s.gaia_source_id, h.match_method, h.match_status FROM spectroscopy_holdings h "
        "LEFT JOIN stars s USING (star_id) WHERE archive_code = %s AND archive_obs_id = %s", (archive, obs_id)).fetchone()


def _add_eso(conn):
    conn.execute("INSERT INTO archives (archive_code, display_name) VALUES ('eso', 'ESO') ON CONFLICT DO NOTHING")


def test_id_beats_the_neighbour_nearest_the_recorded_position(conn):
    """The original failure: FEROS records positions ~90" off, so a tracked
    neighbour was the only star in its 100" radius."""
    _add_eso(conn)
    ra, dec = _pixel_centre(TEST_ID)
    with conn.cursor() as cur:
        _insert_star(cur, TEST_ID, ra, dec)
        _insert_star(cur, TEST_ID + 1, ra, dec + 100 / 3600)
    conn.commit()
    matcher.match_records(conn, "eso", [_record("t1", f"feh_TARG{TEST_ID}", ra, dec + 95 / 3600)])
    assert _holding(conn, "t1") == (TEST_ID, "name_resolved", "matched")


def test_untracked_id_is_not_given_to_a_neighbour(conn):
    """noirlab/CHIRON is matched within 60", but not if the name says the
    target is a star we don't have."""
    conn.execute("INSERT INTO archives (archive_code, display_name) VALUES ('noirlab', 'NOIRLab') ON CONFLICT DO NOTHING")
    ra, dec = _pixel_centre(TEST_ID)
    with conn.cursor() as cur:
        _insert_star(cur, TEST_ID + 1, ra, dec + 40 / 3600)
    conn.commit()
    matcher.match_records(conn, "noirlab", [_record("t2", f"feh_TARG{TEST_ID}", ra, dec, "CHIRON"),
                                            _record("t3", "some other name", ra, dec, "CHIRON")])
    assert _holding(conn, "t2", "noirlab") == (None, "positional_easy_match", "skipped")
    assert _holding(conn, "t3", "noirlab")[0] == TEST_ID + 1  # unchanged without an id


def _fake_gaia(monkeypatch, known):
    def fetch(chunk):
        return [dict(gaia_source_id=i, ra=known[i][0], dec=known[i][1], ref_epoch=2016.0, pmra=0, pmdec=0,
                     parallax=None, phot_g_mean_mag=12.0, phot_bp_mean_mag=None, phot_rp_mean_mag=None,
                     has_rvs=False, has_xp_continuous=False) for i in chunk if i in known]
    monkeypatch.setattr(add_star, "_fetch_astrometry_online", fetch)


def test_discovery_tracks_the_named_star_without_simbad(conn, monkeypatch):
    _add_eso(conn)
    ra, dec = _pixel_centre(TEST_ID)
    _fake_gaia(monkeypatch, {TEST_ID: (ra, dec)})
    asked = []
    monkeypatch.setattr(add_star, "resolve_stellar_gaia_ids_batch", lambda names, unlisted=None: asked.extend(names) or {})
    rec = _record("t4", f"feh_TARG{TEST_ID}", ra, dec)
    notes = add_star.discover_stars(conn, "eso", [rec])
    assert (notes["stars_added"], notes["names_resolved"], asked) == (1, 1, [])
    matcher.match_records(conn, "eso", [rec])
    assert _holding(conn, "t4")[0] == TEST_ID


def test_dr2_id_missing_from_dr3_goes_through_simbad(conn, monkeypatch):
    _add_eso(conn)
    old_id = TEST_ID + 5
    ra, dec = _pixel_centre(old_id)
    _fake_gaia(monkeypatch, {TEST_ID: (ra, dec)})
    monkeypatch.setattr(add_star, "resolve_stellar_gaia_ids_batch",
                        lambda names, unlisted=None: {n: TEST_ID for n in names if n == f"Gaia DR2 {old_id}"})
    rec = _record("t5", f"{old_id}M", ra, dec)
    add_star.discover_stars(conn, "eso", [rec])
    matcher.match_records(conn, "eso", [rec])
    assert _holding(conn, "t5") == (TEST_ID, "name_resolved", "matched")


def test_dr4_id_prefers_the_dr4_column(conn):
    with conn.cursor() as cur:
        _insert_star(cur, TEST_ID, 10, 10)
        _insert_star(cur, TEST_ID + 1, 10, 10)
        cur.execute("UPDATE stars SET gaia_dr4_source_id = %s WHERE gaia_source_id = %s", (TEST_ID, TEST_ID + 1))
    star = dict(conn.execute("SELECT gaia_source_id, star_id FROM stars WHERE gaia_source_id IN (%s, %s)",
                             (TEST_ID, TEST_ID + 1)).fetchall())
    dr4, unlabelled = TargetId(TEST_ID, 4, True), TargetId(TEST_ID, None, False)
    assert target_ids.tracked_stars(conn, [dr4, unlabelled]) == {dr4: star[TEST_ID + 1], unlabelled: star[TEST_ID]}


def test_reprocess_moves_and_attaches(conn, tmp_path, monkeypatch):
    monkeypatch.setattr("scripts.reprocess_resolved_names.PAUSE_S", 0)
    _add_eso(conn)
    ra, dec = _pixel_centre(TEST_ID)
    with conn.cursor() as cur:
        _insert_star(cur, TEST_ID, ra, dec)
        _insert_star(cur, TEST_ID + 1, ra, dec + 60 / 3600)
    wrong = conn.execute("SELECT star_id FROM stars WHERE gaia_source_id = %s", (TEST_ID + 1,)).fetchone()[0]
    for obs_id, star_id, name in (("r1", wrong, f"feh_TARG{TEST_ID}"), ("r2", None, f"{TEST_ID}M"), ("r3", wrong, "x")):
        matcher._upsert_holding(conn.cursor(), "eso", _record(obs_id, name, ra, dec), star_id,
                                "positional_easy_match", "matched" if star_id else "skipped", None)
    conn.commit()
    path = str(tmp_path / "h.parquet")
    db = duckdb.connect()
    db.execute("CREATE TABLE h (id BIGINT, star_id BIGINT, archive_code TEXT, instrument TEXT, match_method TEXT, "
               "raw_target_name TEXT, raw_ra DOUBLE, raw_dec DOUBLE, archive_obs_id TEXT)")
    db.executemany("INSERT INTO h VALUES (?,?,?,?,?,?,?,?,?)", conn.execute(
        "SELECT id, star_id, archive_code, instrument, match_method, raw_target_name, raw_ra, raw_dec, archive_obs_id "
        "FROM spectroscopy_holdings WHERE archive_code = 'eso'").fetchall())
    db.execute(f"COPY h TO '{path}' (FORMAT PARQUET)")

    rows = reprocess.load_candidates(path)
    assert len(reprocess.load_candidates(path, {("eso", "r1")})) == 1  # triage votes are kept
    tracked, dr3, dr4, unknown = reprocess.classify(conn, {r[4] for r in rows})
    assert (len(rows), dr3, dr4, unknown) == (2, set(), set(), set())
    reprocess.attach(conn, [(r[0], r[1], tracked[r[4]]) for r in rows])
    assert [_holding(conn, o)[0] for o in ("r1", "r2", "r3")] == [TEST_ID, TEST_ID, TEST_ID + 1]
    assert reprocess.refresh(conn, rows) == []  # nothing left to do

    # The positional fallback overwrites one of them from memory.
    conn.execute("UPDATE spectroscopy_holdings SET star_id = %s, match_method = 'shitty_positional_match', "
                 "match_status = 'needs_review' WHERE archive_code = 'eso' AND archive_obs_id = 'r2'", (wrong,))
    again = reprocess.refresh(conn, rows)
    assert [r[1] for r in again] == [wrong]
    reprocess.attach(conn, [(r[0], r[1], tracked[r[4]]) for r in again])
    assert _holding(conn, "r2") == (TEST_ID, "name_resolved", "matched")
