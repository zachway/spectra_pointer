"""scripts.reprocess_resolved_names: attaching existing holdings whose name
now resolves, without touching the ones it shouldn't, and undoing it."""

import random
from datetime import date

import pytest

from conftest import TEST_ID_LOW
from scripts import reprocess_resolved_names as rr
from sync import matcher
from sync.base import RawObservation

TARGET = TEST_ID_LOW + 501  # in the DR3 mirror, not tracked
WRONG = TEST_ID_LOW + 502   # tracked; the fallback put a spectrum on it
NAMES = {"DODra": (TARGET, 175.9, 71.7)}


@pytest.fixture
def db(conn, monkeypatch):
    monkeypatch.setattr(rr, "PAUSE_S", 0)

    def clean():
        conn.rollback()
        conn.execute("DELETE FROM skip_classifications WHERE archive_code = 'unit_test'")
        conn.execute("DROP TABLE IF EXISTS reprocess_names_backup, reprocess_names_alias_backup")
        conn.execute("DELETE FROM gaia_source_lite_mirror WHERE source_id = %s", (TARGET,))
        conn.commit()

    clean()
    conn.execute("INSERT INTO gaia_source_lite_mirror (source_id, ra, dec, pmra, pmdec, phot_g_mean_mag) "
                 "VALUES (%s, 175.9, 71.7, 0, 0, 15.3)", (TARGET,))
    wrong = conn.execute("INSERT INTO stars (gaia_source_id, ra, dec, name_aliases) VALUES (%s, 175.95, 71.7, "
                         "ARRAY['Other']) RETURNING star_id", (WRONG,)).fetchone()[0]
    rows = {
        "unattached": (None, "DODra", 175.9, "shitty_positional_match", "needs_review"),
        "misplaced": (wrong, "DODra", 175.9, "shitty_positional_match", "needs_review"),
        "far": (wrong, "DODra", 10.0, "shitty_positional_match", "needs_review"),
        "voted": (None, "DODra", 175.9, "shitty_positional_match", "needs_review"),
        "other name": (None, "Vega", 175.9, "positional_easy_match", "skipped"),
        "already named": (wrong, "DODra", 175.9, "name_resolved", "matched"),
    }
    for obs_id, (star_id, name, ra, method, status) in rows.items():
        conn.execute(
            "INSERT INTO spectroscopy_holdings (star_id, archive_code, archive_obs_id, archive_url, obs_date, "
            "raw_target_name, raw_ra, raw_dec, match_method, match_status, theta_arcsec) "
            "VALUES (%s, 'unit_test', %s, 'u', '2015-01-01', %s, %s, 71.7, %s, %s, 5)",
            (star_id, obs_id, name, ra, method, status))
    conn.execute("INSERT INTO skip_classifications (archive_code, archive_obs_id, submitter, outcome) "
                 "VALUES ('unit_test', 'voted', 'tester', 'not_a_star')")
    conn.commit()
    yield conn
    clean()


def _state(conn):
    return {r[0]: r[1:] for r in conn.execute(
        "SELECT h.archive_obs_id, s.gaia_source_id, h.match_method, h.match_status, h.theta_arcsec "
        "FROM spectroscopy_holdings h LEFT JOIN stars s USING (star_id) WHERE h.archive_code = 'unit_test'")}


def test_apply_changes_only_eligible_rows_and_undo_restores_them(db):
    before = _state(db)
    changes, counts = rr.find_changes(db, NAMES)
    assert counts == {"new": 1, "moved": 1, "left alone: over 10' away": 1}
    assert _state(db) == before  # finding changes writes nothing

    assert rr.apply(db, NAMES, changes) == 2
    after = _state(db)
    for obs_id in ("unattached", "misplaced"):
        assert after[obs_id] == (TARGET, "name_resolved", "matched", None)
    for obs_id in ("far", "voted", "other name", "already named"):
        assert after[obs_id] == before[obs_id]
    aliases = "SELECT name_aliases FROM stars WHERE gaia_source_id = %s"
    assert db.execute(aliases, (TARGET,)).fetchone()[0] == ["DODra"]
    assert rr.find_changes(db, NAMES)[0] == []  # re-running finds nothing left

    assert rr.undo(db) == 2
    assert _state(db) == before
    assert db.execute(aliases, (TARGET,)).fetchone()[0] == []


def test_apply_leaves_a_row_alone_if_it_changed_since_it_was_found(db):
    changes, _ = rr.find_changes(db, NAMES)
    db.execute("UPDATE spectroscopy_holdings SET star_id = NULL WHERE archive_obs_id = 'misplaced'")
    db.commit()
    assert rr.apply(db, NAMES, changes) == 1
    assert _state(db)["misplaced"][0] is None


def test_max_changes_stops_before_writing(db, tmp_path, monkeypatch):
    path = tmp_path / "names.csv"
    path.write_text(f"nm,main_id,otype,gaia,ra,de\nDODra,V* DO Dra,CV*,{TARGET},175.9,71.7\n")
    monkeypatch.setenv("DATABASE_URL", "postgresql:///spectra_test")
    before = _state(db)
    db.commit()
    monkeypatch.setattr("sys.argv", ["x", str(path), "--apply", "--max-changes", "1"])
    with pytest.raises(SystemExit, match="nothing written"):
        rr.main()
    assert _state(db) == before
    db.commit()
    monkeypatch.setattr("sys.argv", ["x", str(path), "--apply", "--max-changes", "2"])
    rr.main()
    assert _state(db)["misplaced"][0] == TARGET


def test_counterparts_are_attached_and_undone(db, monkeypatch):
    star = db.execute("SELECT star_id FROM stars WHERE gaia_source_id = %s", (WRONG,)).fetchone()[0]
    db.execute("UPDATE spectroscopy_holdings SET star_id = NULL WHERE archive_obs_id = 'far'")

    def track(conn, positions):  # its own tests are in test_gaia_counterpart.py
        conn.execute("UPDATE stars SET name_aliases = array_append(name_aliases, 'Vega') WHERE star_id = %s", (star,))
        return {"Vega": star}

    monkeypatch.setattr(rr, "track_counterparts", track)
    db.commit()
    before = _state(db)
    assert rr.apply_counterparts(db, {"Vega": (175.9, 71.7), "Nothing There": (1.0, 2.0)}) == 1
    after = _state(db)
    assert after["other name"] == (WRONG, "name_resolved", "matched", None)
    assert {k: v for k, v in after.items() if k != "other name"} == {k: v for k, v in before.items() if k != "other name"}
    assert rr.undo(db) == 1
    assert _state(db) == before
    assert db.execute("SELECT name_aliases FROM stars WHERE star_id = %s", (star,)).fetchone()[0] == ["Other"]


def test_drop_ambiguous():
    names = {"MU Cen": (1, 0.0, 0.0), "mu Cen": (2, 0.0, 0.0), "DODra": (3, 0.0, 0.0), "Z-CHA": (4, 0.0, 0.0)}
    kept = rr.drop_ambiguous(names, {"DODRA": 3, "Z-CHA": 99})
    assert set(kept) == {"DODra"}  # the Cens clash with each other, Z-CHA with a tracked star


def test_plausible_agrees_with_the_matcher():
    rng = random.Random(1)
    day = date(2015, 1, 1)
    cases = [(None, None, day, 10.0, 20.0), (10.0, -99.0, day, 10.0, 20.0), (0.05, 0.0, day, 359.95, 0.0)]
    for _ in range(40):
        ra, dec = rng.uniform(0, 360), rng.uniform(-89, 89)
        cases.append((ra, dec, day, ra + rng.uniform(-0.3, 0.3), max(-90, min(90, dec + rng.uniform(-0.3, 0.3)))))
    results = set()
    for ra, dec, when, star_ra, star_dec in cases:
        record = RawObservation(archive_obs_id="x", archive_url="", ra=ra, dec=dec, obs_date=when)
        star = {0: (star_ra, star_dec, matcher.GAIA_DR3_REF_EPOCH, 0.0, 0.0)}
        expected = matcher._name_match_plausible(0, star, record)
        assert rr.plausible(ra, dec, when, star_ra, star_dec) == expected
        results.add(expected)
    assert results == {True, False}
