import pytest

from conftest import TEST_ID_LOW
from scripts import rematch_near_stars as rn
from scripts import reprocess_resolved_names as rr

A = TEST_ID_LOW + 601


@pytest.fixture
def db(conn, monkeypatch):
    monkeypatch.setattr(rr, "PAUSE_S", 0)

    def clean():
        conn.rollback()
        conn.execute("DELETE FROM skip_classifications WHERE archive_code = 'unit_test'")
        conn.execute("DROP TABLE IF EXISTS reprocess_names_backup, reprocess_names_alias_backup")
        conn.commit()

    clean()
    # A lone star moving 1"/yr, and a pair 0.8" apart.
    conn.execute("INSERT INTO stars (gaia_source_id, ra, dec, ref_epoch, pmra, pmdec) VALUES "
                 "(%s, 84.0, 0.0, 2016.0, 0, 1000), (%s, 85.0, 0.0, 2016.0, 0, 0), (%s, 85.0, %s, 2016.0, 0, 0)",
                 (A, A + 1, A + 2, 0.8 / 3600))
    rows = {  # obs_id: (ra, dec, method)
        "moved with the star": (84.0, -10 / 3600, "shitty_positional_match"),
        "not where the star was": (84.0, 0.0, "shitty_positional_match"),
        "between the pair": (85.0, 0.4 / 3600, "positional_easy_match"),
        "voted": (84.0, -10 / 3600, "shitty_positional_match"),
    }
    for obs_id, (ra, dec, method) in rows.items():
        conn.execute("INSERT INTO spectroscopy_holdings (archive_code, archive_obs_id, archive_url, obs_date, raw_ra, "
                     "raw_dec, match_method, match_status) VALUES ('unit_test', %s, 'u', '2006-01-01', %s, %s, %s, "
                     "'needs_review')", (obs_id, ra, dec, method))
    conn.execute("INSERT INTO skip_classifications (archive_code, archive_obs_id, submitter, outcome) "
                 "VALUES ('unit_test', 'voted', 't', 'not_a_star')")
    conn.commit()
    yield conn
    clean()


def test_only_unambiguous_unvoted_rows_are_matched_and_undo_restores_them(db):
    q = ("SELECT archive_obs_id, star_id, match_method, match_status FROM spectroscopy_holdings "
         "WHERE archive_code = 'unit_test' ORDER BY 1")
    before = db.execute(q).fetchall()
    ids = [r[0] for r in db.execute("SELECT id FROM spectroscopy_holdings WHERE archive_code = 'unit_test'")]
    matches, counts = rn.find_matches(db, ids)
    assert counts == {"matched": 1, "no star": 1, "ambiguous": 1}
    assert rr.attach(db, matches, "positional_easy_match") == 1
    row = db.execute("SELECT h.archive_obs_id, s.gaia_source_id, h.match_method, h.match_status, h.theta_arcsec < 0.1 "
                     "FROM spectroscopy_holdings h JOIN stars s USING (star_id) WHERE archive_code = 'unit_test'").fetchall()
    assert row == [("moved with the star", A, "positional_easy_match", "matched", True)]
    assert rn.find_matches(db, ids)[0] == []
    assert rr.undo(db) == 1
    assert db.execute(q).fetchall() == before
