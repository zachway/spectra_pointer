"""scripts.rematch_dr4 + shitty_positional_match --no-star-only (step 2, part 4
of the Gaia DR4 migration)."""

from datetime import date

import pytest

from conftest import TEST_ID_LOW
from scripts import rematch_dr4, shitty_positional_match

ARC = 1.0 / 3600.0


@pytest.fixture
def rconn(conn):
    yield conn
    conn.rollback()
    with conn.cursor() as cur:
        cur.execute("DELETE FROM skip_classifications WHERE archive_code = 'unit_test'")
        cur.execute("DELETE FROM spectroscopy_holdings WHERE archive_code = 'unit_test'")
    conn.commit()


def _star(conn, off, ra, dec):
    return conn.execute(
        "INSERT INTO stars (gaia_source_id, ra, dec, ref_epoch, pmra, pmdec, phot_g_mean_mag, astrometry_release) "
        "VALUES (%s, %s, %s, 2017.5, 0, 0, 10.0, 'dr4') RETURNING star_id", (TEST_ID_LOW + off, ra, dec),
    ).fetchone()[0]


def _holding(conn, obs_id, ra, dec, star_id=None, method="positional_easy_match", status=None):
    status = status or ("matched" if star_id else "skipped")
    return conn.execute(
        "INSERT INTO spectroscopy_holdings (star_id, archive_code, archive_obs_id, archive_url, obs_date, "
        "match_method, match_status, raw_ra, raw_dec) VALUES (%s, 'unit_test', %s, 'http://x', %s, %s, %s, %s, %s) "
        "RETURNING id", (star_id, obs_id, date(2020, 1, 1), method, status, ra, dec),
    ).fetchone()[0]


def _result(conn, holding_id, population="positional"):
    return conn.execute("SELECT outcome, old_star_id, new_star_id, n_candidates FROM dr4_rematch "
                        "WHERE holding_id = %s AND population = %s", (holding_id, population)).fetchone()


def test_classify():
    assert rematch_dr4.classify(None, [])[0] == "none"
    assert rematch_dr4.classify(5, [])[0] == "lost"
    assert rematch_dr4.classify(5, [(5, 0.2)])[:2] == ("same", 5)
    assert rematch_dr4.classify(None, [(7, 0.2)])[:2] == ("new_match", 7)
    assert rematch_dr4.classify(5, [(7, 0.2)])[:2] == ("changed", 7)
    assert rematch_dr4.classify(5, [(7, 0.2), (5, 0.6)])[:3] == ("ambiguous", None, 2)


def test_positional_rematch_classifies_and_resumes(rconn):
    # Well separated in the sky, so each holding sees only its own stars.
    a = _star(rconn, 71, 10.0, 10.0)
    b = _star(rconn, 72, 20.0, 10.0)
    c = _star(rconn, 73, 30.0, 10.0 + 3 * ARC)   # holding's old star, now 3" away (moved in DR4)
    d = _star(rconn, 74, 30.0, 10.0)             # the one now within 1"
    _star(rconn, 75, 40.0, 10.0)
    _star(rconn, 76, 40.0, 10.0 + 0.5 * ARC)     # two within 1": ambiguous
    rconn.commit()
    same = _holding(rconn, "rm-same", 10.0, 10.0, star_id=a)
    new = _holding(rconn, "rm-new", 20.0, 10.0 + 0.3 * ARC)
    changed = _holding(rconn, "rm-changed", 30.0, 10.0, star_id=c)
    amb = _holding(rconn, "rm-amb", 40.0, 10.0 + 0.2 * ARC)
    none = _holding(rconn, "rm-none", 50.0, 10.0)
    rconn.commit()

    rematch_dr4.run_positional(rconn)
    assert _result(rconn, same)[:3] == ("same", a, a)
    assert _result(rconn, new)[:3] == ("new_match", None, b)
    assert _result(rconn, changed)[:3] == ("changed", c, d)
    assert _result(rconn, amb)[0] == "ambiguous" and _result(rconn, amb)[3] == 2
    assert _result(rconn, none)[0] == "none"
    # Already-checked holdings are skipped on a re-run.
    assert rematch_dr4.run_positional(rconn) == {}


def test_apply_only_new_matches_without_triage_votes(rconn):
    b = _star(rconn, 72, 20.0, 10.0)
    _star(rconn, 77, 60.0, 10.0)
    rconn.commit()
    new = _holding(rconn, "rm-new", 20.0, 10.0)
    voted = _holding(rconn, "rm-voted", 60.0, 10.0)
    rconn.execute("INSERT INTO skip_classifications (archive_code, archive_obs_id, outcome, submitter) "
                  "VALUES ('unit_test', 'rm-voted', 'not_a_real_target', 'tester')")
    rconn.commit()
    rematch_dr4.run_positional(rconn)
    assert _result(rconn, voted)[0] == "new_match"

    assert rematch_dr4.apply_new_matches(rconn, dry_run=True) == 1
    assert rconn.execute("SELECT star_id FROM spectroscopy_holdings WHERE id = %s", (new,)).fetchone()[0] is None
    assert rematch_dr4.apply_new_matches(rconn) == 1
    assert rconn.execute("SELECT star_id, match_status FROM spectroscopy_holdings WHERE id = %s",
                         (new,)).fetchone() == (b, "matched")
    assert rconn.execute("SELECT star_id FROM spectroscopy_holdings WHERE id = %s", (voted,)).fetchone()[0] is None
    assert rematch_dr4.apply_new_matches(rconn) == 0  # already applied


def test_direct_check_flags_disagreements(rconn):
    s = _star(rconn, 78, 70.0, 10.0)
    rconn.commit()
    close = _holding(rconn, "rm-d-close", 70.0, 10.0 + 0.5 * ARC, star_id=s, method="direct_gaia_column")
    far = _holding(rconn, "rm-d-far", 70.0, 10.0 + 5 * ARC, star_id=s, method="direct_gaia_column")
    rconn.commit()
    rows = rematch_dr4.run_separation_check(rconn, "direct", 3.0, archives=["unit_test"])
    assert rows == [("unit_test", 2, 1, 1, 0, 1)]
    assert _result(rconn, far, "direct")[0] == "disagrees"
    assert _result(rconn, close, "direct") is None


def test_no_star_only_selects_unstarred_unvoted(rconn):
    s = _star(rconn, 79, 80.0, 10.0)
    rconn.commit()
    _holding(rconn, "ns-free", 80.0, 10.0, method="shitty_positional_match", status="needs_review")
    _holding(rconn, "ns-starred", 80.0, 10.0, star_id=s, method="shitty_positional_match", status="needs_review")
    _holding(rconn, "ns-voted", 80.0, 10.0, method="shitty_positional_match", status="needs_review")
    rconn.execute("INSERT INTO skip_classifications (archive_code, archive_obs_id, outcome, submitter) "
                  "VALUES ('unit_test', 'ns-voted', 'not_a_star', 'tester')")
    rconn.commit()
    where = shitty_positional_match._candidate_where(False, no_star_only=True)
    got = {r[0] for r in rconn.execute(
        f"SELECT archive_obs_id FROM spectroscopy_holdings WHERE archive_code = 'unit_test' AND {where}").fetchall()}
    assert got == {"ns-free"}
