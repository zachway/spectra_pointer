from datetime import date

import pytest

from scripts import backfill_nifs_floyds_positions as backfill
from sync import matcher
from sync.archives import _lco_common, gemini
from sync.base import RawObservation
from tests.test_matcher import _insert_star

TEST_ID = 900000000000000300


class _Response:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self.payload


def _header(monkeypatch, **data):
    monkeypatch.setattr(_lco_common.requests, "get", lambda url, timeout: _Response({"data": data}))
    return _lco_common.header_position(1)


def test_header_position(monkeypatch):
    target = {"CAT-RA": "10:30:00.0", "CAT-DEC": "-00:30:00.0"}
    telescope = {"RA": "10:30:01.0", "DEC": "+20:15:00"}
    assert _header(monkeypatch, **target, **telescope) == pytest.approx((157.5, -0.5))
    assert _header(monkeypatch, **telescope) == pytest.approx((157.504167, 20.25), abs=1e-5)
    # Older frames have "N/A" or nothing for the catalogue position.
    assert _header(monkeypatch, **{"CAT-RA": "N/A", "CAT-DEC": "N/A"}, **telescope)[1] == 20.25
    assert _header(monkeypatch) is None
    assert _header(monkeypatch, RA="00:00:00", DEC="00:00:00") is None


def test_nifs_positions_splits_a_capped_answer(monkeypatch):
    asked = []

    def get(url, timeout):
        asked.append(url.rsplit("/", 1)[-1])
        capped = asked[-1] == "20100501-20100504"
        rows = [{"name": f"N{asked[-1][:8]}S0001.fits", "ra": 1.0, "dec": 2.0}, {"name": "N1S2.fits", "ra": None, "dec": None}]
        return _Response(rows * (gemini.GEMINI_ROW_CAP if capped else 1))
    monkeypatch.setattr(gemini.requests, "get", get)
    found = gemini.nifs_positions(date(2010, 5, 1), date(2010, 5, 4))
    assert asked == ["20100501-20100504", "20100501-20100502", "20100503-20100504"]
    assert found == {"N20100501S0001": (1.0, 2.0), "N20100503S0001": (1.0, 2.0)}


def test_gemini_fetch_uses_them_for_nifs_only(monkeypatch):
    def row(instrument, name):
        return {"obs_publisher_did": f"ivo://cadc.nrc.ca/GEMINI?X-1/{name}", "s_ra": 10.0, "s_dec": 20.0, "t_min": 55318.5,
                "instrument_name": instrument, "target_name": "HD 1", "calib_level": 1}
    table = [row("NIFS", "N20100502S0001"), row("NIFS", "N20100502S0002"), row("GNIRS", "N20100502S0003")]

    class Tap:
        def search(self, query, maxrec):
            return self

        def to_table(self):
            return table
    monkeypatch.setattr(gemini, "make_tap_service", lambda url: Tap())
    monkeypatch.setattr(gemini, "nifs_positions", lambda start, end: {"N20100502S0001": (10.1, 20.1)})
    records, _ = gemini.fetch({"window_start": 55314.0})
    assert [(r.ra, r.dec) for r in records] == [(10.1, 20.1), (None, None), (10.0, 20.0)]


def test_nifs_batches():
    rows = [("gemini", str(d), "", date(2010, 5, d)) for d in (20, 1, 7, 8)]
    assert [[r[1] for r in b] for b in backfill.nifs_batches(rows)] == [["1", "7"], ["8"], ["20"]]


def test_header_positions_are_asked_for_once(tmp_path, monkeypatch):
    asked = []
    monkeypatch.setattr(_lco_common, "header_position", lambda frame: asked.append(frame) or ((1.5, -2.0) if frame == 7 else None))
    path = str(tmp_path / "new" / "cache.jsonl")
    headers = _lco_common.HeaderPositions(path)
    assert (headers.get(100, 7), headers.get(101, 8), headers.get("100", 9)) == ((1.5, -2.0), None, (1.5, -2.0))
    again = _lco_common.HeaderPositions(path)
    assert (again.get(100, 7), again.get(101, 8), asked) == ((1.5, -2.0), None, [7, 8])


def test_fetch_resumes_and_survives_a_bad_frame(tmp_path, monkeypatch):
    monkeypatch.setenv(_lco_common.HEADER_CACHE_ENV, str(tmp_path / "cache.jsonl"))
    rows = [("lco_floyds", str(i), f"https://archive-api.lco.global/frames/{i}/", date(2020, 1, 1)) for i in range(3)]
    asked = []

    def header(frame_id):
        asked.append(frame_id)
        if frame_id == 1 and asked.count(1) == 1:
            raise ValueError("bad frame")
        return (float(frame_id), 0.0) if frame_id else None
    monkeypatch.setattr(_lco_common, "header_position", header)
    path = str(tmp_path / "p.jsonl")
    backfill.run_fetch(rows, path)
    assert backfill.load(path) == [("lco_floyds", "0", None, None), ("lco_floyds", "2", 2.0, 0.0)]
    backfill.run_fetch(rows, path)
    assert sorted(asked) == [0, 1, 1, 2] and len(backfill.load(path)) == 3


def test_apply_and_undo(conn, monkeypatch):
    monkeypatch.setattr(backfill, "PAUSE_S", 0)
    conn.execute("INSERT INTO archives (archive_code, display_name) VALUES ('noirlab', 'x') ON CONFLICT DO NOTHING")
    with conn.cursor() as cur:
        _insert_star(cur, TEST_ID, 10.0, 20.0)
        star = cur.execute("SELECT star_id FROM stars WHERE gaia_source_id = %s", (TEST_ID,)).fetchone()[0]
        for obs, method, status in (("named", "name_resolved", "matched"), ("near", "shitty_positional_match", "needs_review"),
                                    ("other", "shitty_positional_match", "needs_review")):
            rec = RawObservation(archive_obs_id=obs, archive_url="u", ra=10.0, dec=20.0, obs_date=date(2020, 1, 1))
            matcher._upsert_holding(cur, "noirlab", rec, star, method, status, 3.0)
    conn.commit()

    def state():
        return {r[0]: r[1:] for r in conn.execute("SELECT archive_obs_id, raw_ra, star_id, match_method, match_status "
                                                  "FROM spectroscopy_holdings WHERE archive_code = 'noirlab'")}
    before = state()
    try:
        assert backfill.apply(conn, [("noirlab", "named", 10.05, 20.0), ("noirlab", "near", 10.05, 20.0)]) == (2, 1)
        after = state()
        assert after["named"] == (10.05, star, "name_resolved", "matched")  # a name match doesn't depend on it
        assert after["near"] == (10.05, None, "positional_easy_match", "skipped")
        assert after["other"] == before["other"]
        assert backfill.undo(conn) == 2
        assert state() == before
    finally:
        conn.rollback()
        conn.execute("DROP TABLE IF EXISTS position_backfill_backup")
        conn.execute("DELETE FROM spectroscopy_holdings WHERE archive_code = 'noirlab'")
        conn.execute("DELETE FROM stars WHERE gaia_source_id = %s", (TEST_ID,))
        conn.commit()
