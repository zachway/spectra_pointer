"""ingest.gaia_counterpart: CVs and novae SIMBAD lists without a Gaia id."""

from datetime import date

import astropy_healpix as ah
import pytest
from astropy import units as u
from astropy.table import Table

from ingest import add_star, gaia_counterpart
from sync.base import RawObservation
from sync.matcher import match_records

RA, DEC = 200.0, -45.0
CELL = int(ah.HEALPix(nside=4096, order="nested").lonlat_to_healpix(RA * u.deg, DEC * u.deg)) << 35


class NoDr3Lookup:
    def dr3_counterparts(self, ids):
        return {int(i): [] for i in ids}

    dr3_neighbours = dr3_counterparts


def test_pick_counterpart():
    pick = gaia_counterpart.pick_counterpart
    assert pick([(1, 0.3), (2, 12.0)]) == 1
    assert pick([]) is None
    assert pick([(1, 1.2)]) is None                                  # too far
    assert pick([(1, 0.59), (2, 0.64)]) is None                      # RZ Sge: two candidates
    assert pick([(1, 0.98)] + [(i, 20.0) for i in range(44)]) is None  # NN Cen: crowded, near the edge
    assert pick([(1, 0.1)] + [(i, 20.0) for i in range(292)]) == 1   # crowded, but dead on


@pytest.fixture
def db(conn, monkeypatch):
    def clean():
        conn.rollback()
        conn.execute("DELETE FROM spectroscopy_holdings WHERE archive_code = 'unit_test'")
        conn.execute("DELETE FROM stars WHERE gaia_source_id IS NULL AND gaia_dr4_source_id BETWEEN %s AND %s",
                     (CELL, CELL + 10))
        conn.execute("DELETE FROM gaia_dr4_source_mirror WHERE source_id BETWEEN %s AND %s", (CELL, CELL + 10))
        conn.commit()

    clean()
    monkeypatch.setenv("SHITTY_MATCH_GAIA_RELEASE", "dr4")
    monkeypatch.setattr(gaia_counterpart, "Dr3CounterpartLookup", NoDr3Lookup)
    conn.execute("INSERT INTO gaia_dr4_source_mirror VALUES (%s, %s, %s, 2017.5, 0, 0, NULL, 18.0, NULL, NULL, true)",
                 (CELL + 1, RA, DEC + 0.3 / 3600))
    conn.commit()
    yield conn
    clean()


def _simbad(monkeypatch, otype, ids="V* XX Tst"):
    monkeypatch.setattr(add_star.simbad_servers, "query_objects", lambda chunk, *fields: Table({
        "user_specified_id": ["XX Tst"], "otype": [otype], "ids": [ids], "ra": [RA], "dec": [DEC]}))


# 90" off, as archive pointings can be: only the name can match it.
RECORD = RawObservation(archive_obs_id="cv", archive_url="u", ra=RA, dec=DEC + 90 / 3600,
                        obs_date=date(2020, 1, 1), raw_target_name="XX Tst")


def _attached_dr4(conn):
    return conn.execute("SELECT s.gaia_dr4_source_id, h.match_method FROM spectroscopy_holdings h "
                        "LEFT JOIN stars s USING (star_id) WHERE h.archive_obs_id = 'cv'").fetchone()


def test_cv_without_a_simbad_gaia_id_is_matched_by_name_to_its_gaia_source(db, monkeypatch):
    _simbad(monkeypatch, "CV*")
    for _ in range(2):  # the second pass must not duplicate the star or alias
        assert add_star.discover_stars(db, "unit_test", [RECORD])["names_resolved"] == 1
    match_records(db, "unit_test", [RECORD])
    assert _attached_dr4(db) == (CELL + 1, "name_resolved")
    assert db.execute("SELECT name_aliases FROM stars WHERE gaia_dr4_source_id = %s",
                      (CELL + 1,)).fetchall() == [(["XX Tst"],)]


@pytest.mark.parametrize("otype", ["EB*", "G"])
def test_other_types_are_not_matched_by_position(db, monkeypatch, otype):
    _simbad(monkeypatch, otype)
    assert add_star.discover_stars(db, "unit_test", [RECORD])["names_resolved"] == 0


def test_cv_with_no_gaia_source_stays_unmatched(db, monkeypatch):
    db.execute("DELETE FROM gaia_dr4_source_mirror WHERE source_id = %s", (CELL + 1,))
    db.commit()
    _simbad(monkeypatch, "No*")
    assert add_star.discover_stars(db, "unit_test", [RECORD])["names_resolved"] == 0
    match_records(db, "unit_test", [RECORD])
    assert _attached_dr4(db)[0] is None


def test_a_failed_search_does_not_lose_the_page(db, monkeypatch):
    _simbad(monkeypatch, "CV*")

    def boom(*args):
        raise RuntimeError("mirror down")

    monkeypatch.setattr(add_star, "track_counterparts", boom)
    assert add_star.discover_stars(db, "unit_test", [RECORD])["names_resolved"] == 0
