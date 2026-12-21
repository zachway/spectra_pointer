import os

import psycopg
import pytest

# Synthetic Gaia source_ids used across matcher tests, kept in a dedicated
# range so cleanup can't accidentally touch real data.
TEST_ID_LOW = 900000000000000000
TEST_ID_HIGH = 900000000000999999

# Synthetic BSC5 HR numbers (source_catalog='bsc5' stars have no
# gaia_source_id, so they fall outside the range cleanup above) -- real BSC5
# HR numbers top out in the low 9000s (the catalog has ~9110 entries), so
# this range can't collide with real data either.
TEST_BSC_HR_LOW = 999000
TEST_BSC_HR_HIGH = 999999


@pytest.fixture
def conn():
    database_url = os.environ.get("DATABASE_URL", "postgresql:///spectra_test")
    connection = psycopg.connect(database_url)
    with connection.cursor() as cur:
        cur.execute(
            "INSERT INTO archives (archive_code, display_name) "
            "VALUES ('unit_test', 'Unit Test Archive') ON CONFLICT DO NOTHING"
        )
        cur.execute(
            "INSERT INTO archives (archive_code, display_name) "
            "VALUES ('eso_raw', 'ESO Archive (Raw)') ON CONFLICT DO NOTHING"
        )
        cur.execute(
            # 'noirlab'/'eso'/'eso_raw' alongside 'unit_test': instrument-
            # radius-override and eso/eso_raw reconciliation tests must use
            # those exact archive_codes (both are keyed by real archive_code,
            # not a stand-in), so their test rows need the same cleanup --
            # otherwise a leftover row referencing a test-range star_id
            # blocks the DELETE FROM stars below with a foreign key
            # violation on the next test run.
            "DELETE FROM spectroscopy_holdings WHERE archive_code IN ('unit_test', 'noirlab', 'eso', 'eso_raw')"
        )
        cur.execute(
            "DELETE FROM stars WHERE gaia_source_id BETWEEN %s AND %s",
            (TEST_ID_LOW, TEST_ID_HIGH),
        )
        cur.execute(
            "DELETE FROM stars WHERE bsc_hr_number BETWEEN %s AND %s",
            (TEST_BSC_HR_LOW, TEST_BSC_HR_HIGH),
        )
    connection.commit()
    yield connection
    connection.close()


# webapp.app never talks to Postgres directly (see its module docstring) --
# every route reads a DuckDB-over-Parquet snapshot built by
# scripts.export_to_parquet. Rather than hand-roll 21 Parquet schemas (a
# maintenance trap the moment a real column gets added/renamed), this fixture
# inserts a handful of synthetic rows into the same local Postgres test DB
# the other fixtures use, then runs the *real* export_tables() against it --
# same derived-table SQL, same column shapes as production, just over a tiny
# dataset. Session-scoped: the export itself takes real wall-clock time and
# every route test can safely share one immutable snapshot.
#
# Own id range, disjoint from TEST_ID_LOW..TEST_ID_HIGH: this fixture's rows
# stay alive -- with live spectroscopy_holdings referencing them -- for the
# whole session, not just one test, since teardown only runs in the
# `finally` below at session end. A session fixture activates lazily, on
# first use, so if these ids sat inside TEST_ID_LOW..TEST_ID_HIGH, whichever
# *other*, function-scoped `conn`-fixture test happens to run first afterward
# would wipe that whole range as part of its own per-test cleanup and hit a
# foreign key violation on a still-referenced webapp-test star. That's
# exactly what happened once a test file that pulls in this fixture (see
# webapp_module below) sorted alphabetically ahead of test_sync_main.py --
# previously masked only by test_webapp_routes.py always sorting last.
WEBAPP_TEST_ID_LOW = TEST_ID_HIGH + 1
WEBAPP_TEST_ID_HIGH = TEST_ID_HIGH + 1000
WEBAPP_TEST_STAR_1 = WEBAPP_TEST_ID_LOW + 1
WEBAPP_TEST_STAR_2 = WEBAPP_TEST_ID_LOW + 2
WEBAPP_TEST_STAR_3 = WEBAPP_TEST_ID_LOW + 3
WEBAPP_TEST_DR4_ID_OF_STAR_1 = WEBAPP_TEST_STAR_2
WEBAPP_TEST_ARCHIVE_CODE = "webapp_test"
# Second archive for the Overlap search tests: holds star1 (so star1 is the
# one star in the webapp_test/webapp_test_b overlap) and star3 (B-only, so
# it must NOT show up). Kept separate from WEBAPP_TEST_ARCHIVE_CODE so the
# other route tests' per-archive counts are unaffected.
WEBAPP_TEST_ARCHIVE_CODE_B = "webapp_test_b"
# Third, for the N-way overlap tests: holds only star3. So across A/B/C,
# star1 is in A+B and star3 in B+C -- no star in all three, two stars in
# "any two or more".
WEBAPP_TEST_ARCHIVE_CODE_C = "webapp_test_c"
# Fourth, holding only the DR4-only star (no DR3 id), so the other route
# tests' per-archive and overlap counts are unaffected by it.
WEBAPP_TEST_ARCHIVE_CODE_D = "webapp_test_d"
WEBAPP_TEST_ARCHIVE_CODES = [WEBAPP_TEST_ARCHIVE_CODE, WEBAPP_TEST_ARCHIVE_CODE_B, WEBAPP_TEST_ARCHIVE_CODE_C,
                             WEBAPP_TEST_ARCHIVE_CODE_D]
# A star tracked by its Gaia DR4 id alone (dr4_match_status 'dr4_only').
WEBAPP_TEST_DR4_ONLY_ID = WEBAPP_TEST_ID_LOW + 500


@pytest.fixture(scope="session")
def spectra_data_dir(tmp_path_factory):
    database_url = os.environ.get("DATABASE_URL", "postgresql:///spectra_test")
    connection = psycopg.connect(database_url)
    with connection.cursor() as cur:
        cur.execute(
            "INSERT INTO archives (archive_code, display_name, access_mechanism) "
            "VALUES (%s, 'Webapp Test Archive', 'rest_json') ON CONFLICT DO NOTHING",
            (WEBAPP_TEST_ARCHIVE_CODE,),
        )
        cur.execute(
            "INSERT INTO archives (archive_code, display_name, access_mechanism) "
            "VALUES (%s, 'Webapp Test Archive B', 'rest_json') ON CONFLICT DO NOTHING",
            (WEBAPP_TEST_ARCHIVE_CODE_B,),
        )
        cur.execute(
            "INSERT INTO archives (archive_code, display_name, access_mechanism) "
            "VALUES (%s, 'Webapp Test Archive C', 'rest_json') ON CONFLICT DO NOTHING",
            (WEBAPP_TEST_ARCHIVE_CODE_C,),
        )
        cur.execute(
            "DELETE FROM spectroscopy_holdings WHERE archive_code = ANY(%s)", (WEBAPP_TEST_ARCHIVE_CODES,)
        )
        # Also clears any holdings left over (under any archive_code) from an
        # unrelated prior run against this same local test DB that happen to
        # reference a star in the shared test-id range -- otherwise the
        # DELETE FROM stars below can fail with a foreign key violation on a
        # star this fixture didn't itself create.
        cur.execute(
            "DELETE FROM spectroscopy_holdings WHERE star_id IN "
            "(SELECT star_id FROM stars WHERE gaia_source_id BETWEEN %s AND %s)",
            (WEBAPP_TEST_ID_LOW, WEBAPP_TEST_ID_HIGH),
        )
        cur.execute(
            "DELETE FROM stars WHERE gaia_source_id BETWEEN %s AND %s", (WEBAPP_TEST_ID_LOW, WEBAPP_TEST_ID_HIGH)
        )
        cur.execute(
            "DELETE FROM stars WHERE gaia_source_id IS NULL AND gaia_dr4_source_id = %s", (WEBAPP_TEST_DR4_ONLY_ID,)
        )
        cur.execute(
            "INSERT INTO archives (archive_code, display_name, access_mechanism) "
            "VALUES (%s, 'Webapp Test Archive D', 'rest_json') ON CONFLICT DO NOTHING",
            (WEBAPP_TEST_ARCHIVE_CODE_D,),
        )
        cur.execute(
            "INSERT INTO stars (gaia_source_id, ra, dec, phot_g_mean_mag, phot_bp_mean_mag, phot_rp_mean_mag, "
            "parallax, teff_gspphot, logg_gspphot, mh_gspphot, input_name, name_aliases) VALUES "
            "(%s, 10.68458, 41.26906, 8.5, 9.0, 8.0, 5.0, 5200.0, 4.4, -0.3, "
            " 'TEST STAR ONE', ARRAY['TEST STAR ONE', 'HD 999001'])",
            (WEBAPP_TEST_STAR_1,),
        )
        cur.execute(
            "INSERT INTO stars (gaia_source_id, ra, dec, phot_g_mean_mag, parallax, input_name, name_aliases) "
            "VALUES (%s, 83.82208, -5.39111, 6.2, 12.0, 'TEST STAR TWO', ARRAY['TEST STAR TWO'])",
            (WEBAPP_TEST_STAR_2,),
        )
        # Star 1's Gaia DR4 id is deliberately star 2's DR3 id: the same
        # number names different sources in the two releases, which is what
        # the DR3/DR4 search option has to get right.
        cur.execute(
            "UPDATE stars SET gaia_dr4_source_id = %s, dr4_match_status = 'matched', dr4_n_probable = 1, "
            "dr4_checked_at = now() WHERE gaia_source_id = %s",
            (WEBAPP_TEST_DR4_ID_OF_STAR_1, WEBAPP_TEST_STAR_1),
        )
        cur.execute("SELECT star_id FROM stars WHERE gaia_source_id = %s", (WEBAPP_TEST_STAR_1,))
        star1_id = cur.fetchone()[0]
        # raw_ra/raw_dec set (matching star1's own position) -- export_tables'
        # instrument-HEALPix export (_export_instrument_healpix) filters to
        # rows with a real raw position and crashes on an empty result
        # (numpy .fetchnumpy() with no rows), so at least one archive's test
        # holdings need this populated for the export to succeed at all.
        cur.execute(
            "INSERT INTO spectroscopy_holdings "
            "(star_id, archive_code, archive_obs_id, archive_url, instrument, obs_date, program_id, "
            " match_method, match_status, reduction_status, raw_ra, raw_dec) VALUES "
            "(%s, %s, 'test-obs-1', 'https://example.invalid/obs/1', 'TESTSPEC', '2024-01-01', 'TEST-PROG-0001', "
            " 'manual', 'matched', 'reduced', 10.68458, 41.26906), "
            "(%s, %s, 'test-obs-2', 'https://example.invalid/obs/2', 'TESTSPEC', '2024-02-01', NULL, "
            " 'manual', 'matched', 'reduced', 10.68458, 41.26906)",
            (star1_id, WEBAPP_TEST_ARCHIVE_CODE, star1_id, WEBAPP_TEST_ARCHIVE_CODE),
        )
        cur.execute(
            "INSERT INTO stars (gaia_source_id, ra, dec, phot_g_mean_mag, parallax, input_name, name_aliases) "
            "VALUES (%s, 200.0, 20.0, 11.0, 2.0, 'TEST STAR THREE', ARRAY['TEST STAR THREE']) RETURNING star_id",
            (WEBAPP_TEST_STAR_3,),
        )
        star3_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO spectroscopy_holdings "
            "(star_id, archive_code, archive_obs_id, archive_url, instrument, obs_date, "
            " match_method, match_status, reduction_status) VALUES "
            "(%s, %s, 'test-b-obs-1', 'https://example.invalid/b/1', 'OTHERSPEC', '2024-03-01', "
            " 'manual', 'matched', 'reduced'), "
            "(%s, %s, 'test-b-obs-2', 'https://example.invalid/b/2', 'OTHERSPEC', '2024-03-02', "
            " 'manual', 'matched', 'reduced')",
            (star1_id, WEBAPP_TEST_ARCHIVE_CODE_B, star3_id, WEBAPP_TEST_ARCHIVE_CODE_B),
        )
        cur.execute(
            "INSERT INTO spectroscopy_holdings "
            "(star_id, archive_code, archive_obs_id, archive_url, instrument, obs_date, "
            " match_method, match_status, reduction_status) VALUES "
            "(%s, %s, 'test-c-obs-1', 'https://example.invalid/c/1', 'THIRDSPEC', '2024-04-01', "
            " 'manual', 'matched', 'reduced')",
            (star3_id, WEBAPP_TEST_ARCHIVE_CODE_C),
        )
        cur.execute(
            "INSERT INTO stars (source_catalog, gaia_dr4_source_id, ra, dec, ref_epoch, phot_g_mean_mag, "
            "astrometry_release, dr4_match_status, dr4_checked_at) "
            "VALUES ('gaia', %s, 150.0, -30.0, 2017.5, 19.5, 'dr4', 'dr4_only', now()) RETURNING star_id",
            (WEBAPP_TEST_DR4_ONLY_ID,),
        )
        dr4_only_star_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO spectroscopy_holdings "
            "(star_id, archive_code, archive_obs_id, archive_url, instrument, obs_date, "
            " match_method, match_status, reduction_status) VALUES "
            "(%s, %s, 'test-d-obs-1', 'https://example.invalid/d/1', 'FOURTHSPEC', '2025-01-01', "
            " 'shitty_positional_match', 'needs_review', 'reduced')",
            (dr4_only_star_id, WEBAPP_TEST_ARCHIVE_CODE_D),
        )
    connection.commit()

    try:
        out_dir = tmp_path_factory.mktemp("spectra_data")
        from unittest import mock

        from scripts.export_to_parquet import export_tables
        from webapp.instrument_resolving_power import INSTRUMENT_RESOLVING_POWER
        from webapp.instrument_wavelengths import INSTRUMENT_WAVELENGTH_RANGE_NM
        # Only for the export: gives TESTSPEC a published R and wavelength
        # range so the CMD page's resolution/band presets have something in
        # them. Not left in place afterward -- the advanced-search tests
        # rely on the test instruments being absent from both dicts.
        testspec = ("Webapp Test Archive", "TESTSPEC")
        with mock.patch.dict(INSTRUMENT_RESOLVING_POWER, {testspec: "R ≈ 80,000"}), \
                mock.patch.dict(INSTRUMENT_WAVELENGTH_RANGE_NM, {testspec: (400.0, 700.0)}):
            export_tables(database_url, str(out_dir))
        yield str(out_dir)
    finally:
        with connection.cursor() as cur:
            cur.execute(
                "DELETE FROM spectroscopy_holdings WHERE archive_code = ANY(%s)", (WEBAPP_TEST_ARCHIVE_CODES,)
            )
            cur.execute(
                "DELETE FROM stars WHERE gaia_source_id BETWEEN %s AND %s",
                (WEBAPP_TEST_ID_LOW, WEBAPP_TEST_ID_HIGH),
            )
            cur.execute(
                "DELETE FROM stars WHERE gaia_source_id IS NULL AND gaia_dr4_source_id = %s", (WEBAPP_TEST_DR4_ONLY_ID,)
            )
            cur.execute("DELETE FROM archives WHERE archive_code = ANY(%s)", (WEBAPP_TEST_ARCHIVE_CODES,))
        connection.commit()
        connection.close()


@pytest.fixture(scope="session")
def webapp_module(spectra_data_dir):
    # SPECTRA_DATA_DIR must be set before webapp.app's first import -- it
    # resolves the data source and opens the DuckDB/Parquet connection as a
    # module-level side effect (see webapp/app.py's `_con = _make_connection()`).
    os.environ["SPECTRA_DATA_DIR"] = spectra_data_dir
    from webapp import app as webapp_app
    return webapp_app


@pytest.fixture
def client(webapp_module, monkeypatch):
    webapp_module.app.config["TESTING"] = True
    # No live SIMBAD probe from tests -- the resolvers themselves are
    # monkeypatched per test; a test of the outage path overrides this.
    monkeypatch.setattr(webapp_module, "_simbad_available", lambda: True)
    monkeypatch.setattr(webapp_module, "_simbad_name_lookup_cap", lambda: webapp_module.MAX_NAME_LOOKUPS)
    # SIMBAD links on rendered pages pick a host via first_available(), which
    # would probe the real servers; pin it to CDS.
    monkeypatch.setattr(webapp_module.simbad_servers, "first_available", lambda: webapp_module.simbad_servers.SIMBAD_SERVERS[0])

    # Sesame, the last resort when SIMBAD is down, defaults to down as well
    # so outage tests see the plain "unavailable" message; a test of the
    # Sesame path overrides these.
    def sesame_down(*args, **kwargs):
        from ingest.sesame import SesameUnavailable
        raise SesameUnavailable("no Sesame instance is reachable (test default)")
    for name in ("resolve_gaia_source_id_via_sesame", "resolve_bsc_hr_number_via_sesame",
                 "resolve_stellar_gaia_ids_batch_via_sesame"):
        monkeypatch.setattr(webapp_module, name, sesame_down)
    return webapp_module.app.test_client()
