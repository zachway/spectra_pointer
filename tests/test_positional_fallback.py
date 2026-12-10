from datetime import date

import pytest
from astropy.table import Table

from sync import positional_fallback
from sync.base import RawObservation
from sync.positional_fallback import (
    Candidate,
    EPOCH_BUCKET_YEARS,
    EPOCH_PROPAGATION_CHUNK_SIZE,
    GAIA_HEALPIX_LEVEL,
    MAG_CONTRAST_THRESHOLD_MAG,
    PROPAGATION_ARRAY_ELEMENT_BUDGET,
    _epoch_bucket,
    _epoch_chunk_size,
    _healpix_cell,
    _healpix_cell_and_ring,
    _healpix_source_id_range,
    faintness_ceiling_mag,
    pick_best_candidate,
    run_shitty_positional_match,
)


def _insert_star(cur, gaia_source_id, ra, dec):
    cur.execute(
        """
        INSERT INTO stars (gaia_source_id, ra, dec, ref_epoch, pmra, pmdec)
        VALUES (%s, %s, %s, 2016.0, 0, 0)
        ON CONFLICT (gaia_source_id) DO UPDATE SET ra = EXCLUDED.ra, dec = EXCLUDED.dec
        """,
        (gaia_source_id, ra, dec),
    )


def _cand(sep, mag, source_catalog="gaia", star_id=None, gaia_source_id=1):
    return Candidate(
        star_id=star_id, gaia_source_id=gaia_source_id, source_catalog=source_catalog,
        separation_arcsec=sep, phot_g_mean_mag=mag,
    )


def test_no_candidates_at_all():
    winner, reason = pick_best_candidate("eso", [])
    assert winner is None
    assert "no candidates" in reason


def test_bsc5_candidate_wins_regardless_of_gaia_brightness():
    # A bright BSC5 star has no phot_g_mean_mag at all (see add_bsc_star) --
    # must still win outright over a numerically "bright" Gaia candidate.
    bsc5 = _cand(sep=10.0, mag=None, source_catalog="bsc5", star_id=1)
    gaia = _cand(sep=5.0, mag=8.0, source_catalog="gaia", star_id=2)
    winner, reason = pick_best_candidate("eso", [gaia, bsc5])
    assert winner is bsc5
    assert "bsc5" in reason


def test_two_close_bsc5_candidates_are_ambiguous():
    # Alpha Cen A/B shape: two BSC5 stars both in range, similarly close --
    # brightness can't disambiguate them (neither has phot_g_mean_mag), so
    # this must NOT be a confident categorical win for either.
    a = _cand(sep=27.0, mag=None, source_catalog="bsc5", star_id=1)
    b = _cand(sep=32.0, mag=None, source_catalog="bsc5", star_id=2)
    winner, reason = pick_best_candidate("noirlab", [a, b])
    assert winner is None
    assert "too close together" in reason


def test_bsc5_winner_decisively_closer_still_wins():
    close = _cand(sep=3.0, mag=None, source_catalog="bsc5", star_id=1)
    far = _cand(sep=50.0, mag=None, source_catalog="bsc5", star_id=2)  # > 2x closer's separation
    winner, reason = pick_best_candidate("noirlab", [close, far])
    assert winner is close
    assert "bsc5" in reason


def test_sole_candidate_within_ceiling_accepted():
    winner, reason = pick_best_candidate("koa", [_cand(sep=8.0, mag=15.0)])
    assert winner is not None
    assert winner.phot_g_mean_mag == 15.0


def test_sole_candidate_fainter_than_ceiling_rejected():
    # koa's ceiling is 20.4 -- a lone G=21 candidate should not be trusted
    # just because it's the only thing there.
    winner, reason = pick_best_candidate("koa", [_cand(sep=8.0, mag=21.0)])
    assert winner is None
    assert "ceiling" in reason


def test_unknown_archive_uses_default_ceiling():
    from sync.positional_fallback import DEFAULT_FAINTNESS_CEILING_MAG
    assert faintness_ceiling_mag("some_new_archive") == DEFAULT_FAINTNESS_CEILING_MAG


def test_clear_brightness_contrast_wins():
    bright = _cand(sep=10.0, mag=10.0, gaia_source_id=1)
    faint = _cand(sep=12.0, mag=10.0 + MAG_CONTRAST_THRESHOLD_MAG + 0.5, gaia_source_id=2)
    winner, reason = pick_best_candidate("eso", [faint, bright])
    assert winner is bright
    assert "brightness winner" in reason


def test_insufficient_contrast_rejected():
    a = _cand(sep=10.0, mag=10.0, gaia_source_id=1)
    b = _cand(sep=12.0, mag=10.0 + MAG_CONTRAST_THRESHOLD_MAG - 0.5, gaia_source_id=2)
    winner, reason = pick_best_candidate("eso", [a, b])
    assert winner is None
    assert "mag ahead" in reason


def test_proximity_override_blocks_bright_but_far_winner():
    # A much closer, modestly fainter candidate should block a brighter but
    # far-away one from winning outright -- the transient/crowded-field
    # safeguard (see module docstring point 5).
    bright_far = _cand(sep=60.0, mag=10.0, gaia_source_id=1)
    close_faint = _cand(sep=5.0, mag=10.0 + MAG_CONTRAST_THRESHOLD_MAG + 0.5, gaia_source_id=2)
    winner, reason = pick_best_candidate("eso", [bright_far, close_faint])
    assert winner is None
    assert "closer" in reason


def test_candidates_fainter_than_the_ceiling_do_not_block_the_winner():
    # Since 2026-12-10: a much closer source too faint for this archive (or
    # with no G at all) couldn't have been its target, so it no longer
    # blocks a plausible winner -- e.g. a spurious G~21 Gaia DR4 detection a
    # few arcsec from the logged position, next to the real G=12 star.
    ceiling = faintness_ceiling_mag("eso")
    star = _cand(sep=20.0, mag=12.0, gaia_source_id=1)
    junk = _cand(sep=2.0, mag=ceiling + 1.5, gaia_source_id=2)
    no_g = _cand(sep=1.0, mag=None, gaia_source_id=3)
    winner, reason = pick_best_candidate("eso", [star, junk, no_g])
    assert winner is star
    assert "sole plausible" in reason


def test_close_bright_winner_not_blocked_by_distant_fainter_candidate():
    close_bright = _cand(sep=5.0, mag=10.0, gaia_source_id=1)
    far_faint = _cand(sep=50.0, mag=10.0 + MAG_CONTRAST_THRESHOLD_MAG + 0.5, gaia_source_id=2)
    winner, reason = pick_best_candidate("eso", [close_bright, far_faint])
    assert winner is close_bright


# -- HEALPix helpers -----------------------------------------------------
# See sync/positional_fallback.py's module docstring: source_id's high bits
# encode a nested-scheme HEALPix pixel per ESA's own documentation
# (GAIA-C3-TN-ARI-BAS-020), so these are checked against that encoding
# directly rather than against any live Gaia data.

def test_healpix_source_id_range_matches_documented_encoding():
    shift = 35 + 2 * (12 - GAIA_HEALPIX_LEVEL)
    lo, hi = _healpix_source_id_range(0)
    assert lo == 0
    assert hi == (1 << shift) - 1

    lo2, hi2 = _healpix_source_id_range(1)
    assert lo2 == hi + 1  # pixel 1's range starts right after pixel 0's ends


def test_healpix_cell_and_ring_includes_self_and_neighbours():
    pix = _healpix_cell(200.0, 30.0)
    ring = _healpix_cell_and_ring(pix)
    assert pix in ring
    assert len(ring) >= 5  # itself + most of a ring of 8 (poles can have fewer)


def test_healpix_cell_is_stable_for_nearby_points():
    # Two points a few arcsec apart, nowhere near a pixel boundary, must
    # land in the same cell -- this is the whole basis for batching Gaia
    # round trips by cell instead of by record.
    assert _healpix_cell(150.0, 10.0) == _healpix_cell(150.0001, 10.0001)


# -- Integration test: exercises the one path the pure pick_best_candidate
# unit tests above can't reach -- a live-Gaia hit with no existing `stars`
# row at all gets registered as a new star (via ingest.add_star.
# add_stars_batch) before the holding is upserted. The HEALPix pool fetch
# is mocked at the _gaia_healpix_pool boundary (same seam every other test
# in this file uses -- see test_nearby_records_share_one_healpix_pool_query
# etc.), regardless of whether that boundary's own implementation queries
# the local gaia_source_lite_mirror or (historically) live Gaia TAP.
# add_stars_batch's own astrometry lookup is now offline=True (see
# sync/positional_fallback.py's _process_cell) -- reads gaia_source_lite_
# mirror directly rather than a live Gaia call, so these tests seed that
# table instead of mocking Gaia.launch_job the way test_add_star.py does
# for add_stars_batch's own (still online-by-default) unit tests.

NEW_TEST_GAIA_ID = 900000000000500001


def _insert_mirror_star(cur, source_id, ra, dec, pmra=0.0, pmdec=0.0, mag=10.0):
    cur.execute(
        "INSERT INTO gaia_source_lite_mirror (source_id, ra, dec, pmra, pmdec, phot_g_mean_mag) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (source_id, ra, dec, pmra, pmdec, mag),
    )


def test_run_shitty_positional_match_discovers_untracked_gaia_star(conn, monkeypatch):
    def fake_pool(pixels):
        # ra/dec placed exactly 5" north of the test record's (50.0, 20.0)
        # position, zero proper motion -- separation stays 5" regardless of
        # which epoch it gets propagated to.
        return [(NEW_TEST_GAIA_ID, 50.0, 20.0 + 5.0 / 3600.0, 0.0, 0.0, 10.0)]

    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool", fake_pool)

    with conn.cursor() as cur:
        _insert_mirror_star(cur, NEW_TEST_GAIA_ID, 50.001, 20.001)
    conn.commit()

    rec = RawObservation(
        archive_obs_id="shitty-2", archive_url="http://example.test/shitty-2",
        ra=50.0, dec=20.0, obs_date=date(2020, 1, 1),
    )
    try:
        counts = run_shitty_positional_match(conn, {"unit_test": [rec]})
    finally:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM gaia_source_lite_mirror WHERE source_id = %s", (NEW_TEST_GAIA_ID,))
        conn.commit()
    assert counts["shitty_matched"] == 1

    with conn.cursor() as cur:
        cur.execute(
            "SELECT s.gaia_source_id, h.match_method, h.match_status, h.theta_arcsec "
            "FROM spectroscopy_holdings h JOIN stars s ON s.star_id = h.star_id "
            "WHERE h.archive_code='unit_test' AND h.archive_obs_id='shitty-2'"
        )
        gaia_source_id, method, status, theta = cur.fetchone()
    assert gaia_source_id == NEW_TEST_GAIA_ID
    assert method == "shitty_positional_match"
    assert status == "needs_review"  # never 'matched', by design
    assert theta == pytest.approx(5.0)


class _FakePhaseJob:
    """Simulates a real astroquery Job's phase transitions for testing
    _launch_gaia_job's polling loop without touching the network."""

    def __init__(self, phases, jobid="fake-job-1"):
        self._phases = list(phases)
        self.jobid = jobid
        self._phase = "EXECUTING"

    def is_finished(self):
        return self._phase in ("ERROR", "ABORTED", "COMPLETED")

    def get_phase(self, update=False):
        if update and self._phases:
            self._phase = self._phases.pop(0)
        return self._phase

    def get_results(self):
        return Table({"source_id": [], "ra": [], "dec": [], "pmra": [], "pmdec": [], "phot_g_mean_mag": []})


def test_launch_gaia_job_polls_until_completed(monkeypatch):
    job = _FakePhaseJob(["QUEUED", "EXECUTING", "COMPLETED"])
    monkeypatch.setattr(
        positional_fallback.Gaia, "launch_job_async",
        lambda query, background: job,
    )
    sleeps = []
    monkeypatch.setattr(positional_fallback.time, "sleep", lambda s: sleeps.append(s))

    result = positional_fallback._launch_gaia_job("SELECT 1")

    assert result is job
    assert len(sleeps) == 2  # polled between QUEUED->EXECUTING and EXECUTING->COMPLETED


def test_launch_gaia_job_raises_on_error_phase(monkeypatch):
    job = _FakePhaseJob(["QUEUED", "ERROR"])
    monkeypatch.setattr(
        positional_fallback.Gaia, "launch_job_async",
        lambda query, background: job,
    )
    monkeypatch.setattr(positional_fallback.time, "sleep", lambda s: None)
    monkeypatch.setattr(positional_fallback, "GAIA_LAUNCH_JOB_ATTEMPTS", 1)

    with pytest.raises(RuntimeError, match="ERROR"):
        positional_fallback._launch_gaia_job("SELECT 1")


def test_gaia_healpix_pool_queries_local_mirror(conn):
    """_gaia_healpix_pool now reads gaia_source_lite_mirror (see
    db/migrations/0011) directly rather than launching a live Gaia TAP job
    -- this is the one test that exercises its real implementation instead
    of mocking it at this boundary, since every other test needs to mock it
    away (no local mirror data available in a unit-test environment)."""
    pix = positional_fallback._healpix_cell(50.0, 20.0)
    lo, hi = positional_fallback._healpix_source_id_range(pix)
    inside_id = lo + 1
    outside_id = hi + 1000  # guaranteed outside this pixel's source_id range

    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO gaia_source_lite_mirror (source_id, ra, dec, pmra, pmdec, phot_g_mean_mag) "
            "VALUES (%s, 50.0, 20.0, 1.0, -1.0, 12.5), (%s, 200.0, -60.0, NULL, NULL, NULL)",
            (inside_id, outside_id),
        )
    conn.commit()
    try:
        rows = positional_fallback._gaia_healpix_pool([pix])
        assert rows == [(inside_id, 50.0, 20.0, 1.0, -1.0, 12.5, 2016.0)]  # DR3 pool: fixed 2016.0 epoch
    finally:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM gaia_source_lite_mirror WHERE source_id IN (%s, %s)", (inside_id, outside_id))
        conn.commit()


# -- Cell-batching behavior -----------------------------------------------
# Replaces the old chunk/epoch/sky-bucket tests: the unit of Gaia work is now
# a HEALPix cell, shared across every archive's records that land in it, not
# a per-archive per-decade per-RA/Dec-grid batch.

def test_records_far_apart_on_sky_use_separate_healpix_pool_queries(conn, monkeypatch):
    calls = []

    def fake_pool(pixels):
        calls.append(tuple(pixels))
        return []

    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool", fake_pool)

    a = RawObservation(
        archive_obs_id="cell-a", archive_url="http://example.test/cell-a",
        ra=10.0, dec=10.0, obs_date=date(2020, 1, 1),
    )
    b = RawObservation(
        archive_obs_id="cell-b", archive_url="http://example.test/cell-b",
        ra=200.0, dec=-40.0, obs_date=date(2020, 1, 1),  # far side of the sky
    )
    run_shitty_positional_match(conn, {"unit_test": [a, b]})

    assert len(calls) == 2, "records in unrelated HEALPix cells should not share a pool fetch"


def test_nearby_records_share_one_healpix_pool_query(conn, monkeypatch):
    calls = []

    def fake_pool(pixels):
        calls.append(pixels)
        return []

    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool", fake_pool)

    a = RawObservation(
        archive_obs_id="near-a", archive_url="http://example.test/near-a",
        ra=10.05, dec=10.05, obs_date=date(2020, 1, 1),
    )
    b = RawObservation(
        archive_obs_id="near-b", archive_url="http://example.test/near-b",
        ra=10.06, dec=10.06, obs_date=date(2020, 3, 1),  # different epoch, same cell
    )
    run_shitty_positional_match(conn, {"unit_test": [a, b]})

    assert len(calls) == 1, "records a few arcsec apart should land in the same HEALPix cell"


def test_records_from_different_archives_in_same_cell_share_one_query(conn, monkeypatch):
    calls = []

    def fake_pool(pixels):
        calls.append(pixels)
        return []

    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool", fake_pool)

    a = RawObservation(
        archive_obs_id="arc-a", archive_url="http://example.test/arc-a",
        ra=10.05, dec=10.05, obs_date=date(2020, 1, 1),
    )
    b = RawObservation(
        archive_obs_id="arc-b", archive_url="http://example.test/arc-b",
        ra=10.06, dec=10.06, obs_date=date(2020, 1, 1),
    )
    run_shitty_positional_match(conn, {"unit_test": [a], "eso_raw": [b]})

    assert len(calls) == 1, "a HEALPix cell's pool fetch should be shared across archives"


def test_all_cells_processed_when_more_cells_than_fetch_concurrency(conn, monkeypatch):
    """Fetches are pipelined GAIA_FETCH_CONCURRENCY at a time (see
    run_shitty_positional_match) -- with more occupied cells than that
    window, every cell must still get fetched and committed, not just the
    first batch submitted up front."""
    import threading

    calls = []
    lock = threading.Lock()

    def fake_pool(pixels):
        with lock:
            calls.append(tuple(pixels))
        return []

    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool", fake_pool)
    monkeypatch.setattr(positional_fallback, "GAIA_FETCH_CONCURRENCY", 2)

    # 5 widely separated records -> 5 distinct HEALPix cells, well beyond
    # the concurrency window of 2.
    records = [
        RawObservation(
            archive_obs_id=f"pipe-{i}", archive_url=f"http://example.test/pipe-{i}",
            ra=ra, dec=dec, obs_date=date(2020, 1, 1),
        )
        for i, (ra, dec) in enumerate([(10.0, 10.0), (100.0, -30.0), (190.0, 50.0), (280.0, -60.0), (350.0, 5.0)])
    ]
    counts = run_shitty_positional_match(conn, {"unit_test": records})

    assert len(calls) == 5, "every occupied cell should be fetched, not just the first concurrency window"
    assert counts["no_confident_candidate"] == 5, "every record should still be processed and committed"


def test_epoch_chunk_boundary_preserves_per_record_proper_motion(conn, monkeypatch):
    """_process_cell propagates candidates EPOCH_PROPAGATION_CHUNK_SIZE
    epochs at a time (see matcher.propagate_many_epochs) instead of all at
    once. Forced to 1 here so two records at different epochs land in
    separate chunks -- each must still be matched against the candidate
    propagated to *its own* epoch, not a neighboring chunk's position."""
    monkeypatch.setattr(positional_fallback, "EPOCH_PROPAGATION_CHUNK_SIZE", 1)

    import warnings

    from astropy import units as u
    from astropy.coordinates import SkyCoord
    from astropy.table import Table
    from astropy.time import Time
    from erfa import ErfaWarning

    from sync import matcher

    # A fast mover -- 5000 mas/yr pmra_cosdec from a 2016.0 (Gaia DR3) ref
    # epoch -- so a record correctly propagated to its own observation epoch
    # lands well inside SHITTY_MATCH_RADIUS_ARCSEC (60"), while a record
    # matched against the WRONG epoch's propagated position would miss by
    # several arcsec per year of epoch error -- easily enough to fall
    # outside the radius and catch a chunk-boundary regression.
    source_id = 900000000000000090
    ref_ra, ref_dec = 10.0, 10.0
    pmra, pmdec = 5000.0, 0.0

    def fake_pool(pixels):
        return [(source_id, ref_ra, ref_dec, pmra, pmdec, 12.0)]

    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool", fake_pool)

    # This is a live-Gaia-only (not yet tracked) match, so _process_cell also
    # calls ingest.add_star.add_stars_batch to register the star -- offline=
    # True there now (see sync/positional_fallback.py), so this seeds
    # gaia_source_lite_mirror instead of mocking a live Gaia call.
    with conn.cursor() as cur:
        _insert_mirror_star(cur, source_id, ref_ra, ref_dec, pmra, pmdec, 12.0)
    conn.commit()

    def propagate_to(obs_date_) -> tuple[float, float]:
        jyear = matcher._to_jyear(obs_date_)
        coord = SkyCoord(
            ra=ref_ra * u.deg, dec=ref_dec * u.deg,
            pm_ra_cosdec=pmra * u.mas / u.yr, pm_dec=pmdec * u.mas / u.yr,
            obstime=Time(2016.0, format="jyear"), frame="icrs",
        )
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", category=ErfaWarning, message=".*distance overridden.*")
            moved = coord.apply_space_motion(new_obstime=Time(jyear, format="jyear"))
        return moved.ra.deg, moved.dec.deg

    date_a, date_b = date(2018, 1, 1), date(2022, 1, 1)
    ra_a, dec_a = propagate_to(date_a)
    ra_b, dec_b = propagate_to(date_b)

    rec_a = RawObservation(
        archive_obs_id="chunk-epoch-a", archive_url="http://example.test/chunk-epoch-a",
        ra=ra_a, dec=dec_a, obs_date=date_a,
    )
    rec_b = RawObservation(
        archive_obs_id="chunk-epoch-b", archive_url="http://example.test/chunk-epoch-b",
        ra=ra_b, dec=dec_b, obs_date=date_b,
    )

    try:
        counts = run_shitty_positional_match(conn, {"unit_test": [rec_a, rec_b]})
    finally:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM gaia_source_lite_mirror WHERE source_id = %s", (source_id,))
        conn.commit()
    assert counts["shitty_matched"] == 2

    with conn.cursor() as cur:
        cur.execute(
            "SELECT h.archive_obs_id, s.gaia_source_id FROM spectroscopy_holdings h "
            "LEFT JOIN stars s ON s.star_id = h.star_id "
            "WHERE h.archive_code='unit_test' AND h.archive_obs_id IN ('chunk-epoch-a','chunk-epoch-b')"
        )
        rows = dict(cur.fetchall())

    assert rows["chunk-epoch-a"] == source_id
    assert rows["chunk-epoch-b"] == source_id


def test_epoch_bucket_rounds_to_nearest_grid_point():
    """See EPOCH_BUCKET_YEARS's own docstring for the Barnard's-Star-based
    (matcher.MAX_PM_ARCSEC_PER_YEAR = 10.3"/yr, the fastest known real star)
    safety margin justifying this rounding."""
    assert _epoch_bucket(2020.0) == pytest.approx(2020.0)
    assert _epoch_bucket(2020.0 + EPOCH_BUCKET_YEARS) == pytest.approx(2020.0 + EPOCH_BUCKET_YEARS)
    # A few days off the grid still rounds to the same bucket as the exact
    # grid point -- this is the whole point (collapsing near-unique dates).
    assert _epoch_bucket(2020.03) == pytest.approx(2020.0)
    assert _epoch_bucket(2020.07) == pytest.approx(2020.1)


def test_nearby_observation_dates_collapse_into_one_epoch_bucket(conn, monkeypatch):
    """With _epoch_chunk_size forced to 1 (same externally-observable shape
    as the real incident: an unusually large candidate pool collapses
    chunk_size to 1 on its own -- see EPOCH_BUCKET_YEARS's docstring),
    records observed a few days apart used to each need their own
    exact-jyear chunk, i.e. a separate matcher.propagate_many_epochs call
    per date. Bucketed to the nearest EPOCH_BUCKET_YEARS, dates this close
    now share one bucket, so the candidate pool both records fall in is only
    ever propagated once instead of twice."""
    monkeypatch.setattr(positional_fallback, "EPOCH_PROPAGATION_CHUNK_SIZE", 1)

    source_id = 900000000000000094
    monkeypatch.setattr(
        positional_fallback, "_gaia_healpix_pool",
        lambda pixels: [(source_id, 10.0, 10.0, 0.0, 0.0, 12.0)],
    )

    # This is a live-Gaia-only (not yet tracked) match, so _process_cell also
    # calls ingest.add_star.add_stars_batch to register the star -- offline=
    # True there now (see sync/positional_fallback.py), so this seeds
    # gaia_source_lite_mirror instead of mocking a live Gaia call.
    with conn.cursor() as cur:
        _insert_mirror_star(cur, source_id, 10.0, 10.0, mag=12.0)
    conn.commit()

    from sync import matcher as matcher_module

    calls = []
    real_propagate_many_epochs = matcher_module.propagate_many_epochs

    def counting_propagate_many_epochs(star_rows, obs_jyears):
        calls.append(list(obs_jyears))
        return real_propagate_many_epochs(star_rows, obs_jyears)

    monkeypatch.setattr(matcher_module, "propagate_many_epochs", counting_propagate_many_epochs)

    # 3 days apart -- well inside one EPOCH_BUCKET_YEARS (0.1yr ~ 36.5 days)
    # bucket, but different exact jyear values, so the pre-bucketing code
    # would have needed two separate size-1 chunks/calls here.
    rec_a = RawObservation(
        archive_obs_id="epoch-bucket-a", archive_url="http://example.test/epoch-bucket-a",
        ra=10.0, dec=10.0, obs_date=date(2020, 6, 1),
    )
    rec_b = RawObservation(
        archive_obs_id="epoch-bucket-b", archive_url="http://example.test/epoch-bucket-b",
        ra=10.0, dec=10.0, obs_date=date(2020, 6, 4),
    )

    try:
        counts = run_shitty_positional_match(conn, {"unit_test": [rec_a, rec_b]})
    finally:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM gaia_source_lite_mirror WHERE source_id = %s", (source_id,))
        conn.commit()
    assert counts["shitty_matched"] == 2

    # No tracked stars are pre-inserted for this fresh source_id, so every
    # call here is the live (mirror-pool) propagation -- one candidate, one
    # call per distinct epoch bucket.
    live_pool_calls = [c for c in calls if len(c) == 1]
    assert len(live_pool_calls) == 1, (
        f"expected the two nearby dates to share one bucketed propagation call, got {calls}"
    )


def test_multiple_tracked_candidates_across_epochs_does_not_crash(conn, monkeypatch):
    """Reproduces a real crash found live on morgan (2026-08-27): slicing
    matcher.propagate_many_epochs's broadcast SkyCoord per epoch and passing
    it through search_around_sky raised a raw astropy IndexError from a
    non-materialized obstime array -- but only once 2+ candidates were
    involved (a single-candidate cell, like
    test_epoch_chunk_boundary_preserves_per_record_proper_motion above,
    never exercised the fancy-indexing path that triggered it). Two tracked
    stars in the same field plus two distinct observation epochs reproduces
    the exact shape that crashed."""
    with conn.cursor() as cur:
        _insert_star(cur, 900000000000000091, 10.0, 10.0)
        _insert_star(cur, 900000000000000092, 10.01, 10.01)  # ~51" away -- a second candidate in the same field
    conn.commit()

    monkeypatch.setattr(positional_fallback, "_gaia_healpix_pool", lambda pixels: [])

    rec_a = RawObservation(
        archive_obs_id="multi-cand-a", archive_url="http://example.test/multi-cand-a",
        ra=10.0, dec=10.0, obs_date=date(2018, 1, 1),
    )
    rec_b = RawObservation(
        archive_obs_id="multi-cand-b", archive_url="http://example.test/multi-cand-b",
        ra=10.0, dec=10.0, obs_date=date(2022, 1, 1),
    )

    counts = run_shitty_positional_match(conn, {"unit_test": [rec_a, rec_b]})
    assert counts["shitty_matched"] + counts["no_confident_candidate"] == 2


def test_epoch_chunk_size_shrinks_for_large_candidate_pools():
    """Reproduces the shape of a real incident: a live morgan run (2026-08-27)
    hit a dense/galactic-plane cell whose Gaia candidate pool held tens of
    thousands of sources, and the flat EPOCH_PROPAGATION_CHUNK_SIZE=2000
    alone produced a single propagated-array allocation that spiked RSS from
    ~6GB to ~23GB in under a minute -- had to be killed before OOM-killing
    the host. _epoch_chunk_size must shrink well below the flat cap once
    candidate_count is large enough that candidate_count * cap would exceed
    PROPAGATION_ARRAY_ELEMENT_BUDGET."""
    # Small pool: budget doesn't bind, flat cap wins.
    assert _epoch_chunk_size(1) == EPOCH_PROPAGATION_CHUNK_SIZE
    assert _epoch_chunk_size(10) == EPOCH_PROPAGATION_CHUNK_SIZE

    # Large pool (the real incident's shape): budget must bind and the
    # resulting element count must stay within it.
    large_pool = 40_000
    chunk_size = _epoch_chunk_size(large_pool)
    assert chunk_size < EPOCH_PROPAGATION_CHUNK_SIZE
    assert large_pool * chunk_size <= PROPAGATION_ARRAY_ELEMENT_BUDGET

    # Never zero, even for a pool larger than the whole budget -- must
    # still make forward progress (one epoch at a time) rather than hang.
    assert _epoch_chunk_size(PROPAGATION_ARRAY_ELEMENT_BUDGET * 10) == 1
