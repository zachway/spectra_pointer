from astropy.table import Table

from ingest import add_star
from tests.conftest import TEST_ID_LOW


def test_launch_gaia_job_retries_transient_failure(monkeypatch):
    """A couple of bad responses (the HTML-error-page failure mode seen live
    against Gaia's TAP+ endpoint) shouldn't kill the whole sync — retry
    should clear it once the transient blip passes."""
    monkeypatch.setattr(add_star.time, "sleep", lambda _seconds: None)

    calls = []

    def flaky_launch_job(query):
        calls.append(query)
        if len(calls) < 3:
            raise ValueError("Not a gzipped file (b'<h')")
        return "ok"

    monkeypatch.setattr(add_star.Gaia, "launch_job", flaky_launch_job)

    result = add_star._launch_gaia_job("SELECT 1")

    assert result == "ok"
    assert len(calls) == 3


def test_launch_gaia_job_with_deadline_raises_gaia_timeout(monkeypatch):
    import threading

    release = threading.Event()
    calls = []

    def slow_launch_job(query):
        calls.append(query)
        release.wait(5)
        return "too late"

    monkeypatch.setattr(add_star.Gaia, "launch_job", slow_launch_job)
    try:
        add_star._launch_gaia_job("SELECT 1", deadline_s=0.2)
        assert False, "expected GaiaTimeout"
    except add_star.GaiaTimeout:
        pass
    finally:
        release.set()
    # One attempt only -- no retry backoff eating into a web request.
    assert calls == ["SELECT 1"]


def test_launch_gaia_job_with_deadline_returns_a_fast_answer(monkeypatch):
    monkeypatch.setattr(add_star.Gaia, "launch_job", lambda query: "ok")
    assert add_star._launch_gaia_job("SELECT 1", deadline_s=5) == "ok"


def test_launch_gaia_job_raises_after_exhausting_attempts(monkeypatch):
    monkeypatch.setattr(add_star.time, "sleep", lambda _seconds: None)

    def always_fails(query):
        raise ValueError("Not a gzipped file (b'<h')")

    monkeypatch.setattr(add_star.Gaia, "launch_job", always_fails)

    try:
        add_star._launch_gaia_job("SELECT 1")
        assert False, "expected _launch_gaia_job to raise"
    except ValueError:
        pass


def test_resolve_stellar_gaia_ids_batch_keeps_earlier_chunks_when_a_later_one_fails(monkeypatch):
    """A SIMBAD hiccup (404/timeout/etc.) on one chunk of a multi-chunk batch
    used to blow away every name resolved by chunks that already succeeded,
    because the exception propagated out of the whole function instead of
    just skipping the chunk that failed."""
    monkeypatch.setattr(add_star, "SIMBAD_BATCH_CHUNK_SIZE", 1)

    good_result = Table({
        "user_specified_id": ["proxima centauri"],
        "otype": ["PM*"],
        "ids": ["Gaia DR3 5853498713190525696|NAME Proxima Centauri"],
    })

    query_calls = []

    def flaky_query_objects(chunk, *fields):
        query_calls.append(list(chunk))
        if chunk == ["sirius b"]:
            raise TimeoutError("SIMBAD read timed out")
        return good_result

    monkeypatch.setattr(add_star.simbad_servers, "query_objects", flaky_query_objects)

    result = add_star.resolve_stellar_gaia_ids_batch(["proxima centauri", "sirius b"])

    assert result == {"proxima centauri": 5853498713190525696}
    assert len(query_calls) == 2


def test_is_stellar_otype():
    for otype in ("*", "PM*", "SN*", "PN", "Psr", "HXB", "LXB", "HX?", "CV?", " PN ", "s*b", "s*r", "s*y", "Y*O"):
        assert add_star.is_stellar_otype(otype), otype
    for otype in (None, "", "G", "AGN", "QSO", "OpC", "HII", "SNR", "ev", "Pl", "HH", "PN?"):
        assert not add_star.is_stellar_otype(otype), otype


def test_simbad_spelling_respaces_squashed_variable_star_names():
    for given, expected in {
        "DODra": "DO Dra", "LYHya": "LY Hya", "Z-CHA": "Z Cha", "V404_CYG": "V404 Cyg",
        "rcra": "R CrA", "LUTRA": "LU TrA", "V4334-SGR": "V4334 Sgr",
    }.items():
        assert add_star.simbad_spelling(given) == expected
    for unchanged in (
        "DO Dra", "muCen", "MU-CEN", "piAqr", "alfLyr", "Vega", "HD 128620", "NGC1512", "V12Cyg", "ACar", "DODraX",
    ):
        assert add_star.simbad_spelling(unchanged) == unchanged


def test_resolve_stellar_gaia_ids_batch_returns_squashed_names_as_given(monkeypatch):
    """GTC logs DO Dra as "DODra", which SIMBAD doesn't know. The result has
    to be keyed by the archive's own spelling: discover_stars caches that as
    the star's alias, and it's what the matcher looks up."""
    asked = []

    def query_objects(chunk, *fields):
        asked.extend(chunk)
        return Table({"user_specified_id": ["DO Dra"], "otype": ["CV*"], "ids": ["V* DO Dra|Gaia DR3 7"]})

    monkeypatch.setattr(add_star.simbad_servers, "query_objects", query_objects)

    assert add_star.resolve_stellar_gaia_ids_batch(["DODra", "DO Dra", "DO-DRA"]) == {
        "DODra": 7, "DO Dra": 7, "DO-DRA": 7
    }
    assert asked == ["DO Dra"]


def test_resolve_stellar_gaia_ids_batch_keeps_planetary_nebulae(monkeypatch):
    """LMC N66 is SIMBAD type 'PN' with a Gaia DR3 id; the old "ends in '*'"
    rule dropped it, leaving all its spectra unattached."""
    result = Table({
        "user_specified_id": ["LMC N66", "NGC 1", "PN without Gaia"],
        "otype": ["PN", "G", "PN"],
        "ids": ["SV* HV  5967|Gaia DR3 4660144317704532224", "Gaia DR3 1", "PN X"],
    })
    monkeypatch.setattr(add_star.simbad_servers, "query_objects", lambda chunk, *fields: result)

    assert add_star.resolve_stellar_gaia_ids_batch(["LMC N66", "NGC 1", "PN without Gaia"]) == {
        "LMC N66": 4660144317704532224
    }


def test_add_stars_batch_falls_back_to_offline_after_gaia_tap_exhausts_retries(conn, monkeypatch):
    """A live Gaia TAP call that exhausts retries mid-batch (see
    _launch_gaia_job) shouldn't fail the whole add_stars_batch call -- it
    should fall back to the local gaia_source_lite_mirror for that chunk and
    every remaining chunk, and report gaia_degraded so a caller (sync.main's
    sync_archive) can go sticky-offline for the rest of that archive."""
    monkeypatch.setattr(add_star, "BATCH_CHUNK_SIZE", 1)

    ids = [TEST_ID_LOW + 10, TEST_ID_LOW + 11]
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO gaia_source_lite_mirror (source_id, ra, dec, pmra, pmdec, phot_g_mean_mag) "
            "VALUES (%s, 10.0, 20.0, 1.0, -1.0, 12.0), (%s, 11.0, 21.0, 2.0, -2.0, 13.0)",
            tuple(ids),
        )
    conn.commit()

    online_calls = []

    def flaky_online(chunk):
        online_calls.append(list(chunk))
        raise ValueError("Not a gzipped file (b'<h')")

    monkeypatch.setattr(add_star, "_fetch_astrometry_online", flaky_online)

    try:
        result = add_star.add_stars_batch(conn, ids)

        assert result.added == 2
        assert result.gaia_degraded is True
        # BATCH_CHUNK_SIZE=1 means two chunks -- only the first should ever
        # attempt the live call; once it fails, the second skips straight
        # to the local mirror instead of retrying a TAP that just proved
        # itself unreachable.
        assert len(online_calls) == 1

        with conn.cursor() as cur:
            cur.execute(
                "SELECT gaia_source_id, ra, dec, pmra, pmdec, parallax, phot_g_mean_mag "
                "FROM stars WHERE gaia_source_id = ANY(%s) ORDER BY gaia_source_id",
                (ids,),
            )
            rows = cur.fetchall()
        assert rows == [
            (ids[0], 10.0, 20.0, 1.0, -1.0, None, 12.0),
            (ids[1], 11.0, 21.0, 2.0, -2.0, None, 13.0),
        ]
    finally:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM gaia_source_lite_mirror WHERE source_id = ANY(%s)", (ids,))
        conn.commit()
