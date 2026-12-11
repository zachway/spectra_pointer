import gzip
import io

import numpy as np
from astropy.io import fits

from sync.archives import sdss_v_apogee as m


def _mwm_all_visit(path, rows):
    """A tiny mwmAllVisit look-alike: a BOSS HDU first (to prove the APOGEE
    HDU is picked by its INSTRMNT header, not position), then the APOGEE
    HDU holding `rows`."""
    def col(name, fmt, values):
        return fits.Column(name=name, format=fmt, array=np.array(values))

    keys = ("release", "gaia_dr3_source_id", "apred", "telescope", "field", "plate", "fiber", "mjd",
            "date_obs", "obj", "input_ra", "input_dec", "ra", "dec")
    v = {k: [r[k] for r in rows] for k in keys}
    apogee = fits.BinTableHDU.from_columns([
        col("release", "5A", v["release"]),
        col("gaia_dr3_source_id", "K", v["gaia_dr3_source_id"]),
        col("apred", "3A", v["apred"]),
        col("telescope", "6A", v["telescope"]),
        col("field", "20A", v["field"]),
        col("plate", "6A", v["plate"]),
        col("fiber", "J", v["fiber"]),
        col("mjd", "J", v["mjd"]),
        col("date_obs", "26A", v["date_obs"]),
        col("obj", "18A", v["obj"]),
        col("input_ra", "E", v["input_ra"]),
        col("input_dec", "E", v["input_dec"]),
        col("ra", "E", v["ra"]),
        col("dec", "E", v["dec"]),
    ])
    apogee.header["INSTRMNT"] = "APOGEE"
    boss = fits.BinTableHDU.from_columns([fits.Column(name="release", format="5A", array=np.array(["sdss5"]))])
    boss.header["INSTRMNT"] = "BOSS"
    fits.HDUList([fits.PrimaryHDU(), boss, apogee]).writeto(path)


def _row(mjd, fiber, release="sdss5", gaia=2198082215349388160, obj="2M22012962+5543420",
         field="101767", plate="7721", input_ra=330.37308, ra=330.37323):
    return {
        "release": release, "gaia_dr3_source_id": gaia, "apred": "1.3", "telescope": "apo25m",
        "field": field, "plate": plate, "fiber": fiber, "mjd": mjd,
        "date_obs": "2022-11-30T04:08:10.793000", "obj": obj,
        "input_ra": input_ra, "input_dec": 55.72763, "ra": ra, "dec": 55.727867,
    }


def test_reads_only_sdss5_rows_sorted_by_mjd(tmp_path):
    path = tmp_path / "mwm.fits"
    _mwm_all_visit(path, [_row(59943, 35), _row(57000, 1, release="dr17"), _row(59913, 35)])
    cols = m.read_sdss5_visits(str(path))
    assert cols["mjd"].tolist() == [59913, 59943]
    assert cols["release"].tolist() == ["sdss5", "sdss5"]


def test_records_match_the_real_apvisit_layout():
    cols = {k: np.array([v]) for k, v in _row(59913, 35).items()}
    (rec,) = m.sdss5_records(cols, 0, 1)
    # The real DR19/DR20 file for Gaia DR3 2198082215349388160's first visit.
    assert rec.archive_url == (
        "https://data.sdss.org/sas/dr20/spectro/apogee/redux/1.3/visit/apo25m/101767/7721/59913/"
        "apVisit-1.3-apo25m-7721-59913-035.fits"
    )
    assert rec.archive_obs_id == "apo25m-7721-59913-035"
    assert rec.gaia_source_id == 2198082215349388160
    assert rec.obs_date.isoformat() == "2022-11-30"
    assert rec.raw_target_name == "2MASS J22012962+5543420"
    assert rec.instrument == "APOGEE"
    assert rec.reduction_status == "reduced"
    assert abs(rec.ra - 330.37308) < 1e-4  # input (targeted) position first


def test_missing_gaia_id_falls_back_to_name_and_position():
    cols = {k: np.array([v]) for k, v in _row(59913, 7, gaia=-1, obj="TIC123", input_ra=np.nan).items()}
    (rec,) = m.sdss5_records(cols, 0, 1)
    assert rec.gaia_source_id is None
    assert rec.raw_target_name == "TIC123"
    assert abs(rec.ra - 330.37323) < 1e-4  # catalog ra/dec when input_ra is not finite


def test_pages_never_split_an_mjd():
    mjds = np.array([1, 1, 2, 2, 2, 3, 4, 4])
    assert m._page_end(mjds, 0, 3) == 5  # 3rd row is MJD 2 -> take all of MJD 2
    assert m._page_end(mjds, 5, 3) == 8
    assert m._page_end(mjds, 0, 100) == 8


def test_fetch_walks_dr17_then_sdss5_pages_then_stops(tmp_path, monkeypatch):
    path = tmp_path / "mwm.fits"
    _mwm_all_visit(path, [_row(59913, 35), _row(59943, 35), _row(60000, 1, plate="9000")])
    gz = tmp_path / "mwm.fits.gz"
    gz.write_bytes(gzip.compress(path.read_bytes()))
    cache = tmp_path / "cache"
    monkeypatch.setattr(m, "CACHE_DIR", str(cache))
    monkeypatch.setattr(m, "MWM_CACHE_PATH", str(cache / "mwm.fits"))
    monkeypatch.setattr(m, "MWM_GZ_CACHE_PATH", str(cache / "mwm.fits.gz"))
    monkeypatch.setattr(m, "_visits_cache", None)
    monkeypatch.setattr(m, "PAGE_SIZE", 2)

    class FakeResp:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def raise_for_status(self):
            pass

        def iter_content(self, chunk_size):
            yield self.body

    downloads = []

    def fake_get(url, **kwargs):
        downloads.append(url)
        return FakeResp(gz.read_bytes())

    monkeypatch.setattr(m.requests, "get", fake_get)
    dr17_pages = iter([["star"], []])
    monkeypatch.setattr(m, "_fetch_dr17", lambda cursor: (next(dr17_pages), {**cursor, "last_apogee_id": "x"}))

    recs, cursor = m.fetch({})
    assert recs == ["star"] and "dr17_done" not in cursor

    recs, cursor = m.fetch(cursor)  # DR17 exhausted -> first SDSS-V page
    assert cursor["dr17_done"] is True
    assert [r.archive_obs_id for r in recs] == ["apo25m-7721-59913-035", "apo25m-7721-59943-035"]
    assert cursor["last_mjd"] == 59943

    recs, cursor = m.fetch(cursor)
    assert [r.archive_obs_id for r in recs] == ["apo25m-9000-60000-001"]

    recs, cursor = m.fetch(cursor)  # caught up: cache dropped, source marked done
    assert recs == []
    assert cursor["sdss5_done_source"] == m.MWM_ALL_VISIT_URL
    assert not any(cache.iterdir())
    assert downloads == [m.MWM_ALL_VISIT_URL]  # one download for the whole walk

    recs, cursor = m.fetch(cursor)  # later weekly runs: no re-download
    assert recs == [] and downloads == [m.MWM_ALL_VISIT_URL]


def test_viewer_plots_an_apvisit_as_three_ascending_chips(monkeypatch):
    from webapp import spectrum_viewer

    pix = np.arange(100, dtype=float)
    # Real layout: rows red -> blue, wavelength descending within a chip.
    wave = np.stack([16950 - pix, 16430 - pix, 15804 - pix])
    hdul = fits.HDUList([
        fits.PrimaryHDU(),
        fits.ImageHDU(np.ones((3, 100), dtype=np.float32), name="FLUX"),
        fits.ImageHDU(np.full((3, 100), 0.1, dtype=np.float32), name="ERROR"),
        fits.ImageHDU(np.zeros((3, 100), dtype=np.int16), name="MASK"),
        fits.ImageHDU(wave, name="WAVELENGTH"),
    ])
    buf = io.BytesIO()
    hdul.writeto(buf)
    monkeypatch.setattr(spectrum_viewer, "_fetch_bytes", lambda url: buf.getvalue())
    result = spectrum_viewer._parse_sdss_v_apogee(
        {"archive_url": "https://data.sdss.org/sas/dr20/spectro/apogee/redux/1.3/visit/apo25m/1/2/3/apVisit-1.3-apo25m-2-3-004.fits"}
    )
    starts = [s["wavelength"][0] for s in result["segments"]]
    assert starts == sorted(starts) and len(starts) == 3
    for s in result["segments"]:
        assert list(s["wavelength"]) == sorted(s["wavelength"])
