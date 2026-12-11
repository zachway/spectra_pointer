"""SDSS APOGEE -- two sources under one archive code:

1. DR17 apStar (SDSS-III/IV, APOGEE-1/2) -- SkyServer CAS SQL against
   apogeeStar, direct Gaia EDR3 source_id column.
2. SDSS-V APOGEE visits (DR19/DR20, apred 1.3) -- the astra mwmAllVisit
   bulk summary file, direct Gaia DR3 source_id column.

Until 2026-12-11 only (1) existed, so despite the archive's "SDSS-V"
display name every SDSS-V-era APOGEE spectrum was missing -- e.g. Gaia DR3
2198082215349388160 (2M22012962+5543420, two apo25m visits in DR19 with an
empty sdss4_apogee_id, i.e. never observed before SDSS-V) had no holding at
all. CAS apogeeStar is the DR17 table carried forward unchanged: prod had
exactly 657,135 rows from it, DR17's unique-star count.

--- (1) DR17 apStar ---

apStar is the per-star *combined* spectrum (cumulative across visits, per
project decision -- one row per star, not per visit, so no obs_date).
apstar_id isn't numeric (it's a composite string like
"apogee.apo1m.stars.Bestars.2M...") so pagination watermarks on apogee_id
(the 2MASS-style id) instead, which sorts consistently even if not
chronologically. DR17 is frozen, so once a page comes back empty the
cursor records dr17_done and later runs skip SkyServer entirely -- a CAS
outage can't block the SDSS-V phase. A reconcile re-walk resets the cursor
to {} and re-walks both phases, same as before.

--- (2) SDSS-V visits ---

Source: spectro/astra/0.6.0/summary/mwmAllVisit-0.6.0.fits.gz (935MB gzip,
4.6GB uncompressed), the HDU whose INSTRMNT header is 'APOGEE'. That HDU
mixes release='dr17' rows (SDSS-IV visits, already covered per-star by (1))
with release='sdss5' rows; only the latter are taken. Observed 2026-12-11
in the DR19 file (byte-identical under the dr20/ path, same sha1):
856,514 sdss5 visits, all apo25m / apred 1.3 / filetype apVisit, MJD
59146-60130, 846,923 with a Gaia DR3 id (384,263 distinct stars), 9,591
with gaia_dr3_source_id = -1/0 (those go through name -> position
matching instead). (telescope, field, plate, mjd, fiber) is unique.

DR20's own astra 0.8.1 summaries are BOSS-side re-runs; the APOGEE
reduction is still apred 1.3 in DR20 (spectro/apogee/redux/ lists only
1.3/ and dr17/), so 0.6.0's APOGEE HDU is the complete SDSS-V APOGEE set.

One row per *visit*, like sdss_v_optical (BOSS) -- each with an obs_date
and a direct link to its apVisit FITS file. The path pattern matches
allVisit-1.3-apo25m.fits's own `uri` column exactly and was live-checked
(HTTP 200) for both a numeric field (101767) and a named plate-era field
(AQM_334.95_+00.90). The valid/on_target/assigned flags are 0 for exactly
the plate-era visits (MJD <= 59392) and 1 for every robot (FPS) era visit
(MJD >= 59560): FPS-assignment metadata, not a quality cut, so no filter
on them.

archive_obs_id is "{telescope}-{plate}-{mjd}-{fiber:03d}" -- the apVisit
filename minus the apred version, so a future apred bump keeps the same id
and the upsert updates the row instead of duplicating it (the
sdss_v_optical specobjid lesson, PR #170). It can't collide with DR17's
"2M..." apogee_id-shaped ids.

Paginated by MJD: each page is the next run of whole MJDs adding up to at
least PAGE_SIZE visits, so an interrupted first sync keeps its progress
instead of redoing all ~850k rows. The file is downloaded and decompressed
once into CACHE_DIR, read through an astropy memmap (only the needed
columns), and deleted once a page comes back empty, the same as
sdss_v_optical's spAll cache.

reduction_status is hardcoded 'reduced' for both -- apStar and apVisit are
pipeline-reduced, wavelength-calibrated spectra, never raw CCD frames; SDSS
has no public raw-frame distribution path at all.
"""

from __future__ import annotations

import gzip
import os
import re
import shutil
from datetime import date

import numpy as np
import requests
from astropy.io import fits

from sync.base import RawObservation

# --- (1) DR17 apStar via CAS ---

SQL_URL = "https://skyserver.sdss.org/dr20/SkyServerWS/SearchTools/SqlSearch"

QUERY = """
SELECT TOP {page_size} apogee_id, telescope, field, [file], gaiaedr3_source_id, ra, dec
FROM apogeeStar
WHERE gaiaedr3_source_id IS NOT NULL AND apogee_id > '{last_apogee_id}'
ORDER BY apogee_id ASC
"""

PAGE_SIZE = 50000

# Observed against DR20: dr17 is still the reduction pipeline version,
# independent of the DR19/DR20 data-release path it's served under.
SPECTRUM_URL = "https://data.sdss.org/sas/dr20/spectro/apogee/redux/dr17/stars/{telescope}/{field}/{file}"

# --- (2) SDSS-V visits via astra mwmAllVisit ---

MWM_ALL_VISIT_URL = "https://data.sdss.org/sas/dr20/spectro/astra/0.6.0/summary/mwmAllVisit-0.6.0.fits.gz"

APVISIT_URL = (
    "https://data.sdss.org/sas/dr20/spectro/apogee/redux/{apred}/visit/{telescope}/{field}/{plate}/{mjd}/"
    "apVisit-{apred}-{telescope}-{plate}-{mjd}-{fiber:03d}.fits"
)

# Not under public_html (morgan and joy share that NFS home, and Apache
# serves it publicly) -- scratch space, not something to publish.
CACHE_DIR = os.environ.get("SDSS_V_APOGEE_CACHE_DIR", os.path.expanduser("~/.cache/spectra_pointer"))
MWM_GZ_CACHE_PATH = os.path.join(CACHE_DIR, "mwmAllVisit-0.6.0.fits.gz")
MWM_CACHE_PATH = os.path.join(CACHE_DIR, "mwmAllVisit-0.6.0.fits")

MWM_COLUMNS = (
    "release", "gaia_dr3_source_id", "apred", "telescope", "field", "plate", "fiber", "mjd",
    "date_obs", "obj", "input_ra", "input_dec", "ra", "dec",
)

_TWOMASS_OBJ_RE = re.compile(r"^2M(\d{8}[+-]\d{7})$")


def _fetch_dr17(cursor: dict) -> tuple[list[RawObservation], dict]:
    last_apogee_id = cursor.get("last_apogee_id", "")

    resp = requests.get(
        SQL_URL,
        params={"cmd": QUERY.format(page_size=PAGE_SIZE, last_apogee_id=last_apogee_id), "format": "json"},
        timeout=120,
    )
    resp.raise_for_status()
    rows = resp.json()[0]["Rows"]

    records = []
    max_apogee_id = last_apogee_id
    for row in rows:
        apogee_id = row["apogee_id"]
        max_apogee_id = max(max_apogee_id, apogee_id)
        records.append(
            RawObservation(
                archive_obs_id=apogee_id,
                archive_url=SPECTRUM_URL.format(telescope=row["telescope"], field=row["field"], file=row["file"]),
                instrument="APOGEE",
                gaia_source_id=int(row["gaiaedr3_source_id"]),
                ra=float(row["ra"]),
                dec=float(row["dec"]),
                reduction_status="reduced",
            )
        )

    return records, {**cursor, "last_apogee_id": max_apogee_id}


def _ensure_mwm_cached() -> None:
    if os.path.exists(MWM_CACHE_PATH):
        return
    os.makedirs(CACHE_DIR, exist_ok=True)
    if not os.path.exists(MWM_GZ_CACHE_PATH):
        tmp_gz = MWM_GZ_CACHE_PATH + ".tmp"
        with requests.get(MWM_ALL_VISIT_URL, stream=True, timeout=600) as resp:
            resp.raise_for_status()
            with open(tmp_gz, "wb") as f:
                for chunk in resp.iter_content(chunk_size=1 << 20):
                    f.write(chunk)
        # Renamed into place only after a full download, so an interrupted
        # run can't leave a half-written file that looks present.
        os.rename(tmp_gz, MWM_GZ_CACHE_PATH)
    # Decompressed to disk once: astropy can't memmap a .gz, and reading it
    # directly would inflate all 4.6GB into memory on every page.
    tmp_fits = MWM_CACHE_PATH + ".tmp"
    with gzip.open(MWM_GZ_CACHE_PATH, "rb") as src, open(tmp_fits, "wb") as dst:
        shutil.copyfileobj(src, dst, length=1 << 24)
    os.rename(tmp_fits, MWM_CACHE_PATH)
    os.remove(MWM_GZ_CACHE_PATH)


def _clear_mwm_cache() -> None:
    for path in (MWM_CACHE_PATH, MWM_GZ_CACHE_PATH):
        if os.path.exists(path):
            os.remove(path)


def _apogee_hdu(hdul: fits.HDUList) -> fits.BinTableHDU:
    for hdu in hdul:
        if isinstance(hdu, fits.BinTableHDU) and hdu.header.get("INSTRMNT", "").strip() == "APOGEE":
            return hdu
    raise ValueError("mwmAllVisit has no HDU with INSTRMNT = 'APOGEE'")


def read_sdss5_visits(path: str) -> dict[str, np.ndarray]:
    """The release='sdss5' rows of mwmAllVisit's APOGEE HDU, as plain
    in-memory column arrays (strings stripped), sorted by MJD."""
    with fits.open(path, memmap=True) as hdul:
        data = _apogee_hdu(hdul).data
        release = np.char.strip(np.asarray(data["release"]).astype(str))
        keep = np.flatnonzero(release == "sdss5")
        cols = {}
        for name in MWM_COLUMNS:
            col = np.asarray(data[name])[keep]
            if col.dtype.kind in ("S", "U"):
                col = np.char.strip(col.astype(str))
            cols[name] = col
    order = np.argsort(cols["mjd"], kind="stable")
    return {name: col[order] for name, col in cols.items()}


def _page_end(mjds: np.ndarray, start: int, page_size: int) -> int:
    """End index (exclusive) of the page starting at `start` in the
    MJD-sorted `mjds`: at least page_size rows, extended to the end of the
    last MJD so a night is never split across pages (the cursor is a plain
    last_mjd watermark)."""
    end = min(start + page_size, len(mjds))
    if end < len(mjds):
        end = int(np.searchsorted(mjds, mjds[end - 1], side="right"))
    return end


def _position(cols: dict[str, np.ndarray], i: int) -> tuple[float | None, float | None]:
    # input_ra/input_dec is the position the fiber was targeted at; ra/dec
    # (the SDSS-V catalog position) is the fallback. Both were finite for
    # every sdss5 row in 0.6.0 -- the fallback is just a guard.
    for ra_col, dec_col in (("input_ra", "input_dec"), ("ra", "dec")):
        ra, dec = float(cols[ra_col][i]), float(cols[dec_col][i])
        if np.isfinite(ra) and np.isfinite(dec) and -90.0 <= dec <= 90.0:
            return ra, dec
    return None, None


def _target_name(obj: str) -> str | None:
    # The 2MASS-style id ("2M22012962+5543420") in the SIMBAD alias form
    # name matching knows ("2MASS J22012962+5543420"), so a visit without a
    # Gaia id can still match by identifier before position.
    m = _TWOMASS_OBJ_RE.match(obj)
    if m:
        return f"2MASS J{m.group(1)}"
    return obj or None


def sdss5_records(cols: dict[str, np.ndarray], start: int, end: int) -> list[RawObservation]:
    records = []
    for i in range(start, end):
        apred, telescope, field = cols["apred"][i], cols["telescope"][i], cols["field"][i]
        plate, mjd, fiber = cols["plate"][i], int(cols["mjd"][i]), int(cols["fiber"][i])
        gaia_id = int(cols["gaia_dr3_source_id"][i])
        ra, dec = _position(cols, i)
        records.append(
            RawObservation(
                archive_obs_id=f"{telescope}-{plate}-{mjd}-{fiber:03d}",
                archive_url=APVISIT_URL.format(
                    apred=apred, telescope=telescope, field=field, plate=plate, mjd=mjd, fiber=fiber
                ),
                instrument="APOGEE",
                obs_date=date.fromisoformat(cols["date_obs"][i][:10]),
                gaia_source_id=gaia_id if gaia_id > 0 else None,
                ra=ra,
                dec=dec,
                raw_target_name=_target_name(cols["obj"][i]),
                reduction_status="reduced",
            )
        )
    return records


_visits_cache: dict[str, np.ndarray] | None = None


def _fetch_sdss5(cursor: dict) -> tuple[list[RawObservation], dict]:
    global _visits_cache
    if cursor.get("sdss5_done_source") == MWM_ALL_VISIT_URL:
        # Already read this exact file to the end. The astra summary is a
        # static release product, so re-downloading 935MB every weekly run
        # would only ever find nothing new. Pointing MWM_ALL_VISIT_URL at a
        # newer release re-opens this phase (from last_mjd); a reconcile
        # re-walk starts from {} and re-reads everything.
        return [], cursor
    last_mjd = int(cursor.get("last_mjd", 0))

    _ensure_mwm_cached()
    if _visits_cache is None:
        _visits_cache = read_sdss5_visits(MWM_CACHE_PATH)
    cols = _visits_cache

    start = int(np.searchsorted(cols["mjd"], last_mjd, side="right"))
    if start >= len(cols["mjd"]):
        # Caught up -- drop the multi-GB scratch file rather than let it sit
        # around; a new astra release re-downloads on its first call.
        _visits_cache = None
        _clear_mwm_cache()
        return [], {**cursor, "sdss5_done_source": MWM_ALL_VISIT_URL}

    end = _page_end(cols["mjd"], start, PAGE_SIZE)
    records = sdss5_records(cols, start, end)
    return records, {**cursor, "last_mjd": int(cols["mjd"][end - 1])}


def fetch(cursor: dict) -> tuple[list[RawObservation], dict]:
    if not cursor.get("dr17_done"):
        records, cursor = _fetch_dr17(cursor)
        if records:
            return records, cursor
        cursor = {**cursor, "dr17_done": True}
    return _fetch_sdss5(cursor)
