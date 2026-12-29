"""Gemini via CADC — same TAP infrastructure as cfht_cadc.py, different cliff.

CADC hosts Gemini data too (obs_collection 'GEMINI', plus a tiny 'GEMINICADC'
subset — both included). No native Gaia column — positional match.

A sharp cliff, worse than CFHT's: `ORDER BY t_min` makes even
a 1,000-row query take 72.7s, regardless of page size (10,000 rows timed out
past 90s). Without ORDER BY, the same filters return in 1-4s. So this can't
paginate via TOP+ORDER BY+watermark like eso.py/cfht_cadc.py — instead it
chunks by a fixed 7-day date window (no sort needed at all), the same
approach Gemini's own native REST API required (weekly chunking,
~260 sci-spectra/week). Watermark is the window start, advancing
7 days per call regardless of row count.

t_min=0.0 is a real sentinel for missing dates (not just theoretical) —
filtered out. Real Gemini spectrum data starts at MJD 51946.48 (2001-01-24,
MIN(t_min) WHERE t_min > 0) — used as the default cursor
start to avoid iterating empty weeks back to MJD 0.

sync.main's generic driver stops calling fetch() the first time it gets 0
records back, on the assumption that an empty page means the archive is
exhausted -- true for every other archive here (they all filter on
field > watermark, open-ended to "now"), but false for a fixed window:
an empty week says nothing about whether week 500 has data. This bites
almost immediately -- the very first real week (starting
51946.0) has 9 records, the second (51953.0) has 0, so the generic driver
stopped after 2 pages, having covered 2 weeks of a ~25-year archive.
Fixed by looping internally past empty windows here, so a single fetch()
call only returns empty when window_start has genuinely caught up to
the present -- keeping the generic driver's "stop on empty" logic valid.

Deep link: same DataLink resolver as CFHT, observed on a real Gemini
record (GNIRS spectrum, direct FITS file resolved and downloadable).

s_ra/s_dec read via clean_float — can be masked on real rows (confirmed as a
real pattern via mast.py), and a bare float() would turn that into NaN and
crash the matcher's KD-tree build outright.

NIFS positions come from Gemini's own archive instead (see nifs_positions):
CADC's are ~180" off for most NIFS spectra, Gemini's within ~3" (checked
2026-12-28 on name-matched stars). CADC agrees with Gemini for GNIRS, GPI and
PHOENIX.
"""

from datetime import date, timedelta
from urllib.parse import quote

import requests
from astropy.time import Time

from sync.base import RawObservation, clean_float, make_tap_service, reduction_status_from_calib_level

TAP_URL = "https://ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/argus"

WINDOW_DAYS = 7
FIRST_REAL_T_MIN = 51946.0  # live-confirmed: MIN(t_min) WHERE t_min > 0

QUERY = """
SELECT obs_publisher_did, s_ra, s_dec, t_min, instrument_name, target_name, calib_level
FROM ivoa.ObsCore
WHERE obs_collection IN ('GEMINI', 'GEMINICADC') AND dataproduct_type = 'spectrum'
AND t_min >= {window_start} AND t_min < {window_end}
"""

DATALINK_URL = "https://ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/caom2ops/datalink?ID={did}"

# CADC's instrument_name -> the instrument's usual published name.
_INSTRUMENT_LABELS = {"michelle": "Michelle", "TReCS": "T-ReCS", "F2": "Flamingos-2"}


GEMINI_SUMMARY_URL = "https://archive.gemini.edu/jsonsummary/canonical/NIFS/{start:%Y%m%d}-{end:%Y%m%d}"
GEMINI_ROW_CAP = 2000  # the service silently stops here (see _goa_common)


def nifs_positions(start: date, end: date) -> dict[str, tuple[float, float]]:
    """File name (N20101111S0239) -> (ra, dec) from Gemini's archive, for NIFS
    files of the nights start to end. Needs no login."""
    resp = requests.get(GEMINI_SUMMARY_URL.format(start=start, end=end), timeout=(15, 120))
    resp.raise_for_status()
    rows = resp.json()
    if len(rows) >= GEMINI_ROW_CAP and end > start:
        middle = start + (end - start) // 2
        return {**nifs_positions(start, middle), **nifs_positions(middle + timedelta(days=1), end)}
    return {row["name"].split(".")[0]: (row["ra"], row["dec"]) for row in rows
            if row.get("ra") is not None and row.get("dec") is not None}


def fetch(cursor: dict) -> tuple[list[RawObservation], dict]:
    window_start = cursor.get("window_start", FIRST_REAL_T_MIN)
    now_t_min = Time.now().mjd
    tap = make_tap_service(TAP_URL)

    while True:
        window_end = window_start + WINDOW_DAYS
        query = QUERY.format(window_start=window_start, window_end=window_end)
        table = tap.search(query, maxrec=20000).to_table()
        if len(table) > 0 or window_end >= now_t_min:
            break
        window_start = window_end

    nifs = {}
    if any(str(row["instrument_name"]) == "NIFS" for row in table):
        # Files are named by night, up to a day either side of the UT date.
        # A failure here fails the page, to be retried: CADC's position would
        # send the positional fallback to the wrong stars.
        nifs = nifs_positions(Time(window_start, format="mjd").to_datetime().date() - timedelta(days=1),
                              Time(window_end, format="mjd").to_datetime().date() + timedelta(days=1))

    records = []
    for row in table:
        t_min = float(row["t_min"])
        did = str(row["obs_publisher_did"])
        ra, dec = clean_float(row["s_ra"]), clean_float(row["s_dec"])
        if str(row["instrument_name"]) == "NIFS":
            ra, dec = nifs.get(did.rsplit("/", 1)[-1], (None, None))
        records.append(
            RawObservation(
                archive_obs_id=did,
                archive_url=DATALINK_URL.format(did=quote(did, safe="")),
                instrument=_INSTRUMENT_LABELS.get(str(row["instrument_name"]), str(row["instrument_name"])),
                obs_date=Time(t_min, format="mjd").to_datetime().date(),
                ra=ra,
                dec=dec,
                raw_target_name=str(row["target_name"]),
                reduction_status=reduction_status_from_calib_level(row["calib_level"]),
            )
        )

    return records, {"window_start": window_end}
