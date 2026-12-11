"""IRTF Spectral Library + Extended IRTF Library (via IRSA) — static IPAC tables.

Two fully reduced, flux-calibrated empirical stellar libraries taken with
IRTF/SpeX, added 2026-12-11 after a JOSS reviewer asked for the classic
bright-star libraries. Both are curated reference products, not the raw
SpeX frames irtf_spex.py/irtf_legacy.py track (irtf_spex.py's docstring
already lists the library as out of scope for that module), so they get
their own archive_code:

  - IRTF Spectral Library (Cushing et al. 2005; Rayner et al. 2009):
    0.8-5 um, R ~ 2,000, absolutely flux-calibrated, ~210 cool stars.
    IRSA's speclib.tbl lists 230 rows (observed 2026-12-11), four of which
    are planets (Spectral_Type 'plnt': Jupiter..Neptune) and are dropped.
    Names only (HD/Gl/2MASS/IRAS...), no coordinates in the table or the
    FITS headers -- these match by name.
  - Extended IRTF Library (Villaume et al. 2017, DOI 10.26131/IRSA634):
    0.7-2.5 um, R ~ 2,000, flux-calibrated, the MILES stars observed with
    SpeX. extspectrallibrary.tbl lists 206 rows (observed) with RA/Dec
    (sexagesimal) and a MILES_ID. Each star has a Reddened (as observed)
    and an Unreddened (dereddened, derived) version; only the observed one
    is kept, one row per star. Names are written zero-padded with no space
    ("HD001461", "BD+130013", "G171-010"), which the matcher's
    whitespace-stripping normalizer can't fold onto SIMBAD's "HD 1461" /
    "BD+13 13" / "G 171-10" -- unpadded here (_unpad_extended_name).

Both tables are IPAC-format text with each spectrum's file link as an HTML
anchor in a "*fits" column (relative to the table's own directory), served
from IRSA's static file tree -- one stable, direct FITS URL per spectrum, no
local hosting needed. The tables also mirror the IRTF's own pages
(irtf.ifa.hawaii.edu/~spex/IRTF_Spectral_Library/), but IRSA is the
archival copy, so URLs point there.

Neither table carries an observation date, so the matcher's positional path
(which needs one) never runs on these rows -- they match by name, which is
this project's preferred order anyway. Static, published libraries: one
pull per table, then fetch() is a no-op (same "collections_done" cursor shape
as svo_cab.py, so adding a table later pulls only the new one).
"""

from __future__ import annotations

import re

import requests
from astropy.coordinates import SkyCoord
from astropy.table import Table
from astropy.time import Time
import astropy.units as u

from sync.base import RawObservation, clean_str

BASE_URL = "https://irsa.ipac.caltech.edu/data/IRTF_Extra/SpectralLibrary/"

COLLECTIONS = [
    {"key": "speclib", "table": "speclib.tbl", "instrument": "IRTF Spectral Library", "fits_col": "Spectra_fits"},
    {"key": "extended", "table": "extspectrallibrary.tbl", "instrument": "Extended IRTF Library",
     "fits_col": "Reddened_fits"},
]

_HREF_RE = re.compile(r'href="([^"]+)"')


def _unpad_extended_name(name: str) -> str:
    """"HD001461" -> "HD 1461", "BD+130013" -> "BD+13 13" (same for CD), "G171-010" ->
    "G 171-10"; anything else (e.g. "NGC288-77") unchanged."""
    if m := re.fullmatch(r"(HD|HR|HIP)0*(\d+)([A-Z]?)", name):
        return f"{m[1]} {m[2]}{m[3]}"
    if m := re.fullmatch(r"(BD|CD)([+-]\d\d)0*(\d+)([A-Z]?)", name):
        return f"{m[1]}{m[2]} {m[3]}{m[4]}"
    if m := re.fullmatch(r"G0*(\d+)-0*(\d+)", name):
        return f"G {m[1]}-{m[2]}"
    return name


def _read_table(filename: str) -> Table:
    response = requests.get(BASE_URL + filename, timeout=(15, 120))
    response.raise_for_status()
    return Table.read(response.text, format="ascii.ipac")


def _collection_records(coll: dict, table: Table) -> list[RawObservation]:
    extended = coll["key"] == "extended"
    records = []
    for row in table:
        if not extended and clean_str(row["Spectral_Type"]) == "plnt":
            continue
        href = _HREF_RE.search(str(row[coll["fits_col"]]))
        name = clean_str(row["Name"])
        if href is None or name is None:
            continue
        path = href.group(1)
        ra = dec = None
        if extended:
            name = _unpad_extended_name(name)
            ra_s, dec_s = clean_str(row["RA"]), clean_str(row["Dec"])
            if ra_s and dec_s:
                coord = SkyCoord(ra_s, dec_s, unit=(u.hourangle, u.deg))
                ra, dec = float(coord.ra.deg), float(coord.dec.deg)
        stem = path.rsplit("/", 1)[-1].removesuffix(".fits")
        records.append(
            RawObservation(
                archive_obs_id=f"{coll['key']}:{stem}",
                archive_url=BASE_URL + path,
                instrument=coll["instrument"],
                ra=ra,
                dec=dec,
                raw_target_name=name,
                reduction_status="reduced",
            )
        )
    return records


def fetch(cursor: dict) -> tuple[list[RawObservation], dict]:
    already_done = set(cursor.get("collections_done", []))
    done = set(already_done)
    records = []
    for coll in COLLECTIONS:
        if coll["key"] not in done:
            records.extend(_collection_records(coll, _read_table(coll["table"])))
            done.add(coll["key"])
    if done == already_done:
        return [], cursor
    return records, {"synced_at": Time.now().isot, "row_count": len(records), "collections_done": sorted(done)}
