"""Lick/IDS stellar library (Worthey et al. 1994) — one static HTML page.

The stellar spectra behind the Lick/IDS index system: Lick 3-m Shane
telescope + Image Dissecting Scanner, 1972-1984, ~394-650 nm at ~8-9 A FWHM.
Added 2026-12-11 after a JOSS reviewer asked for the classic bright-star
libraries ("LickX" -- Worthey, Danilet & Faber 2014, VizieR J/A+A/561/A36 --
is these same spectra re-registered in wavelength; it is only on CDS, which
is down at the time of writing, so it isn't ingested here).

Source: Guy Worthey's page http://astro.wsu.edu/worthey/html/sdr.html
("Download IDS star spectra"), plain http only (https fails). It is a
<dl> list: each <dt> is one object, each following <dd> line holds one or
more links to that object's spectra, sdrlinks/sdrRRTTSS.bin (run, tape,
scan). The .bin files are FITS (observed: SIMPLE=T, 2048-pixel 1D
spectrum). Observed 2026-12-11: 460 objects, 1022 links, 1021 unique (one
spectrum is listed twice, deduped here by file name). The sdrlinks/
directory itself holds 7,417 files -- the whole IDS archive, galaxies
included -- but has no names, so only the star page is used.

The <dt> text is fixed-width (measured against every row): an HD column
(chars 0-14), a second identifier (14-29: HR, BD, SAO, Gl, a cluster-member
id like "Coma A   3" or "NGC 188 I-20"), and an alias (29-: variable-star
name, Gl, BD). Splitting on whitespace would break the cluster ids, so the
columns are cut by position, and the first catalog-style identifier
(HD/HR/BD/Gl/SAO/HIP) is used as the name; otherwise the first non-blank
column. Zero-padded numbers ("HR 0072", "SAO 099632", "BD+ 53 1321") are
unpadded so the matcher can fold them onto SIMBAD's aliases.

No coordinates and no usable date anywhere (the FITS headers carry only a
free-text OBJECT and the run number; Worthey's page notes runs 2-60 span
1972-1984 without a per-run date) -- name matching only. The page warns
the header wavelength calibration is rough; that is a property of the
spectra, not of this index, and the files are still extracted 1D spectra,
so reduction_status is 'reduced'.
"""

from __future__ import annotations

import re

import requests
from astropy.time import Time

from sync.base import RawObservation

PAGE_URL = "http://astro.wsu.edu/worthey/html/sdr.html"
FILE_URL = "http://astro.wsu.edu/worthey/html/sdrlinks/{stem}.bin"
INSTRUMENT = "Lick/IDS"

_ANCHOR_RE = re.compile(r'<a name="[^"]*"></a>', re.I)
_LINK_RE = re.compile(r'href="sdrlinks/(sdr\d+)\.bin"')
# Offsets into the <dt> text with any <a name> anchor removed, counted from
# the character right after "<dt>" (see module docstring).
_COLUMNS = (slice(0, 14), slice(14, 29), slice(29, None))
_CATALOG_RE = re.compile(r"^(HD|HR|BD|Gl|GJ|SAO|HIP)\b")


def _clean_id(text: str) -> str:
    text = " ".join(text.split())
    text = re.sub(r"^BD([+-]) ?0*(\d+) 0*(\d+)", lambda m: f"BD{m[1]}{int(m[2]):02d} {m[3]}", text)
    text = re.sub(r"^(HD|HR|SAO|HIP) 0*(\d)", r"\1 \2", text)
    return text


def _name_from_dt(dt: str) -> str | None:
    columns = [_clean_id(dt[s]) for s in _COLUMNS]
    columns = [c for c in columns if c]
    for c in columns:
        if _CATALOG_RE.match(c):
            return c
    return columns[0] if columns else None


def parse_page(html: str) -> list[RawObservation]:
    records = []
    seen = set()
    name = None
    for line in html.splitlines():
        if line.startswith("<dt>"):
            name = _name_from_dt(_ANCHOR_RE.sub("", line[len("<dt>"):]))
            continue
        if name is None:
            continue
        for stem in _LINK_RE.findall(line):
            if stem in seen:
                continue
            seen.add(stem)
            records.append(
                RawObservation(
                    archive_obs_id=stem,
                    archive_url=FILE_URL.format(stem=stem),
                    instrument=INSTRUMENT,
                    raw_target_name=name,
                    reduction_status="reduced",
                )
            )
    return records


def fetch(cursor: dict) -> tuple[list[RawObservation], dict]:
    if cursor.get("synced_at"):
        return [], cursor
    response = requests.get(PAGE_URL, timeout=(15, 120))
    response.raise_for_status()
    records = parse_page(response.content.decode("latin-1"))
    return records, {"synced_at": Time.now().isot, "row_count": len(records)}
