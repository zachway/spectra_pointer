"""Gaia source_ids written inside an archive's target name.

Observers often name a target by its Gaia id, bare ("4689064497172976896") or
inside their own label ("feh_TARG4144158418573343744", ESO GIRAFFE's
"5308892530675338752M"). Names like these never equal a SIMBAD alias, so
before this module they were matched by position alone. Found 2026-12-28 from
ESO FEROS spectra of Gaia black-hole candidates: 147,390 holdings in 21
archives had such an id and were unattached or on another star.

An id is used only if it can be checked:
  - a source_id encodes the level-12 HEALPix pixel (~50") it was assigned in,
    which must lie within sync.matcher's 10' name-match limit of the record's
    own position. This is what rejects SDSS objIDs and other long numbers;
  - a record with no position needs the name to say Gaia or DR2/DR3/DR4.

DR2 ids are tried as DR3 ids. Most sources kept their id, and a reused number
for an unrelated star would have to land in the same patch of sky. DR2 ids
with no DR3 source are looked up in SIMBAD (ingest.add_star.discover_stars).
"""

from __future__ import annotations

import math
import re
from typing import NamedTuple

import astropy_healpix as ah
import numpy as np
import psycopg
from astropy import units as u

from sync.base import RawObservation

# 17-19 digits standing alone. Shorter source_ids exist only in the first
# ~0.3% of the sky's pixels, where they'd be hard to tell from other numbers.
ID_REGEX = r"(?:^|[^0-9])([0-9]{17,19})(?:[^0-9]|$)"
_ID_RE = re.compile(r"(?<![0-9])[0-9]{17,19}(?![0-9])")
_RELEASE_RE = re.compile(r"DR[ _-]?([234])(?![0-9])", re.IGNORECASE)
_GAIA_RE = re.compile(r"gaia", re.IGNORECASE)

POSITION_LIMIT_ARCSEC = 600.0  # sync.matcher.NAME_MATCH_SANITY_RADIUS_ARCSEC; pinned by a test

_HEALPIX_12 = ah.HEALPix(nside=4096, order="nested")
_N_PIXELS = 12 * 4096**2


class TargetId(NamedTuple):
    source_id: int
    release: int | None  # 2, 3 or 4 if the name says so
    labelled: bool       # the name mentions Gaia or a data release


def parse(name: str | None) -> TargetId | None:
    """The source_id in a target name, unless there's none or several."""
    ids = set(_ID_RE.findall(name or ""))
    if len(ids) != 1:
        return None
    source_id = int(ids.pop())
    if source_id >> 35 >= _N_PIXELS:
        return None
    release = _RELEASE_RE.search(name)
    return TargetId(source_id, int(release.group(1)) if release else None,
                    bool(release or _GAIA_RE.search(name)))


def separation_arcsec(source_ids, ra, dec) -> np.ndarray:
    """Distance from each source_id's pixel centre to (ra, dec) in degrees."""
    pixels = np.asarray(source_ids, dtype=np.int64) >> 35
    lon, lat = _HEALPIX_12.healpix_to_lonlat(pixels)
    d1, d2 = np.radians(np.asarray(dec, dtype=float)), lat.to_value(u.rad)
    dra = np.radians(np.asarray(ra, dtype=float)) - lon.to_value(u.rad)
    hav = np.sin((d2 - d1) / 2) ** 2 + np.cos(d1) * np.cos(d2) * np.sin(dra / 2) ** 2
    return np.degrees(2 * np.arcsin(np.minimum(1.0, np.sqrt(hav)))) * 3600


def usable_id(name: str | None, ra: float | None, dec: float | None) -> TargetId | None:
    """parse(name), if it passes the check in the module docstring."""
    target = parse(name)
    if target is None:
        return None
    # Out-of-range dec is an archive's "no position" marker (see match_records).
    if ra is None or dec is None or math.isnan(ra) or not -90.0 <= dec <= 90.0:
        return target if target.labelled else None
    return target if separation_arcsec([target.source_id], [ra], [dec])[0] <= POSITION_LIMIT_ARCSEC else None


def target_ids(records: list[RawObservation]) -> dict[int, TargetId]:
    """id(record) -> its target name's Gaia id, for records without an
    archive-supplied one."""
    found = {}
    for r in records:
        if r.gaia_source_id is None and r.raw_target_name:
            target = usable_id(r.raw_target_name, r.ra, r.dec)
            if target is not None:
                found[id(r)] = target
    return found


def tracked_stars(conn: psycopg.Connection, targets) -> dict[TargetId, int]:
    """TargetId -> star_id, for those whose star is tracked. A number that is
    one star's DR3 id and another's DR4 id goes by the release in the name,
    DR3 if it doesn't say."""
    targets = set(targets)
    if not targets:
        return {}
    ids = sorted({t.source_id for t in targets})
    dr3 = dict(conn.execute(
        "SELECT gaia_source_id, star_id FROM stars WHERE gaia_source_id = ANY(%s)", (ids,)).fetchall())
    dr4 = dict(conn.execute(
        "SELECT gaia_dr4_source_id, star_id FROM stars WHERE gaia_dr4_source_id = ANY(%s)", (ids,)).fetchall())
    out = {}
    for t in targets:
        first, second = (dr4, dr3) if t.release == 4 else (dr3, dr4)
        star_id = first.get(t.source_id, second.get(t.source_id))
        if star_id is not None:
            out[t] = star_id
    return out
