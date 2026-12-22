"""Gaia DR4 counterparts for cataclysmic variables and novae that SIMBAD
lists without a Gaia id.

SIMBAD has never cross-matched many of these to Gaia, though the star is
there. Left alone, their spectra stay unattached, or the wide positional
fallback puts them on a brighter neighbour. An object with no convincing Gaia
source stays unmatched, by design.

The rule (pick_counterpart): the only DR4 gaia_source source within 1" of
SIMBAD's position, in a field sparse enough that an unrelated source would
land that close less than 2% of the time. Measured 2026-12-22 on the 393
objects behind our ~13,300 unattached CV/nova spectra: 153 get a counterpart
(3,101 spectra). The same rule at positions shifted by 12" fires for 6.9 of
393 on average, so expect ~4% of matches to be chance alignments. 5% instead
of 2% gives 163 objects (5,202 spectra, mostly NN Cen's) but ~8% chance ones.

Everything runs on the local DR4 mirror; no Gaia archive queries.
"""

from __future__ import annotations

import logging
import math

import astropy_healpix as ah
import psycopg
from astropy import units as u

from ingest.dr4 import Dr3CounterpartLookup, register_dr4_sources

logger = logging.getLogger(__name__)

# Only types whose Gaia ids SIMBAD is known to be missing in bulk, and that
# the rule above was measured on.
COUNTERPART_OTYPES = frozenset({"CV*", "No*", "CV?", "No?"})

MATCH_RADIUS_ARCSEC = 1.0
FIELD_RADIUS_ARCSEC = 30.0
MAX_CHANCE_PROBABILITY = 0.02

_HEALPIX_12 = ah.HEALPix(nside=4096, order="nested")  # the level source_ids encode


def pick_counterpart(sources: list[tuple[int, float]]) -> int | None:
    """sources: (source_id, separation in arcsec) for everything within
    FIELD_RADIUS_ARCSEC. Returns the counterpart's id, or None."""
    close = [s for s in sources if s[1] <= MATCH_RADIUS_ARCSEC]
    if len(close) != 1:
        return None
    source_id, sep = close[0]
    expected = len(sources) * (sep / FIELD_RADIUS_ARCSEC) ** 2
    return source_id if 1 - math.exp(-expected) <= MAX_CHANCE_PROBABILITY else None


def _field_sources(conn: psycopg.Connection, ra: float, dec: float) -> list[tuple[int, float]]:
    pixels = _HEALPIX_12.cone_search_lonlat(ra * u.deg, dec * u.deg, FIELD_RADIUS_ARCSEC * u.arcsec)
    ranges = " OR ".join(f"source_id BETWEEN {int(p) << 35} AND {((int(p) + 1) << 35) - 1}" for p in sorted(pixels))
    rows = conn.execute(
        f"SELECT source_id, ra, dec FROM gaia_dr4_source_mirror WHERE in_gaia_source AND ({ranges})"
    ).fetchall()
    out = []
    for source_id, sra, sdec in rows:
        dra = (sra - ra + 180) % 360 - 180
        sep = math.hypot(dra * math.cos(math.radians(dec)), sdec - dec) * 3600
        if sep <= FIELD_RADIUS_ARCSEC:
            out.append((source_id, sep))
    return out


def track_counterparts(conn: psycopg.Connection, positions: dict[str, tuple[float, float]],
                       lookup: Dr3CounterpartLookup | None = None) -> dict[str, int]:
    """name -> star_id for each name (with SIMBAD's ICRS position) that has a
    counterpart. The star is tracked if it wasn't, and gets the name as an
    alias, which is what sync.matcher then matches on."""
    from sync.positional_fallback import gaia_release_for_fallback  # imports ingest.add_star

    if not positions or gaia_release_for_fallback(conn) != "dr4":
        return {}
    by_position = {pos: pick_counterpart(_field_sources(conn, *pos)) for pos in sorted(set(positions.values()))}
    dr4_of = {name: by_position[pos] for name, pos in positions.items() if by_position[pos] is not None}
    if not dr4_of:
        return {}
    star_of = register_dr4_sources(conn, dr4_of.values(), lookup or Dr3CounterpartLookup())
    tracked = {name: star_of[dr4_id] for name, dr4_id in dr4_of.items() if dr4_id in star_of}
    for name, star_id in tracked.items():
        conn.execute(
            "UPDATE stars SET name_aliases = array_append(name_aliases, %(name)s) "
            "WHERE star_id = %(star_id)s AND NOT %(name)s = ANY(COALESCE(name_aliases, ARRAY[]::TEXT[]))",
            {"name": name, "star_id": star_id},
        )
    conn.commit()
    logger.info("%d of %d CV/nova names without a SIMBAD Gaia id have a Gaia DR4 counterpart",
                len(tracked), len(positions))
    return tracked
