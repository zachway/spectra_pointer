"""Register a star (by Gaia DR3 source_id) into the tracking database.

Idempotent: re-running on a source_id already present just refreshes its
astrometry. has_rvs (RVS spectrum availability, from the same gaia_source
row) is stored on `stars` here, but the spectroscopy_holdings row for it
comes from sync.archives.gaia_rvs -- an independent discovery archive in
its own right (queries Gaia's TAP for has_rvs='true' directly), not derived
from this module -- see that module for why.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from typing import NamedTuple

import psycopg
from astroquery.gaia import Gaia
from astroquery.simbad import conf as simbad_conf

from ingest import sesame, simbad_servers
from ingest.gaia_counterpart import COUNTERPART_OTYPES, track_counterparts
from sync import target_ids
from sync.base import RawObservation, clean_float
from sync.matcher import BSC5_REF_EPOCH, GAIA_DR3_REF_EPOCH

logger = logging.getLogger(__name__)

# astroquery's SIMBAD default (1080s / 18min) is meant for legitimately slow
# async queries, but it also governs the read that can just stall mid-
# response — observed: a sync run sat blocked for 9+ minutes and
# counting inside Simbad.query_objects with no data coming through, no
# exception raised to trigger the SIMBAD-outage handling already in
# discover_stars below. A much shorter timeout turns a stall into a caught,
# recoverable exception instead of an indefinite hang.
simbad_conf.timeout = 30

# Gaia.launch_job has no equivalent knob at all — astroquery's Gaia TAP
# client (astroquery.utils.tap.core.TapPlus) builds a raw
# http.client.HTTPSConnection with no timeout argument, not requests and not
# a session that could be swapped out (see sync.base.make_tap_service for
# the pyvo case, which does support one). This is used on every single star
# registration across every archive, so a stall here is the highest-value
# one to guard against. socket.setdefaulttimeout() is the standard fallback
# for exactly this situation — observed it reaches Gaia's connection
# and raises promptly. Doesn't affect Postgres (psycopg/libpq manages its
# own sockets in C, not through Python's socket module) or any requests-
# based call in this codebase (they already pass explicit timeouts, which
# take precedence over this global default).
socket.setdefaulttimeout(180)

GAIA_QUERY = """
SELECT source_id, ra, dec, ref_epoch, pmra, pmdec, parallax,
       phot_g_mean_mag, phot_bp_mean_mag, phot_rp_mean_mag, has_rvs, has_xp_continuous
FROM gaiadr3.gaia_source
WHERE source_id = {source_id}
"""

# Explicit TOP is required, not cosmetic: astroquery's TapPlus.launch_job
# unconditionally runs every sync query through set_top_in_query, which
# injects "TOP 2000" into any query that doesn't already declare one --
# confirmed by reading astroquery.utils.tap.taputils directly (not
# documented). Without this, a chunk larger than 2000 rows (anything above
# the old BATCH_CHUNK_SIZE of 500) would have its results silently
# truncated to 2000, dropping the rest with no error raised.
GAIA_BATCH_QUERY = """
SELECT TOP {top} source_id, ra, dec, ref_epoch, pmra, pmdec, parallax,
       phot_g_mean_mag, phot_bp_mean_mag, phot_rp_mean_mag, has_rvs, has_xp_continuous
FROM gaiadr3.gaia_source
WHERE source_id IN ({id_list})
"""

GAIA_CONE_QUERY = """
SELECT source_id
FROM gaiadr3.gaia_source
WHERE 1=CONTAINS(
    POINT('ICRS', ra, dec),
    CIRCLE('ICRS', {ra}, {dec}, {radius_deg})
)
"""

GAIA_POSITION_QUERY = """
SELECT ra, dec
FROM gaiadr3.gaia_source
WHERE source_id = {source_id}
"""

GAIA_LAUNCH_JOB_ATTEMPTS = 5
GAIA_LAUNCH_JOB_BACKOFF_SECONDS = 15


class GaiaTimeout(TimeoutError):
    """A deadline-bounded _launch_gaia_job call (see deadline_s) ran out."""


# Threads a deadline-bounded Gaia call runs on. A call that times out is
# abandoned, not killed (a blocked socket read can't be interrupted), and
# finishes on its own within socket.setdefaulttimeout's 180s; the cap keeps
# a Gaia outage from piling up threads -- extra calls queue, and still time
# out at their own deadline.
_gaia_deadline_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="gaia-deadline")


def _launch_gaia_job(query: str, deadline_s: float | None = None):
    """Gaia.launch_job, retried on transient TAP failures.

    Observed: after ~10 back-to-back batch queries in a few minutes
    (bulk star discovery during a sync run), the Gaia TAP+ endpoint started
    handing back an HTML error page instead of the expected gzipped VOTable
    response. astroquery doesn't treat that as a clean HTTP error — it
    surfaces many calls deep as a raw gzip.BadGzipFile or astropy VOTable
    E19 parse error, so this catches broadly rather than one specific
    exception type. A short exponential backoff clears it within a couple of
    tries without needing to fail the whole archive sync over one blip.

    deadline_s: for interactive callers (the webapp, whose requests die at
    Apache's 60s proxy timeout) -- one attempt, no retries, raising
    GaiaTimeout if Gaia hasn't answered within deadline_s. Observed
    2026-10-30: a 2" cone search took 93.6s, so an unbounded call turned a
    slow Gaia into a bare "Proxy Error" page.
    """
    if deadline_s is not None:
        future = _gaia_deadline_pool.submit(Gaia.launch_job, query)
        try:
            return future.result(timeout=deadline_s)
        except FutureTimeoutError:
            raise GaiaTimeout(f"Gaia didn't answer within {deadline_s:g}s") from None

    last_exc: Exception | None = None
    for attempt in range(GAIA_LAUNCH_JOB_ATTEMPTS):
        try:
            return Gaia.launch_job(query)
        except Exception as exc:
            last_exc = exc
            if attempt < GAIA_LAUNCH_JOB_ATTEMPTS - 1:
                delay = GAIA_LAUNCH_JOB_BACKOFF_SECONDS * (2**attempt)
                logger.warning(
                    "Gaia TAP query failed (attempt %d/%d), retrying in %ds: %s",
                    attempt + 1, GAIA_LAUNCH_JOB_ATTEMPTS, delay, exc,
                )
                time.sleep(delay)
    raise last_exc


def resolve_gaia_source_id(name: str, cone_radius_arcsec: float = 2.0, gaia_deadline_s: float | None = None) -> int:
    """Resolve a star name to a Gaia DR3 source_id via SIMBAD.

    Prefers SIMBAD's own Gaia DR3 cross-match id (present for the large
    majority of resolvable objects). Falls back to a tight-radius Gaia cone
    search around the SIMBAD position only when SIMBAD doesn't carry one, and
    raises if that fallback is itself ambiguous — same easy-match-or-defer
    rule used for archive cross-matching, applied here at ingestion time.

    gaia_deadline_s bounds that cone search -- see _launch_gaia_job.
    """
    result = simbad_servers.query(lambda simbad: simbad.query_object(name), "ids")
    if result is None or len(result) == 0:
        raise ValueError(f"could not resolve {name!r} via SIMBAD")
    return _gaia_source_id_from_simbad(
        name, result["ids"][0].split("|"), float(result["ra"][0]), float(result["dec"][0]),
        cone_radius_arcsec, gaia_deadline_s,
    )


def resolve_gaia_source_id_via_sesame(name: str, cone_radius_arcsec: float = 2.0,
                                      gaia_deadline_s: float | None = None) -> int:
    """resolve_gaia_source_id, but asking SIMBAD through Sesame -- the
    webapp's last resort when no SIMBAD server is up (see ingest.sesame).
    Same rule: SIMBAD's Gaia DR3 id, else an unambiguous Gaia cone match.
    Raises sesame.SesameUnavailable if no Sesame instance answers."""
    result = sesame.resolve(name)
    if result is None:
        raise ValueError(f"could not resolve {name!r} via SIMBAD (through Sesame)")
    return _gaia_source_id_from_simbad(name, result.ids, result.ra, result.dec, cone_radius_arcsec, gaia_deadline_s)


def _gaia_source_id_from_simbad(name: str, ids: list[str], ra: float, dec: float,
                                cone_radius_arcsec: float, gaia_deadline_s: float | None) -> int:
    gaia_tokens = [tok for tok in ids if tok.startswith("Gaia DR3 ")]
    if gaia_tokens:
        return int(gaia_tokens[0].removeprefix("Gaia DR3 "))

    job = _launch_gaia_job(
        GAIA_CONE_QUERY.format(ra=ra, dec=dec, radius_deg=cone_radius_arcsec / 3600), deadline_s=gaia_deadline_s
    )
    table = job.get_results()
    if len(table) == 0:
        raise ValueError(
            f"{name!r} resolved via SIMBAD to ({ra}, {dec}) but no Gaia DR3 source "
            f"found within {cone_radius_arcsec}\""
        )
    if len(table) > 1:
        raise ValueError(
            f"{name!r} resolved via SIMBAD to ({ra}, {dec}) but {len(table)} Gaia DR3 "
            f"sources found within {cone_radius_arcsec}\" — needs manual resolution"
        )
    return int(table[0]["source_id"])


def resolve_gaia_position(source_id: int, deadline_s: float | None = None) -> tuple[float, float] | None:
    """RA/Dec (deg, ICRS) for a Gaia DR3 source_id, queried directly from
    Gaia's own TAP service rather than this project's `stars` table -- for
    handing a user a coordinate to search by when the source_id they typed
    isn't one this project tracks. None if Gaia doesn't carry that source_id
    either (typo, or a DR2-only id that didn't survive into DR3).
    """
    job = _launch_gaia_job(GAIA_POSITION_QUERY.format(source_id=source_id), deadline_s=deadline_s)
    table = job.get_results()
    if len(table) == 0:
        return None
    return float(table[0]["ra"]), float(table[0]["dec"])


def fetch_name_aliases(gaia_source_id: int) -> list[str]:
    """All of SIMBAD's known aliases for this star, for identifier-matching an
    archive's own target_name against a tracked star — the primary match path,
    with positional matching as fallback (see sync.matcher). Empty list if
    SIMBAD doesn't carry this source at all.
    """
    result = simbad_servers.query(lambda simbad: simbad.query_object(f"Gaia DR3 {gaia_source_id}"), "ids")
    if result is None or len(result) == 0 or result["ids"][0] is None:
        return []
    return [tok.strip() for tok in str(result["ids"][0]).split("|")]


def fetch_gaia_row(gaia_source_id: int) -> dict:
    job = _launch_gaia_job(GAIA_QUERY.format(source_id=gaia_source_id))
    table = job.get_results()
    if len(table) == 0:
        raise ValueError(f"Gaia source_id {gaia_source_id} not found in gaiadr3.gaia_source")
    row = table[0]
    return {
        "gaia_source_id": int(row["source_id"]),
        "ra": float(row["ra"]),
        "dec": float(row["dec"]),
        "ref_epoch": float(row["ref_epoch"]),
        "pmra": clean_float(row["pmra"]),
        "pmdec": clean_float(row["pmdec"]),
        "parallax": clean_float(row["parallax"]),
        "phot_g_mean_mag": clean_float(row["phot_g_mean_mag"]),
        "phot_bp_mean_mag": clean_float(row["phot_bp_mean_mag"]),
        "phot_rp_mean_mag": clean_float(row["phot_rp_mean_mag"]),
        "has_rvs": bool(row["has_rvs"]),
        "has_xp_continuous": bool(row["has_xp_continuous"]),
    }


def add_star(conn: psycopg.Connection, gaia_source_id: int, input_name: str | None = None) -> dict:
    star = fetch_gaia_row(gaia_source_id)
    star["input_name"] = input_name
    star["name_aliases"] = fetch_name_aliases(gaia_source_id)

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO stars (gaia_source_id, ra, dec, ref_epoch, pmra, pmdec,
                                parallax, phot_g_mean_mag, phot_bp_mean_mag, phot_rp_mean_mag,
                                has_gaia_rvs, has_xp_continuous, input_name, name_aliases)
            VALUES (%(gaia_source_id)s, %(ra)s, %(dec)s, %(ref_epoch)s, %(pmra)s,
                    %(pmdec)s, %(parallax)s, %(phot_g_mean_mag)s, %(phot_bp_mean_mag)s, %(phot_rp_mean_mag)s,
                    %(has_rvs)s, %(has_xp_continuous)s, %(input_name)s, %(name_aliases)s)
            ON CONFLICT (gaia_source_id) DO UPDATE SET
                ra = EXCLUDED.ra,
                dec = EXCLUDED.dec,
                ref_epoch = EXCLUDED.ref_epoch,
                pmra = EXCLUDED.pmra,
                pmdec = EXCLUDED.pmdec,
                parallax = EXCLUDED.parallax,
                phot_g_mean_mag = EXCLUDED.phot_g_mean_mag,
                phot_bp_mean_mag = EXCLUDED.phot_bp_mean_mag,
                phot_rp_mean_mag = EXCLUDED.phot_rp_mean_mag,
                has_gaia_rvs = EXCLUDED.has_gaia_rvs,
                has_xp_continuous = EXCLUDED.has_xp_continuous,
                input_name = COALESCE(EXCLUDED.input_name, stars.input_name),
                name_aliases = EXCLUDED.name_aliases
            RETURNING star_id
            """,
            star,
        )
        star["star_id"] = cur.fetchone()[0]

    conn.commit()
    return star


def add_star_by_name(conn: psycopg.Connection, name: str) -> dict:
    gaia_source_id = resolve_gaia_source_id(name)
    return add_star(conn, gaia_source_id, input_name=name)


# Gaia saturates on the brightest naked-eye stars -- observed via a
# cross-match of the Yale Bright Star Catalogue (BSC5) against
# gaiadr3.gaia_source (30" radius): 70 of the 170 BSC5 stars brighter than
# V=3 have no credible Gaia counterpart (18 with zero Gaia sources within
# 30", another 52 where the closest candidate is >3 mag fainter than
# expected -- almost certainly an unrelated neighbor, not the star itself).
# Arcturus/HR 5340 is among them. These stars are tracked via
# source_catalog='bsc5' + bsc_hr_number instead of gaia_source_id (see
# db/migrations/0001_star_id_surrogate_key.sql).
#
# SIMBAD (not VizieR's own BSC5 mirror) is the data source here: VizieR's
# V/50/catalog table only carries HR/Name/HD/ADS/VarID/RAJ2000/DEJ2000/
# Vmag/B-V/SpType/NoteFlag -- no proper motion or parallax, needed for
# sync.matcher's positional-match propagation. SIMBAD recognizes "HR <n>"
# directly and returns full astrometry plus the same alias list
# fetch_name_aliases would give for a Gaia-sourced star.
BSC5_SIMBAD_FIELDS = ("ids", "ra", "dec", "pmra", "pmdec", "plx_value")

# BSC5_REF_EPOCH itself lives in sync.matcher (imported above) -- the
# positional-match radius pre-filter there needs it too, and matcher.py
# already had to be the shared home for GAIA_DR3_REF_EPOCH for the same
# reason. For a bright star with no Gaia entry, SIMBAD's own cross-matched
# astrometry is almost always sourced from the Hipparcos catalog (van
# Leeuwen's 2007 re-reduction) -- observed for Arcturus
# (coo_bibcode 2007A&A...474..653V). SIMBAD doesn't expose a clean
# per-field epoch for pmra/pmdec/plx_value the way it does coo_bibcode for
# position, so this is hardcoded rather than queried per star.


def resolve_bsc_hr_number(name: str) -> int:
    """Resolve a star name to its Bright Star (Harvard Revised) catalog
    number via SIMBAD -- the add_bsc_star counterpart to resolve_gaia_
    source_id above, for naked-eye stars Gaia never saw at all. No positional
    fallback: unlike a Gaia DR3 source_id, an HR number isn't something a
    cone search can produce -- SIMBAD carrying the identifier is the only
    path in.
    """
    result = simbad_servers.query(lambda simbad: simbad.query_object(name), "ids")
    if result is None or len(result) == 0:
        raise ValueError(f"could not resolve {name!r} via SIMBAD")

    return _hr_number_from_simbad(name, result["ids"][0].split("|"))


def resolve_bsc_hr_number_via_sesame(name: str) -> int:
    """resolve_bsc_hr_number through Sesame -- see resolve_gaia_source_id_via_sesame."""
    result = sesame.resolve(name)
    if result is None:
        raise ValueError(f"could not resolve {name!r} via SIMBAD (through Sesame)")
    return _hr_number_from_simbad(name, result.ids)


def _hr_number_from_simbad(name: str, ids: list[str]) -> int:
    hr_tokens = [tok for tok in ids if tok.startswith("HR ")]
    if not hr_tokens:
        raise ValueError(f"{name!r} resolved via SIMBAD but has no Bright Star (HR) catalog number")
    return int(hr_tokens[0].removeprefix("HR "))


def add_bsc_star(conn: psycopg.Connection, hr_number: int, input_name: str | None = None) -> dict:
    """Register a star with no Gaia source_id at all, via its Bright Star
    (Harvard Revised) catalog number -- see BSC5_SIMBAD_FIELDS above for why
    SIMBAD rather than VizieR is the data source. No Gaia photometry
    (phot_g_mean_mag etc.) is populated -- Johnson V isn't the same
    photometric system, and mapping one onto the other would be misleading
    rather than merely approximate. No RVS holding to seed either (unlike
    add_star) -- Gaia RVS is definitionally not available for a star Gaia
    doesn't carry at all.
    """
    result = simbad_servers.query(lambda simbad: simbad.query_object(f"HR {hr_number}"), *BSC5_SIMBAD_FIELDS)
    if result is None or len(result) == 0:
        raise ValueError(f"HR {hr_number} not found in SIMBAD")
    row = result[0]

    star = {
        "bsc_hr_number": hr_number,
        "ra": float(row["ra"]),
        "dec": float(row["dec"]),
        "ref_epoch": BSC5_REF_EPOCH,
        "pmra": clean_float(row["pmra"]),
        "pmdec": clean_float(row["pmdec"]),
        "parallax": clean_float(row["plx_value"]),
        "input_name": input_name,
        "name_aliases": [tok.strip() for tok in str(row["ids"]).split("|")] if row["ids"] else [],
    }

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO stars (source_catalog, astrometry_release, bsc_hr_number, ra, dec, ref_epoch, pmra, pmdec,
                                parallax, input_name, name_aliases)
            VALUES ('bsc5', 'bsc5', %(bsc_hr_number)s, %(ra)s, %(dec)s, %(ref_epoch)s, %(pmra)s,
                    %(pmdec)s, %(parallax)s, %(input_name)s, %(name_aliases)s)
            ON CONFLICT (bsc_hr_number) DO UPDATE SET
                ra = EXCLUDED.ra,
                dec = EXCLUDED.dec,
                ref_epoch = EXCLUDED.ref_epoch,
                pmra = EXCLUDED.pmra,
                pmdec = EXCLUDED.pmdec,
                parallax = EXCLUDED.parallax,
                input_name = COALESCE(EXCLUDED.input_name, stars.input_name),
                name_aliases = EXCLUDED.name_aliases
            RETURNING star_id
            """,
            star,
        )
        star["star_id"] = cur.fetchone()[0]

    conn.commit()
    return star


# Larger than it looks necessary: each chunk is one Gaia.launch_job round
# trip, and Gaia's TAP+ endpoint starts erroring after ~10 back-to-back
# queries in a short window (see _launch_gaia_job's docstring). A
# high-volume archive like LAMOST discovers ~10,000 new stars per page, so
# at chunk sizes of a few hundred that's enough launches per page to walk
# straight into that wall. 5000 keeps a single page under ~2 launches
# instead of ~20, at the cost of a longer (but still well within any POST
# body limit) query string per call.
BATCH_CHUNK_SIZE = 5000


def _fetch_astrometry_offline(conn: psycopg.Connection, chunk: list[int]) -> list[dict]:
    """offline=True's replacement for a live Gaia TAP batch query: pulls
    core astrometry straight from the local gaia_source_lite_mirror (see
    db/migrations/0011_gaia_source_lite_mirror.sql) instead. Covers every
    valid Gaia DR3 source_id, since that table mirrors the whole catalog --
    but only the 6 columns shitty_positional_match needs. parallax,
    phot_bp_mean_mag, phot_rp_mean_mag, has_rvs, and has_xp_continuous
    aren't in it, so a star added this way gets those left NULL/False
    (still fully trackable/matchable in the meantime) rather than blocking
    on the same live call that's hung syncs for 10+ minutes when Gaia's
    TAP+ service is degraded -- see _launch_gaia_job's docstring. A later
    run of scripts.backfill_gaia_astrometry fills these in, the same way it
    already does for stars added before these columns existed at all.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT source_id, ra, dec, pmra, pmdec, phot_g_mean_mag "
            "FROM gaia_source_lite_mirror WHERE source_id = ANY(%s)",
            (chunk,),
        )
        rows = cur.fetchall()
    return [
        {
            "gaia_source_id": source_id,
            "ra": ra,
            "dec": dec,
            "ref_epoch": GAIA_DR3_REF_EPOCH,
            "pmra": pmra,
            "pmdec": pmdec,
            "parallax": None,
            "phot_g_mean_mag": phot_g_mean_mag,
            "phot_bp_mean_mag": None,
            "phot_rp_mean_mag": None,
            "has_rvs": False,
            "has_xp_continuous": False,
        }
        for source_id, ra, dec, pmra, pmdec, phot_g_mean_mag in rows
    ]


def _fetch_astrometry_online(chunk: list[int]) -> list[dict]:
    """The original path: one live Gaia TAP batch query for full astrometry."""
    id_list = ",".join(str(sid) for sid in chunk)
    job = _launch_gaia_job(GAIA_BATCH_QUERY.format(top=len(chunk), id_list=id_list))
    table = job.get_results()
    return [
        {
            "gaia_source_id": int(row["source_id"]),
            "ra": float(row["ra"]),
            "dec": float(row["dec"]),
            "ref_epoch": float(row["ref_epoch"]),
            "pmra": clean_float(row["pmra"]),
            "pmdec": clean_float(row["pmdec"]),
            "parallax": clean_float(row["parallax"]),
            "phot_g_mean_mag": clean_float(row["phot_g_mean_mag"]),
            "phot_bp_mean_mag": clean_float(row["phot_bp_mean_mag"]),
            "phot_rp_mean_mag": clean_float(row["phot_rp_mean_mag"]),
            "has_rvs": bool(row["has_rvs"]),
            "has_xp_continuous": bool(row["has_xp_continuous"]),
        }
        for row in table
    ]


class AddStarsResult(NamedTuple):
    added: int
    gaia_degraded: bool


def add_stars_batch(
    conn: psycopg.Connection,
    gaia_source_ids: list[int],
    known_aliases: dict[int, list[str]] | None = None,
    offline: bool = False,
) -> AddStarsResult:
    """Add many stars in a handful of batched Gaia TAP queries instead of one
    call per star — add_star() itself is a live TAP round trip each time,
    which doesn't scale past a few dozen stars. Used for bulk-seeding a local
    test dataset directly from archive query results.

    Does NOT fetch SIMBAD's full alias list per star (that's one more live
    call each — fine for a single add_star(), not for thousands at once).
    known_aliases lets a caller who already resolved a star by name (e.g. via
    resolve_stellar_gaia_ids_batch) pass that specific name through so it
    gets cached — cheap, no extra API call, and it's what lets
    sync.matcher's name-priority-over-position path actually apply to these
    stars instead of falling through to a positional check that can
    spuriously fail (archive-reported coordinates are sometimes from a
    different physical instrument — e.g. the finder/acquisition camera —
    and can be off by arcminutes even when the name is correct). Merges with
    any aliases already cached rather than overwriting. Returns the number
    of stars actually inserted (not merely touched — a star we already have
    full Gaia astrometry for is skipped from the Gaia round trip entirely,
    see below, and doesn't count here even if it picks up a new alias).

    Stars already present in `stars` skip the Gaia call altogether -- a
    high-repeat archive (e.g. LAMOST re-observing the same targets across
    plates/nights) would otherwise re-fetch astrometry that can't have
    changed. They still get any new alias from this batch merged in
    directly, without spending a Gaia round trip on it.

    offline: see _fetch_astrometry_offline -- skips the live Gaia call
    entirely in favor of the local gaia_source_lite_mirror, at the cost of
    leaving 5 photometry/flag columns unset until a later online backfill.

    Even with offline=False, a chunk that exhausts _launch_gaia_job's
    retries (Gaia TAP+ genuinely down or stalling, not just one blip) falls
    back to the local mirror for that chunk and every remaining chunk in
    this same call, rather than raising and losing the whole page -- one
    degraded archive shouldn't cost every chunk after it a multi-minute
    retry-then-fail round trip. AddStarsResult.gaia_degraded reports whether
    this happened, so a caller (sync.runner/sync.main) can make later pages
    of the same archive start offline too instead of re-discovering the
    outage from scratch each page.
    """
    unique_ids = sorted(set(gaia_source_ids))
    if not unique_ids:
        return AddStarsResult(0, False)
    known_aliases = known_aliases or {}

    with conn.cursor() as cur:
        cur.execute("SELECT gaia_source_id FROM stars WHERE gaia_source_id = ANY(%s)", (unique_ids,))
        already_known = {row[0] for row in cur.fetchall()}

    if already_known:
        with conn.cursor() as cur:
            for sid in sorted(already_known):
                aliases = known_aliases.get(sid)
                if not aliases:
                    continue
                cur.execute(
                    """
                    UPDATE stars SET name_aliases = ARRAY(
                        SELECT DISTINCT UNNEST(
                            COALESCE(name_aliases, ARRAY[]::TEXT[]) || %(aliases)s::TEXT[]
                        )
                    )
                    WHERE gaia_source_id = %(gaia_source_id)s
                    """,
                    {"gaia_source_id": sid, "aliases": aliases},
                )
        conn.commit()

    new_ids = [sid for sid in unique_ids if sid not in already_known]

    total = 0
    gaia_degraded = False
    for i in range(0, len(new_ids), BATCH_CHUNK_SIZE):
        chunk = new_ids[i : i + BATCH_CHUNK_SIZE]
        if offline or gaia_degraded:
            stars = _fetch_astrometry_offline(conn, chunk)
        else:
            try:
                stars = _fetch_astrometry_online(chunk)
            except Exception:
                logger.warning(
                    "Gaia TAP exhausted retries fetching astrometry for %d star(s) -- "
                    "falling back to the local gaia_source_lite_mirror for the rest of "
                    "this batch",
                    len(chunk),
                    exc_info=True,
                )
                gaia_degraded = True
                stars = _fetch_astrometry_offline(conn, chunk)

        with conn.cursor() as cur:
            for star in stars:
                gaia_source_id = star["gaia_source_id"]
                star["input_name"] = None
                star["name_aliases"] = known_aliases.get(gaia_source_id) or None
                cur.execute(
                    """
                    INSERT INTO stars (gaia_source_id, ra, dec, ref_epoch, pmra, pmdec,
                                        parallax, phot_g_mean_mag, phot_bp_mean_mag, phot_rp_mean_mag,
                                        has_gaia_rvs, has_xp_continuous, input_name, name_aliases)
                    VALUES (%(gaia_source_id)s, %(ra)s, %(dec)s, %(ref_epoch)s, %(pmra)s,
                            %(pmdec)s, %(parallax)s, %(phot_g_mean_mag)s, %(phot_bp_mean_mag)s, %(phot_rp_mean_mag)s,
                            %(has_rvs)s, %(has_xp_continuous)s, %(input_name)s, %(name_aliases)s)
                    ON CONFLICT (gaia_source_id) DO UPDATE SET
                        name_aliases = ARRAY(
                            SELECT DISTINCT UNNEST(
                                COALESCE(stars.name_aliases, ARRAY[]::TEXT[])
                                || COALESCE(EXCLUDED.name_aliases, ARRAY[]::TEXT[])
                            )
                        )
                    """,
                    star,
                )
                total += 1
        conn.commit()

    return AddStarsResult(total, gaia_degraded)


SIMBAD_BATCH_CHUNK_SIZE = 300


# SIMBAD object types that are stars (or systems whose spectrum is a star's)
# but whose code doesn't end in '*', so the suffix rule in is_stellar_otype
# misses them. SIMBAD's own type tree (its otypedef table) files every one of
# these under "*".
#
# Found 2026-12-22 via LMC N66 (a planetary nebula with ~95 unattached HST/
# IUE/FUSE/Spitzer/ESO spectra). Unattached holdings whose name resolves to a
# type below, with a SIMBAD Gaia DR3 id: PN 17,487; HXB 9,625; Psr 2,805 (the
# optically visible companions, e.g. PSR J1023+0038); LXB 2,373; the
# candidate binaries/novae ~1,350 together.
#
# Left out on purpose, though SIMBAD also files them under "*": 'Pl' (a
# planet, not its host), 'out'/'HH' (outflows), 'PN?' (often a compact HII
# region or galaxy instead), and the other '?' candidates. 'ev' (unclassified
# transient) isn't under "*" at all.
STELLAR_OTYPES_WITHOUT_STAR_SUFFIX = frozenset({
    "PN",   # planetary nebula, central star included
    "Psr",  # pulsar
    "HXB",  # high-mass X-ray binary
    "LXB",  # low-mass X-ray binary
    # The star is in the middle of these codes. Unattached holdings, counted
    # the same way: s*b 13,592; Y*O 7,098; s*r 2,206; s*y 563.
    "s*b", "s*r", "s*y",  # blue, red, yellow supergiant
    "Y*O",  # young stellar object
    # Candidates: the subtype is in doubt, not that it's a stellar system.
    "XB?", "HX?", "LX?",  # X-ray binary
    "CV?",  # cataclysmic variable
    "No?",  # nova
    "Sy?",  # symbiotic star
})


def is_stellar_otype(otype) -> bool:
    """Whether a SIMBAD object-type code (basic.otype) is one we track."""
    code = str(otype or "").strip()
    return code.endswith("*") or code in STELLAR_OTYPES_WITHOUT_STAR_SUFFIX


_CONSTELLATIONS = (
    "And Ant Aps Aql Aqr Ara Ari Aur Boo Cae Cam Cap Car Cas Cen Cep Cet Cha Cir CMa CMi Cnc Col Com CrA CrB "
    "Crt Cru Crv CVn Cyg Del Dor Dra Equ Eri For Gem Gru Her Hor Hya Hyi Ind Lac Leo Lep Lib LMi Lup Lyn Lyr "
    "Men Mic Mon Mus Nor Oct Oph Ori Pav Peg Per Phe Pic PsA Psc Pup Pyx Ret Scl Sco Sct Ser Sex Sge Sgr Tau "
    "Tel TrA Tri Tuc UMa UMi Vel Vir Vol Vul"
).split()
_CONSTELLATION_BY_UPPER = {c.upper(): c for c in _CONSTELLATIONS}

# A variable-star name with no space before the constellation: "DODra",
# "Z-CHA", "V404_CYG". The designations are the ones variables really get:
# R-Z, two letters without J, or V plus a number. MU/NU/XI/PI are left out
# because "muCen" is far more often the bright star mu Cen than MU Cen.
_SQUASHED_VARIABLE_RE = re.compile(
    r"^([R-Z]|(?!MU|NU|XI|PI)[A-IK-Z]{2}|V\d{3,5})[_-]?(" + "|".join(_CONSTELLATIONS) + r")$", re.IGNORECASE
)


def simbad_spelling(name: str) -> str:
    """The name to ask SIMBAD for: a squashed variable-star name gets its
    space back ("DODra" -> "DO Dra"), anything else is unchanged. SIMBAD
    ignores case and repeated spaces but not a missing one, so it knows
    "DO Dra" and not "DODra"."""
    match = _SQUASHED_VARIABLE_RE.match(name.strip())
    if match is None:
        return name
    return f"{match[1].upper()} {_CONSTELLATION_BY_UPPER[match[2].upper()]}"


def _by_simbad_spelling(names: list[str]) -> dict[str, list[str]]:
    """SIMBAD spelling -> the distinct given names that share it."""
    spellings: dict[str, list[str]] = {}
    for name in sorted({n for n in names if n}):
        spellings.setdefault(simbad_spelling(name), []).append(name)
    return spellings


def resolve_stellar_gaia_ids_batch(
    names: list[str], unlisted: dict[str, tuple[float, float]] | None = None
) -> dict[str, int]:
    """Batch-resolve names to Gaia DR3 source_ids, keeping only SIMBAD-confirmed
    stars: most of SIMBAD's object-type codes for stars end in '*' (e.g. '*',
    'PM*', 'WD*', 'SB*'), while non-stellar types don't ('AGN', 'G', 'OpC',
    'BLL', ...) — live-verified against Proxima Centauri, M31, 3C 273,
    Sirius B, TRAPPIST-1, the Pleiades, and NGC 1. The exceptions, such as
    planetary nebulae, are in STELLAR_OTYPES_WITHOUT_STAR_SUFFIX.

    Used when bulk-seeding tracked stars from an archive's raw target_name
    field, where a full resolve_gaia_source_id() per name (with its
    cone-search fallback) would be too slow at this volume — SIMBAD-or-
    nothing here, no fallback. Names go to SIMBAD in simbad_spelling form;
    the result is keyed by the names as given.

    unlisted, if given, is filled with name -> SIMBAD (ra, dec) for the CVs
    and novae SIMBAD has no Gaia id for (see ingest.gaia_counterpart).
    """
    spellings = _by_simbad_spelling(names)
    unique_names = sorted(spellings)
    if not unique_names:
        return {}

    resolved: dict[str, int] = {}
    for i in range(0, len(unique_names), SIMBAD_BATCH_CHUNK_SIZE):
        chunk = unique_names[i : i + SIMBAD_BATCH_CHUNK_SIZE]
        try:
            result = simbad_servers.query_objects(chunk, "ids", "otype")
        except Exception:
            # SIMBAD outages/blips happen -- skip just this chunk instead of
            # losing every chunk already resolved before it (a single 404
            # or timeout mid-batch used to blow away the whole result).
            logger.warning("SIMBAD batch resolution failed for a chunk of %d names, skipping it", len(chunk), exc_info=True)
            continue
        if result is None:
            continue
        for row in result:
            if not is_stellar_otype(row["otype"]):
                continue
            ids_field = row["ids"]
            if ids_field is None:
                continue
            gaia_tokens = [tok for tok in str(ids_field).split("|") if tok.startswith("Gaia DR3 ")]
            queried_name = str(row["user_specified_id"]).strip()
            if not gaia_tokens:
                if unlisted is not None and str(row["otype"]).strip() in COUNTERPART_OTYPES:
                    ra, dec = clean_float(row["ra"]), clean_float(row["dec"])
                    if ra is not None and dec is not None:
                        for name in spellings.get(queried_name, [queried_name]):
                            unlisted[name] = (ra, dec)
                continue
            for name in spellings.get(queried_name, [queried_name]):
                resolved[name] = int(gaia_tokens[0].removeprefix("Gaia DR3 "))
    return resolved


SESAME_BATCH_WORKERS = 8


def resolve_stellar_gaia_ids_batch_via_sesame(names: list[str]) -> dict[str, int]:
    """resolve_stellar_gaia_ids_batch through Sesame, one name per request
    (Sesame has no batch form) -- the webapp's last resort when no SIMBAD
    server is up, for short lists only (see webapp's
    SESAME_MAX_NAME_LOOKUPS). Same rule: SIMBAD-confirmed stars with a
    SIMBAD Gaia DR3 id, no cone-search fallback. Raises
    sesame.SesameUnavailable if no Sesame instance answers at all."""
    spellings = _by_simbad_spelling(names)
    unique_names = sorted(spellings)
    if not unique_names:
        return {}
    if not sesame.any_available():
        raise sesame.SesameUnavailable("no Sesame instance is reachable")

    def one(name: str) -> int | None:
        try:
            result = sesame.resolve(name)
        except sesame.SesameUnavailable:
            logger.warning("Sesame lookup of %r failed on every instance, skipping it", name)
            return None
        if result is None or not is_stellar_otype(result.otype):
            return None
        gaia_tokens = [tok for tok in result.ids if tok.startswith("Gaia DR3 ")]
        return int(gaia_tokens[0].removeprefix("Gaia DR3 ")) if gaia_tokens else None

    with ThreadPoolExecutor(max_workers=SESAME_BATCH_WORKERS) as pool:
        found = dict(zip(unique_names, pool.map(one, unique_names)))
    return {
        name: source_id
        for spelling, source_id in found.items() if source_id is not None
        for name in spellings[spelling]
    }


def track_target_name_ids(conn: psycopg.Connection, records: list[RawObservation],
                          offline: bool = False) -> tuple[AddStarsResult, dict[int, target_ids.TargetId], set[int]]:
    """Track the stars whose Gaia ids are written in target names (see
    sync.target_ids). Returns the add_stars_batch result, id(record) -> id for
    every record with one, and the ids no Gaia release we hold has: old DR2
    ids, for SIMBAD to translate."""
    from ingest.dr4 import Dr3CounterpartLookup, register_dr4_sources
    from sync.positional_fallback import gaia_release_for_fallback  # imports this module

    found = target_ids.target_ids(records)
    targets = set(found.values())
    missing = targets - target_ids.tracked_stars(conn, targets).keys()
    result = AddStarsResult(0, False)
    if not missing:
        return result, found, set()
    # A name that says DR4 is only ever tried as a DR4 id.
    result = add_stars_batch(conn, [t.source_id for t in missing if t.release != 4], offline=offline)
    missing -= target_ids.tracked_stars(conn, missing).keys()
    if missing and gaia_release_for_fallback(conn) == "dr4":
        in_dr4 = [r[0] for r in conn.execute(
            "SELECT source_id FROM gaia_dr4_source_mirror WHERE source_id = ANY(%s)",
            (sorted({t.source_id for t in missing if t.release != 2}),)).fetchall()]
        register_dr4_sources(conn, in_dr4, Dr3CounterpartLookup())
        conn.commit()
        missing -= target_ids.tracked_stars(conn, missing).keys()
    return result, found, {t.source_id for t in missing if t.release in (None, 2)}


def discover_stars(conn: psycopg.Connection, archive_code: str, records: list[RawObservation], offline: bool = False) -> dict:
    """Track any new stars a batch of archive records reveals, before matching.

    Same discovery rule for every archive: a record with its own Gaia
    source_id is trusted outright (Gaia's own catalog is the "is this real"
    check already); a Gaia id written inside a raw_target_name is trusted if
    it agrees with the record's position (sync.target_ids); any other name is
    batch-resolved via SIMBAD and kept only if SIMBAD calls it stellar (see
    resolve_stellar_gaia_ids_batch) with a Gaia DR3 id, or if it's a CV or
    nova with an unmistakable Gaia DR4 source at SIMBAD's position
    (ingest.gaia_counterpart). Records with neither are left for
    sync.matcher's positional fallback against whatever's already tracked.

    Shared between sync.runner (incremental production syncs) and
    scripts.seed_small_test_data (one-off bulk seeding) so the two can't
    silently diverge in what counts as a new star.

    Returns names_attempted/names_resolved alongside stars_added — added
    specifically because this was previously invisible: More Info's "a
    small fraction of names don't resolve" claim was written from a single
    archive's own bespoke, unrepresentative counter (carmenes.py's cursor),
    not real data from this shared function every archive actually goes
    through. Now every archive's real resolution rate gets recorded in
    archive_sync_state.last_run_notes each run.

    offline: threaded through to add_stars_batch -- see there. Doesn't
    affect the SIMBAD name-resolution call above, which already degrades
    gracefully on its own (SIMBAD outages happen); this is specifically
    for Gaia TAP+ being the one that's degraded.

    The returned gaia_degraded flag mirrors AddStarsResult.gaia_degraded --
    set when this call's own Gaia TAP fetch (not a prior page's) exhausted
    its retries and fell back to the local mirror. A caller looping over
    pages of one archive (sync.main.sync_archive) can use it to start
    subsequent pages with offline=True instead of retrying a TAP that just
    proved itself unreachable, page after page.
    """
    known_aliases: dict[int, list[str]] = {}

    direct = [r for r in records if r.gaia_source_id is not None]
    for r in direct:
        if r.raw_target_name:
            known_aliases.setdefault(r.gaia_source_id, []).append(r.raw_target_name)

    try:
        by_id, named_ids, unknown_ids = track_target_name_ids(conn, records, offline=offline)
    except Exception:
        conn.rollback()
        logger.warning("%s: tracking Gaia ids from target names failed, continuing without it", archive_code, exc_info=True)
        by_id, named_ids, unknown_ids = AddStarsResult(0, False), {}, set()
    offline = offline or by_id.gaia_degraded

    unnamed = [r for r in records if r.gaia_source_id is None]
    unique_names = len({r.raw_target_name for r in unnamed if r.raw_target_name})
    by_id_names = {r.raw_target_name for r in unnamed
                   if id(r) in named_ids and named_ids[id(r)].source_id not in unknown_ids}
    # SIMBAD knows old DR2 ids, but not inside an observer's own label.
    names = [r.raw_target_name for r in unnamed if r.raw_target_name and id(r) not in named_ids]
    names += [f"Gaia DR2 {source_id}" for source_id in sorted(unknown_ids)]
    name_to_gaia: dict[str, int] = {}
    unlisted: dict[str, tuple[float, float]] = {}
    if names:
        try:
            name_to_gaia = resolve_stellar_gaia_ids_batch(names, unlisted=unlisted)
        except Exception:
            # SIMBAD outages happen — degrade to direct-Gaia-only +
            # positional matching against
            # whatever's already tracked, rather than losing the whole
            # sync page to one dependency being briefly down.
            logger.warning("%s: SIMBAD resolution failed during star discovery, continuing without it", archive_code, exc_info=True)
    for name, gaia_id in name_to_gaia.items():
        known_aliases.setdefault(gaia_id, []).append(name)

    all_ids = [r.gaia_source_id for r in direct] + list(name_to_gaia.values())
    result = add_stars_batch(conn, all_ids, known_aliases=known_aliases, offline=offline)
    counterparts: dict[str, int] = {}
    if unlisted:
        try:
            counterparts = track_counterparts(conn, unlisted)
        except Exception:
            # A bonus on top of SIMBAD's own ids: never worth losing the page.
            conn.rollback()
            logger.warning("%s: Gaia counterpart search failed, continuing without it", archive_code, exc_info=True)
    return {
        "stars_added": by_id.added + result.added,
        "names_attempted": unique_names,
        "names_resolved": len(by_id_names) + len(name_to_gaia) + len(counterparts),
        "gaia_degraded": by_id.gaia_degraded or result.gaia_degraded,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", help="Gaia DR3 source_id, or a star name to resolve via SIMBAD")
    args = parser.parse_args()

    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        if args.target.isdigit():
            star = add_star(conn, int(args.target))
        else:
            star = add_star_by_name(conn, args.target)
    print(star)


if __name__ == "__main__":
    main()
