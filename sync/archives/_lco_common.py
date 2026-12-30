"""Shared archive-api.lco.global fetch logic for lco_floyds.py and lco_nres.py.

Both instruments turned out to need real per-observation grouping, not a
single-RLEVEL-tier pick like gemini_igrins.py's -- observed, the
naive "just filter to the best RLEVEL" approach both undercounts (most
real observations, of either instrument, only have a raw RLEVEL=0 frame at
any given moment -- BANZAI-FLOYDS/BANZAI-NRES reprocessing lags behind, and
a real chunk of raw exposures never gets reprocessed at all) and, if
widened to include every RLEVEL, way overcounts: an unfiltered OBSTYPE=
SPECTRUM sample surfaced RLEVEL values like 14/16/17/23/24/25/27/28/35/36/
67/73/98 alongside 0/90/91 -- observed these are all internal
engineering/commissioning frames (proposal_id == 'calibrate' on every one
sampled, old IRAF-stage-letter basenames like "wecfzst_..._ws_1", and a
literal bogus 1973 observation_date shared by many of them), not real
reduction tiers a user would ever want. NRES's own calibrate-proposal
frames are dated normally (observed, starting 2020-03-01) -- the
bogus-1973 issue is FLOYDS-specific, but the proposal_id == 'calibrate'
exclusion handles both. Only the exact literal 'calibrate' is excluded,
not any proposal_id containing "calib" as a substring -- 'FLOYDS standards'
and 'COJ_calib' are real per-star spectrophotometric-standard proposals
(GD153, Feige110, BD+28 4211, ...), observed to produce normal,
real-star observations that belong in the output like any other target.

Real grouping key, observed: `observation_id` (aka BLKUID) ties
together every frame from one LCO "block" -- but a block can span far more
than one instrument's reduction tiers. Querying one real block unfiltered
(observation_id=825858139) returned 155 frames mixing FLOYDS science
frames with an sd05 guide-camera's entire frame stream; the OBSTYPE filter
has to be applied *before* grouping, not skipped in favor of grouping
alone, or a block collapses across totally unrelated instruments. Once
scoped to one obstype, a block's members are a real one-physical-target
processing family: e.g. a real NRES block held a raw `-e00` frame plus
`-e92-1d` (1D extracted spectrum, the one wanted), `-e92-2d` (rectified 2D,
a diagnostic), and `-e92-summary` (a plot/report) all under the same
RLEVEL=92 -- so even RLEVEL alone doesn't uniquely pick the right member;
the `-1d` basename suffix is the real "this is the final science spectrum"
signal (same role gemini_igrins.py's `spec_a0v.fits` substring plays).
FLOYDS additionally has a second legitimate final-tier shape, RLEVEL=90
under a plain (non-"-1d"-suffixed) "FLOYDSstandards_..." basename --
observed on real, current per-night standard-star exposures, not a
deprecated pipeline artifact; a RLEVEL=90-count-only check would
incorrectly suggest otherwise.

_rank below picks, per group: any `-1d`-suffixed member first (best);
else RLEVEL 90 (FLOYDS's other real final tier); else whatever's left
(normally RLEVEL 0, raw) -- covering every group, including thousands of
current real observations that only have a raw frame right now, without
ever emitting more than one row for one physical block. archive_obs_id is
the block id itself (not the per-frame id), so a later sync run that finds
a block's reduction has since caught up simply UPSERTs that same row from
raw to reduced (ON CONFLICT DO UPDATE, see sync/matcher.py) instead of
creating a second row -- this also self-heals the case where a block's raw
and reduced frames land on different fetch() pages.

Position data is per-*frame*, not per-instrument -- observed, a raw
(RLEVEL=0) or RLEVEL=90 FLOYDS/NRES frame carries a real GeoJSON `area`
sky-footprint polygon (still image-shaped, has WCS), but the final `-1d`
1D-extracted product does not (the spatial axis is gone by then, observed
on a real e91-1d/e92-1d record: no `area` key at all). ra/dec is the
simple centroid of `best`'s own polygon corners when present, None
otherwise -- so whichever tier `_rank` actually picked determines whether
a given group gets a positional fallback or falls through to name-only;
this is not a fixed per-instrument property -- checking only one `-1d`
record would incorrectly suggest otherwise.

That centroid is the detector's footprint, not the target. For FLOYDS it is
~165" from the star (2026-12-28), so FLOYDS reads the target position from the
frame's header instead (header_position), one small request per observation.

Some very old/manually-triggered engineering frames carry a null
`observation_id` (observed, 2017-era ENG-proposal NRES frames with no
proposal_id and no target_name at all) -- grouping on that key blindly
would silently coalesce multiple *unrelated* observations into a single
`archive_obs_id='None'` row, discarding all but whichever one `_rank`
happened to prefer (a real bug caught live via the pagination-overlap
smoke test: two different frames on two different pages both produced
`archive_obs_id='None'`, registering as a false "duplicate" between pages).
Rows with `observation_id is None` are skipped entirely instead --
consistent with skipping any other archive's malformed/non-target rows.

Pagination: anonymous requests cap `limit` at exactly 100 (observed,
150+ -> HTTP 400) and the `start=` filter is inclusive with no working
strict-inequality lookup (observed, `observation_date__gt=...` is
silently ignored) -- same client-side same-timestamp id-dedup boundary
guard as the original lco_floyds.py. Filtering out proposal_id=='calibrate'
happens client-side, after the request -- a page that's *entirely*
'calibrate' noise must not look like "caught up" to sync.runner (which
stops once a fetch() call returns zero records), so this loops internally,
advancing the watermark across successive upstream pages, until it either
produces at least one real group or the upstream API itself runs out of
rows -- observed this doesn't take more than a handful of extra
pages in practice (a full ascending page starting from the very first
'calibrate' frame already reaches 2021 by its 100th row), but MAX_INNER_PAGES
below still bounds it defensively rather than trusting that forever.
"""

from __future__ import annotations

import json
import logging
import os
import re
from datetime import date, datetime

import requests
from scipy.stats import circmean

from sync.base import RawObservation

logger = logging.getLogger(__name__)

BASE_URL = "https://archive-api.lco.global/frames/"

# Observed: anonymous requests reject limit > 100 outright (HTTP 400).
PAGE_SIZE = 100

# Sub-page size used to isolate a frame that makes the API 500 -- see
# _fetch_one_page.
PAGE_CHUNK = 10

EPOCH = "2000-01-01T00:00:00.000000Z"

# Internal engineering/commissioning frames, not real observations of a
# star -- see module docstring. Exact match only.
INTERNAL_PROPOSAL_ID = "calibrate"

# Defensive bound on how many upstream pages one fetch() call will walk
# past while looking for at least one non-'calibrate' group -- see module
# docstring for why an all-noise page must not look like "caught up".
MAX_INNER_PAGES = 300

# Acquisition-mode tags LCO schedulers append to target_name -- observed
# 2026-10 on real stars: "61_Cyg_A_wcs_LL", "sigma_Dra_bri_LL",
# "27_Tau_coo_LL" (en03 at sqa, 2016-17, 2,045 rows over 104 names, every
# one skipped), and NRES's "HD38858_bri", "HD49933_bri_engr",
# "alphaSco_bri_pystrat" (810 rows). wcs/bri/coo is how the target was
# acquired, the optional second token an engineering/pipeline label --
# neither is part of the star's name.
_ACQUISITION_SUFFIX = re.compile(r"_(wcs|bri|coo)(_(LL|engr|pystrat))?$")


def _clean_name(raw: str) -> str:
    # Underscores stand in for spaces ("HD_3765", "del_UMi"); sync.matcher's
    # _normalize_name only collapses whitespace, so they have to go here --
    # same convention as _irtf_common._clean_name.
    return _ACQUISITION_SUFFIX.sub("", raw.strip()).replace("_", " ").strip()


def _resolver_url(frame_id: int) -> str:
    return f"{BASE_URL}{frame_id}/"


def _rank(frame: dict) -> tuple:
    if frame["basename"].endswith("-1d"):
        tier = 0
    elif frame["reduction_level"] == 90:
        tier = 1
    else:
        tier = 2
    return (tier, -frame["reduction_level"], frame["id"])


def _is_reduced(frame: dict) -> bool:
    return frame["basename"].endswith("-1d") or frame["reduction_level"] == 90


def _centroid(area: dict | None) -> tuple[float, float] | None:
    if not area:
        return None
    coords = area["coordinates"][0]
    points = coords[:-1] if coords[0] == coords[-1] else coords
    if not points:
        return None
    # lon (RA) wraps at 0/360 -- a footprint straddling the seam (e.g.
    # corners at 359.9 and 0.1) averages to 180 with a plain arithmetic
    # mean, the opposite side of the sky. lat (dec) doesn't wrap for these
    # small footprints, so a plain mean is fine there.
    lon = circmean([p[0] for p in points], low=0, high=360)
    lat = sum(p[1] for p in points) / len(points)
    return lon, lat


def _sexagesimal(value, scale: float) -> float | None:
    parts = str(value or "").strip().lstrip("+-").split(":")
    try:
        degrees = sum(float(p) / 60**i for i, p in enumerate(parts)) * scale if len(parts) == 3 else None
    except ValueError:
        return None
    return -degrees if degrees is not None and str(value).strip().startswith("-") else degrees


def header_position(frame_id: int) -> tuple[float, float] | None:
    """Target position from a frame's FITS header: the catalogue coordinates
    the observer asked for (CAT-RA/CAT-DEC, newer frames), else the
    telescope's (RA/DEC). None if the header has neither."""
    resp = requests.get(f"{BASE_URL}{frame_id}/headers/", timeout=(15, 60))
    resp.raise_for_status()
    header = resp.json().get("data", {})
    for ra_key, dec_key in (("CAT-RA", "CAT-DEC"), ("RA", "DEC")):
        ra, dec = _sexagesimal(header.get(ra_key), 15.0), _sexagesimal(header.get(dec_key), 1.0)
        if ra is not None and dec is not None and 0 <= ra < 360 and -90 <= dec <= 90 and (ra, dec) != (0.0, 0.0):
            return ra, dec
    return None


# LCO answers about 3,000 anonymous requests a day, then 429 until the quota
# resets (measured 2026-12-30). A full FLOYDS re-walk needs ten times that, so
# every position read from a header is kept here. An observation's target
# doesn't change when a reduced frame replaces its raw one.
HEADER_CACHE_ENV = "LCO_HEADER_CACHE"
DEFAULT_HEADER_CACHE = "~/.cache/spectra_pointer/lco_header_positions.jsonl"


class HeaderPositions:
    """observation id -> header_position of one of its frames, remembered in a
    file (one [observation id, ra, dec] per line)."""

    def __init__(self, path: str | None = None):
        self.path = os.path.expanduser(path or os.environ.get(HEADER_CACHE_ENV) or DEFAULT_HEADER_CACHE)
        self.known: dict[str, tuple[float, float] | None] = {}
        if os.path.exists(self.path):
            with open(self.path) as f:
                for line in f:
                    if line.endswith("\n"):
                        observation_id, ra, dec = json.loads(line)
                        self.known[str(observation_id)] = None if ra is None else (ra, dec)

    def get(self, observation_id, frame_id: int) -> tuple[float, float] | None:
        key = str(observation_id)
        if key not in self.known:
            position = header_position(frame_id)
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            with open(self.path, "a") as f:
                f.write(json.dumps([key, *(position or (None, None))]) + "\n")
            self.known[key] = position
        return self.known[key]


def _get_frames(obstype: str, last_date: str, limit: int, offset: int = 0) -> list[dict]:
    resp = requests.get(
        BASE_URL,
        params={
            "public": "true",
            "OBSTYPE": obstype,
            "ordering": "observation_date",
            "limit": limit,
            "offset": offset,
            "start": last_date,
        },
        timeout=(15, 60),
    )
    resp.raise_for_status()
    return resp.json()["results"]


def _is_server_error(exc: requests.HTTPError) -> bool:
    return exc.response is not None and exc.response.status_code >= 500


def _fetch_one_page(obstype: str, last_date: str) -> list[dict]:
    """One PAGE_SIZE page from `last_date`, stepping around poisoned frames.

    Observed 2026-09: a single public FLOYDS frame (just after
    2014-11-23T14:13:38Z) makes archive-api.lco.global return HTTP 500 for
    any request whose page includes it -- `limit=1&offset=76` from the
    stuck cursor 500s while every neighbouring offset returns 200. The
    cursor never advanced past it, so lco_floyds failed identically every
    weekly run from at least 2026-08-22. On a 5xx this re-reads the same
    window in chunks of PAGE_CHUNK, then row-by-row inside any chunk that
    still fails, dropping only the rows that can't be served. If the first
    failing chunk serves nothing even row by row, it's a real outage, not
    a bad row: re-raise the original error.
    """
    try:
        return _get_frames(obstype, last_date, PAGE_SIZE)
    except requests.HTTPError as exc:
        if not _is_server_error(exc):
            raise
        page_error = exc

    results: list[dict] = []
    served_any = False
    for chunk_offset in range(0, PAGE_SIZE, PAGE_CHUNK):
        try:
            chunk = _get_frames(obstype, last_date, PAGE_CHUNK, chunk_offset)
        except requests.HTTPError as exc:
            if not _is_server_error(exc):
                raise
        else:
            served_any = True
            results.extend(chunk)
            if len(chunk) < PAGE_CHUNK:
                break
            continue

        for offset in range(chunk_offset, chunk_offset + PAGE_CHUNK):
            try:
                row = _get_frames(obstype, last_date, 1, offset)
            except requests.HTTPError as exc:
                if not _is_server_error(exc):
                    raise
                logger.warning("LCO %s: skipping unservable frame at offset %d from %s", obstype, offset, last_date)
                continue
            served_any = True
            if not row:
                return results
            results.extend(row)
        if not served_any:
            # A whole chunk, row by row, with nothing served: outage.
            raise page_error

    return results


def fetch(cursor: dict, obstype: str, instrument: str, position_from_header: bool = False) -> tuple[list[RawObservation], dict]:
    last_date = cursor.get("last_date", EPOCH)
    last_ids = set(cursor.get("last_ids", []))

    groups: dict[int, list[dict]] = {}
    for _ in range(MAX_INNER_PAGES):
        results = _fetch_one_page(obstype, last_date)
        if not results:
            break

        max_date = last_date
        max_date_ids: set[int] = set(last_ids)
        for row in results:
            frame_id = int(row["id"])
            obs_date_str = row["observation_date"]
            if obs_date_str == last_date and frame_id in last_ids:
                continue
            if row["proposal_id"] != INTERNAL_PROPOSAL_ID and row["observation_id"] is not None:
                groups.setdefault(row["observation_id"], []).append(row)
            if obs_date_str > max_date:
                max_date = obs_date_str
                max_date_ids = set()
            if obs_date_str == max_date:
                max_date_ids.add(frame_id)

        last_date, last_ids = max_date, max_date_ids
        if groups:
            break
    else:
        logger.warning("%s: hit MAX_INNER_PAGES (%d) still looking for real data", instrument, MAX_INNER_PAGES)

    headers = HeaderPositions() if position_from_header else None
    records = []
    for blkuid, members in groups.items():
        best = min(members, key=_rank)
        centroid = headers.get(blkuid, best["id"]) if headers else _centroid(best.get("area"))
        ra, dec = centroid if centroid else (None, None)
        obs_date: date = datetime.strptime(best["observation_day"], "%Y-%m-%d").date()
        records.append(
            RawObservation(
                archive_obs_id=str(blkuid),
                archive_url=_resolver_url(best["id"]),
                instrument=instrument,
                obs_date=obs_date,
                program_id=best.get("proposal_id"),
                ra=ra,
                dec=dec,
                raw_target_name=_clean_name(best.get("target_name") or "") or None,
                reduction_status="reduced" if _is_reduced(best) else "raw",
            )
        )

    new_cursor = {"last_date": last_date, "last_ids": sorted(last_ids)}
    return records, new_cursor
