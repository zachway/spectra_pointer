"""shitty_positional_match: a deliberately low-confidence positional fallback
for records that already carry a raw position but matched neither by
identifier (direct_gaia_column/name_resolved) nor by matcher.py's tight,
1"-radius positional_easy_match.

Design rationale, based on per-archive magnitude percentiles and a
candidate-density/distance/magnitude-gap analysis:

1. Widen the search to SHITTY_MATCH_RADIUS_ARCSEC (60", not matcher.py's 1")
   against our own tracked `stars`, *and* run a live Gaia DR3 cone search to
   the same effective radius -- our own `stars` table is a small subset of
   what Gaia actually sees in the field (e.g. a G=7.24 star sitting 3.5"
   from a record with zero tracked candidates would otherwise never be
   discovered). Both sides are proper-motion-propagated to each record's own
   observation epoch before that 60" cutoff is applied precisely.
2. A BSC5-tracked star in range wins outright: nothing Gaia sees in the same
   field can outshine a star bright enough that Gaia itself couldn't measure
   it (see ingest.add_star.add_bsc_star's own docstring for why those ~70
   stars have no phot_g_mean_mag at all -- treating that as "no magnitude
   info" would rank the brightest stars in the sky as the LEAST plausible
   candidates, backwards). Only when exactly one BSC5 star is in range,
   though -- see BSC5_DISAMBIGUATION_RATIO for the close-visual-binary case
   (e.g. Alpha Cen A/B) where two BSC5 stars are both nearby and brightness
   can't tell them apart the way it does against a Gaia candidate.
3. Otherwise, drop any candidate fainter than that archive's empirical
   faintness ceiling (see ARCHIVE_FAINTNESS_CEILING_MAG): a handful of
   "sole candidate in the field" hits were observed at G=18-20, implausibly
   faint for the old pointed spectrographs this fallback mostly exists for.
   Sole-candidacy and
   plausibility are different claims; both are required.
4. Among the survivors: a single one wins outright ("matches with a single
   Gaia source"); with 2+, the brightest must beat the runner-up by
   MAG_CONTRAST_THRESHOLD magnitudes (same rule scripts/seed_bsc5_bright_
   stars.py already uses to call a Gaia cross-match candidate real rather
   than an unrelated neighbor -- ~32% of multi-candidate records in this
   project's own data clear it, not a coin flip).
5. PROXIMITY_OVERRIDE_RATIO guards the one failure mode brightness-contrast
   alone doesn't catch: a much closer but modestly fainter candidate losing
   to a brighter one further away (e.g. a G=13.96 source at 56.8" vs. a
   G=16.92 source at only 6.6" in the same field) -- this is also the
   mechanism that protects against a
   transient (nova/CV) whose quiescent Gaia magnitude doesn't reflect what
   made it observable. It only counts candidates at or brighter than the
   archive's faintness ceiling (since 2026-12-10, user decision): a much
   closer source fainter than the ceiling no longer blocks the winner. That
   gives up the transient protection for transients fainter than the
   ceiling in quiescence, in exchange for not letting faint/spurious Gaia DR4
   detections near bright stars block ~400k otherwise-clear matches (see
   pick_best_candidate). Unlike the faintness ceilings and contrast threshold,
   this specific ratio has NOT been empirically calibrated against known-good
   matches the way INSTRUMENT_MATCH_RADIUS_OVERRIDES_ARCSEC was (see
   sync.matcher) -- treat it as a starting guard, not a tuned constant.

Positions are first corrected for the instrument's own measured pointing
offset that week, where it has one (sync.pointing_offsets). The holding keeps
the archive's recorded position; the separation stored is from the corrected
one.

Never produces match_status='matched' -- every result lands in needs_review,
regardless of how strong the evidence looks, since the underlying signal
(nearest/brightest plausible star) is an inference, not a confirmed
identifier the way name_resolved or direct_gaia_column are. An extragalactic
transient (a supernova in a host galaxy, say) isn't a star this database can
correctly resolve to at all -- for those, this mostly just fails to find any
plausible candidate (no real point source matches), which fails safe rather
than fails wrong.

Query architecture: this replaces an earlier upload+CONTAINS design (PRs
#110/#112/#114/#115). That approach uploaded each batch of our own records
to Gaia's TAP+ service and cross-matched them against
gaiadr3.gaia_source_lite via CONTAINS(POINT, CIRCLE) -- a spatial join
Gaia's query planner cannot optimize well for an uploaded table: individual
jobs ranged from 5 minutes to over 2 hours (occasionally hitting Gaia's
hard 7200s server-side
abort), and because run_shitty_positional_match only committed once per
whole multi-bucket chunk, 16+ hours of real Gaia work produced zero durable
rows.

This version instead walks Gaia's own HEALPix indexing scheme directly. Per
ESA's Gaia DR3 documentation ("Source Identifiers -- Assignment and Usage
throughout DPAC", GAIA-C3-TN-ARI-BAS-020), source_id's high bits (36-63)
encode the source's nested HEALPix level-12 pixel: healpix_L = source_id >>
(35 + 2*(12-L)) for any level L <= 12. That means "every Gaia source in this
patch of sky" can be fetched with a plain `source_id BETWEEN x AND y` range
scan against gaia_source_lite's own primary-key ordering -- no upload table,
no per-point spatial join at all. A single real cell (level 7, ~0.21 sq
deg) returned 5,724 rows in 366s -- faster than most of the old design's
CONTAINS jobs, but not a dramatic win either, and a check against the real
13.1M-record backlog found it touches
100% of all possible cells at level 5, 97% at level 6, and 75% at level 7 --
i.e. this project's pending records are spread across essentially the whole
sky at any coarse-to-moderate granularity, so coarser levels don't reduce
round-trip count much, they just make each round trip heavier. Net result:
fully sequential processing of the whole backlog is on the order of months
at any level tested -- this rewrite fixes correctness (real proper-motion
handling) and durability (per-cell commits instead of one commit per giant
multi-hour chunk), but closing the remaining throughput gap needs a
separate lever (running multiple Gaia jobs concurrently instead of one at a
time, and/or a one-time bulk pull of the relevant Gaia catalog slice into a
local table so future runs skip Gaia's TAP service entirely) -- not yet
implemented. See GAIA_HEALPIX_LEVEL's own comment for why level 7
specifically was chosen given that tradeoff.

The new shape also removes the record-chunking and per-archive looping the
old design needed: instead of "for each archive, for each chunk of records,
query Gaia," this walks "for each HEALPix cell any pending record (across
every requested archive at once) falls in, fetch that cell's Gaia pool once
and match everything in it" -- a HEALPix cell doesn't care which archive a
record belongs to, so archives sharing sky coverage now share Gaia round
trips instead of each re-querying overlapping regions. Commits happen once
per cell rather than once per whole run, so a crash mid-run only loses at
most one cell's worth of (re-runnable) work.
"""

from __future__ import annotations

import logging
import os
import time
from collections import defaultdict
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, replace

import astropy_healpix as ah
import psycopg
from astropy import units as u
from astropy.coordinates import SkyCoord
from astroquery.gaia import Gaia

from ingest.add_star import add_stars_batch
from ingest.dr4 import Dr3CounterpartLookup, register_dr4_sources
from sync import matcher, pointing_offsets
from sync.base import RawObservation, clean_float

logger = logging.getLogger(__name__)

# See module docstring point 1 for why 60", not matcher.py's tight 1" or the
# full 2' this was explored out to.
SHITTY_MATCH_RADIUS_ARCSEC = 60.0

# See module docstring point 4. Measured against this project's own data:
# ~32% of records with 2+ candidates within 2' clear this gap -- a real,
# non-trivial population, not noise.
MAG_CONTRAST_THRESHOLD_MAG = 2.0

# See module docstring point 5 -- NOT empirically calibrated, a starting
# guard only.
PROXIMITY_OVERRIDE_RATIO = 3.0

# Guards the BSC5 categorical-win rule (point 2) against its own blind spot:
# it's sound when there's at most one BSC5 star nearby (nothing Gaia sees
# can outshine a naked-eye star), but says nothing about *which* BSC5 star
# it is when two are both in range -- brightness can't disambiguate between
# them the way it does against a Gaia candidate, since neither has a
# phot_g_mean_mag at all. Confirmed live (2026-09-16): Alpha Cen A and B
# (HR 5459/5460) sit only ~10-15" apart on sky and both carry the same
# Hipparcos ref_epoch (1991.25) with a simple linear proper-motion model
# that doesn't capture their ~80-year mutual orbit's curvature -- over a
# multi-decade extrapolation both propagated positions drift by a similar,
# large (tens of arcsec) amount, so whichever ends up marginally closer for
# a given record was essentially a coin flip of propagation error, not
# evidence about which star was actually observed. The nearest BSC5
# candidate must beat the runner-up by this ratio (same shape as
# PROXIMITY_OVERRIDE_RATIO, kept separate since it guards a different
# comparison -- separation vs. separation, not magnitude vs. separation) or
# the match is treated as ambiguous rather than a confident categorical win.
# NOT empirically calibrated beyond the Alpha Cen A/B case that surfaced it --
# a starting guard, not a tuned constant.
BSC5_DISAMBIGUATION_RATIO = 2.0

# phot_g_mean_mag percentiles (p99) of stars behind each archive's own
# already-CONFIRMED matches (match_status='matched'), queried from
# production data. p99 is used rather than max because max clusters at G~20-22
# across every archive regardless of its real characteristic depth --
# almost certainly a handful of pre-existing bad matches, not evidence of
# real reach.
#
# Archives not listed here haven't been individually calibrated yet --
# DEFAULT_FAINTNESS_CEILING_MAG is a deliberately mid-of-the-observed-range
# placeholder, not a real per-archive measurement. Extending this table to
# the rest of the archives sharing this fallback is follow-up work.
ARCHIVE_FAINTNESS_CEILING_MAG: dict[str, float] = {
    "dao": 13.0,
    "lick": 15.1,
    "irtf_spex": 16.4,
    "asiago": 15.8,
    "irtf_legacy": 18.0,
    "cfht_cadc": 16.3,
    "eso_raw": 19.0,
    "gtc": 21.0,
    "eso": 19.2,
    "koa": 20.4,
    "mast": 19.5,
    "gemini": 20.3,
    "ing": 19.8,
    "noirlab": 19.4,
    "oirsa": 20.8,
}
DEFAULT_FAINTNESS_CEILING_MAG = 18.0

# Archives whose rows an unscoped pass (no only_archives) must leave alone
# because their entry above hasn't been measured yet: the ceiling comes from
# an archive's own confirmed matches, which only exist once its first sync
# has finished. Without this the monthly reconcile's unscoped pass would
# match these rows against the placeholder default. Naming an archive
# explicitly (--only) still runs it. Remove an archive from here in the same
# change that adds its ceiling.
CEILING_PENDING_ARCHIVES: frozenset[str] = frozenset({"aat", "aat_2df", "irtf_library", "lick_ids"})

# HEALPix level (nested scheme) used to bucket both our own pending records
# and Gaia's own source_id-encoded pixel index -- see module docstring for
# the source_id encoding this relies on.
#
# Level 7 (nside=128) gives ~0.21 sq deg/cell (~27.5' across). Safety margin
# checked against this project's real backlog (13.1M
# pending records spanning obs_date 1978-02-25 to 2026-08-17): worst-case
# proper-motion drift is 38 years * MAX_PM_ARCSEC_PER_YEAR = ~6.5', plus
# SHITTY_MATCH_RADIUS_ARCSEC=60" = ~7.5' worst-case total reach -- comfortably
# under the ~27.5' cell width (~3.65x margin), so a true candidate for a
# record in cell C can only ever live in C or its immediate ring of
# neighbours (see _healpix_cell_and_ring), never further out.
#
# Level, not size, was the real open question: the same check found the
# backlog touches 100% of all possible cells at level 5 and 97% at level 6 --
# i.e. coarser levels don't meaningfully reduce the number of Gaia round
# trips needed once you're already near full-sky coverage, they only make
# each individual round trip heavier. Level 7 (146,827 occupied cells,
# ~366s each for one real cell) was chosen over that or level 8
# (ESA's own documented level for source_id-range queries, safety margin
# ~1.83x -- tighter but still positive) specifically for morgan's practical
# constraints: smaller per-query result sets, and per-cell commits (see
# run_shitty_positional_match) landing more often, so progress is visible
# and a crash loses less. NOT chosen to minimize total wall-clock time --
# at any level tested, fully sequential processing of the whole backlog is
# on the order of months; see module docstring's note on remaining
# throughput levers (concurrency, or a one-time bulk catalog pull) still
# needed to close that gap.
GAIA_HEALPIX_LEVEL = 7

_HEALPIX = ah.HEALPix(nside=2**GAIA_HEALPIX_LEVEL, order="nested", frame="icrs")

# gaiadr3.gaia_source_lite, not the full gaia_source -- same row count, but
# only 51 columns instead of 150+, and it's Gaia's own documented
# optimization for exactly this kind of query ("substantially improve the
# performance of various types of ADQL queries" -- ESA Gaia archive's
# "Writing queries" help page, sec. 2.1). The dedicated Gaia.cross_match /
# cross_match_basic helpers were checked and ruled out for this use case --
# their radius argument is hard-capped at 10", well under
# SHITTY_MATCH_RADIUS_ARCSEC (60", before PM padding); source_id range
# scanning sidesteps that limitation entirely since it isn't a radius search
# at all.
# Queried against the local mirror (see db/migrations/0011_gaia_source_lite_mirror.sql
# and scripts/load_gaia_source_lite.py), not live against Gaia's TAP+ service --
# same source_id-range-scan shape as the original design (see module
# docstring for why that beats an uploaded-table CONTAINS join), just run
# locally now that Gaia's own server-side throttling (see GAIA_FETCH_CONCURRENCY's
# history below) turned out to be the real remaining throughput ceiling
# once this project's own per-cell CPU/memory bottlenecks were fixed.
GAIA_SOURCE_LITE_MIRROR_QUERY = """
SELECT source_id, ra, dec, pmra, pmdec, phot_g_mean_mag
FROM gaia_source_lite_mirror
WHERE {ranges_clause}
"""

# The DR4 counterpart (docs/gaia_dr4_migration.md, step 2), with each
# source's own ref_epoch -- unlike DR3, it isn't one fixed epoch for all
# sources. Same source_id-range scan: DR4 source_ids encode HEALPix the same
# way.
#
# Candidates are DR4's high-quality gaia_source sources only
# (in_gaia_source), not the full ~2.8B all_source set the mirror holds: the
# ~800M extra sources are mostly faint or spurious detections, and in a 60"
# search they add rivals that make the brightness rules give up. Measured
# 2026-12-10 on 3,000 starred holdings that came out 'lost' on the full
# pool: 0 resolved with the full pool vs 2,521 (84%, all back to their own
# star) with gaia_source only. SHITTY_MATCH_DR4_POOL=all restores the full set.
GAIA_DR4_MIRROR_QUERY = """
SELECT source_id, ra, dec, pmra, pmdec, phot_g_mean_mag, ref_epoch
FROM gaia_dr4_source_mirror
WHERE {pool_filter}({ranges_clause})
"""


def _dr4_pool_filter() -> str:
    return "" if os.environ.get("SHITTY_MATCH_DR4_POOL", "").strip().lower() == "all" else "in_gaia_source AND "

# Regions in the Flatiron DR4 mirror (scripts.load_gaia_dr4_mirror): the DR4
# pool is only used once all are loaded -- a partial mirror would silently
# miss candidates in the missing regions.
DR4_MIRROR_REGIONS = 1788

# DR4 all_source epochs seen: ~2014.7-2019.5. Padding the tracked-star query
# against both ends covers any star's stored epoch (DR3 2016.0, DR4 per source).
REF_EPOCH_RANGE = (2014.0, 2020.0)


def gaia_release_for_fallback(conn: psycopg.Connection) -> str:
    """'dr4' once gaia_dr4_source_mirror is fully loaded, else 'dr3'.
    SHITTY_MATCH_GAIA_RELEASE=dr3|dr4 overrides."""
    forced = os.environ.get("SHITTY_MATCH_GAIA_RELEASE", "").strip().lower()
    if forced in ("dr3", "dr4"):
        return forced
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM gaia_dr4_source_mirror_load_log")
            loaded = cur.fetchone()[0]
    except psycopg.Error:
        conn.rollback()
        return "dr3"
    if loaded >= DR4_MIRROR_REGIONS:
        return "dr4"
    logger.warning("gaia_dr4_source_mirror has %d of %d regions; positional fallback uses the DR3 mirror",
                   loaded, DR4_MIRROR_REGIONS)
    return "dr3"


GAIA_LAUNCH_JOB_ATTEMPTS = 5
GAIA_LAUNCH_JOB_BACKOFF_SECONDS = 15

# How often to poll and log an in-flight async job's phase. Gaia.launch_job_
# async(background=False) (the default) blocks internally inside astroquery
# until the job finishes, with no visibility into whether it's PENDING,
# QUEUED, or EXECUTING the whole time -- in production, a run has sat with
# ~0% CPU and zero log output for 30+ minutes with no way
# to tell whether it was stuck or just slow. background=True plus polling
# here trades a few extra round trips for that visibility.
GAIA_JOB_POLL_SECONDS = 10

# How many HEALPix cells' Gaia fetches to keep in flight at once (see
# run_shitty_positional_match). Gaia's TAP+ service does not give a clean
# multiplicative speedup from client-side concurrency: an earlier 5-way test
# (2026-08-19) saw 2 of 5 launches fail transiently and per-job latency rise
# under load (a cell that took 366s isolated took 987s under 5-way load),
# consistent with server-side fair-share throttling; 2-way ran cleanly with
# no failures, so that's what shipped first.
#
# Retested 5-way on 2026-08-20 (production run against the real backlog,
# not an isolated smoke test): all 5 launches succeeded, 4 of 5 completed
# cleanly in ~1160-1164s each with no transient failures logged, and the
# one phase regression seen (EXECUTING -> QUEUED briefly) recovered on its
# own -- a materially better result than the 2026-08-19 test, though it's
# one data point and the run was cut short by an unrelated cause (see
# scripts.shitty_positional_match's module docstring: the *caller* loading
# the full ~13.1M-record backlog into memory before this ever ran OOM-killed
# morgan, not this concurrency setting). Retrying 5-way now that the caller
# pages its input instead of loading everything at once.
GAIA_FETCH_CONCURRENCY = 5

# Upper bound on distinct observation epochs propagated per
# matcher.propagate_many_epochs call, when the candidate pool is small
# enough that PROPAGATION_ARRAY_ELEMENT_BUDGET wouldn't otherwise limit it.
EPOCH_PROPAGATION_CHUNK_SIZE = 2000

# Element (candidates x epochs) budget per matcher.propagate_many_epochs
# call -- caps a single chunk's propagated-position array regardless of how
# large a cell's tracked/live candidate pool is. Measured empirically at
# ~193 bytes/element for a real propagated array (tracemalloc, S=1000,
# E=2000), so this budget bounds one array to roughly 100MB. Needed because
# EPOCH_PROPAGATION_CHUNK_SIZE alone assumes a modest candidate count: a
# live morgan run (2026-08-27) hit a dense/galactic-plane cell whose Gaia
# pool alone held tens of thousands of sources, and 2000 epochs x that
# many candidates produced a single allocation that spiked RSS from ~6GB to
# ~23GB in under a minute -- had to be killed before it OOM-killed the host
# again. See _epoch_chunk_size.
PROPAGATION_ARRAY_ELEMENT_BUDGET = 500_000


def _epoch_chunk_size(candidate_count: int) -> int:
    """How many distinct epochs to propagate per matcher.propagate_many_epochs
    call, given a cell's candidate pool size -- min of the flat
    EPOCH_PROPAGATION_CHUNK_SIZE cap and whatever keeps candidate_count *
    chunk_size under PROPAGATION_ARRAY_ELEMENT_BUDGET, so a cell with an
    unusually large candidate pool automatically gets smaller epoch chunks
    instead of the same one blowing up memory."""
    return max(1, min(EPOCH_PROPAGATION_CHUNK_SIZE, PROPAGATION_ARRAY_ELEMENT_BUDGET // max(candidate_count, 1)))


# Observation dates are bucketed to the nearest EPOCH_BUCKET_YEARS before
# grouping (see _epoch_bucket/_process_cell), instead of using each record's
# own exact date as its propagation epoch. Live-profiled (py-spy, 2026-08-31)
# against a real dense field (an SMC/LMC cell, ~132378, with a Gaia candidate
# pool in the 250k-500k range): _epoch_chunk_size collapses to 1 for a pool
# that large, and the cell's tens of thousands of records span enough
# distinct exact dates that the run was paying a full apply_space_motion
# setup (Time/TDB-scale conversion, coordinate representation) once per
# epoch, over the whole huge candidate array, for every single one of those
# dates -- exactly the "near-zero record rate" failure mode
# EPOCH_PROPAGATION_CHUNK_SIZE/PROPAGATION_ARRAY_ELEMENT_BUDGET were already
# built to guard against, just at a scale those two alone don't fully cover.
#
# Safe to round: matcher.MAX_PM_ARCSEC_PER_YEAR (10.3"/yr) is itself
# Barnard's Star's real proper motion -- the fastest-moving star known, and
# already this codebase's standing worst-case baseline (see its own
# docstring and this module's GAIA_HEALPIX_LEVEL comment). Rounding a
# record's observation epoch to the nearest bucket center introduces at most
# half a bucket's width of extra/missing PM drift: 0.5 * 0.1yr * 10.3"/yr =
# 0.515" worst case, ~0.86% of SHITTY_MATCH_RADIUS_ARCSEC (60") -- and that's
# for a star as fast as Barnard's Star specifically; every slower star (the
# overwhelming majority) sees proportionally less. This has nothing to do
# with Gaia's own reference epoch (GAIA_DR3_REF_EPOCH, 2016.0, often decades
# from a record's real obs_date) -- that gap is exactly what
# apply_space_motion already exists to bridge; this only rounds *which*
# nearby target epoch a record gets propagated to, not whether propagation
# happens at all.
#
# Collapses "thousands of near-unique dates in one cell" down to at most
# (date range in years) / EPOCH_BUCKET_YEARS distinct buckets regardless of
# how many exact distinct dates exist -- e.g. a cell spanning 46 years (this
# project's real backlog: obs_date 1978-02-25 to 2026-08-17, see
# GAIA_HEALPIX_LEVEL's own comment) tops out at 460 buckets even in the
# worst case, and real observation dates cluster in campaigns/nights far
# more than that bound suggests.
EPOCH_BUCKET_YEARS = 0.1


def _epoch_bucket(jyear: float) -> float:
    return round(jyear / EPOCH_BUCKET_YEARS) * EPOCH_BUCKET_YEARS


def _launch_gaia_job(query: str):
    """Gaia.launch_job_async, retried on transient TAP failures -- same
    reasoning as ingest.add_star._launch_gaia_job (a different module's
    sync-based retry helper, not reused directly here since this one needs
    the async/polling variant): the synchronous endpoint
    (Gaia.launch_job) injects a client-side TOP 2000 and isn't suitable for
    an unbounded-size result like a HEALPix cell's full source pool.

    Launched with background=True and polled explicitly (see
    GAIA_JOB_POLL_SECONDS) rather than left to astroquery's own internal
    blocking wait, so a stuck/slow job is visible in logs as it happens
    instead of as silence.
    """
    last_exc: Exception | None = None
    for attempt in range(GAIA_LAUNCH_JOB_ATTEMPTS):
        try:
            job = Gaia.launch_job_async(query, background=True)
            start = time.monotonic()
            last_phase = None
            while not job.is_finished():
                phase = job.get_phase(update=True)
                if phase != last_phase:
                    logger.info("Gaia job %s: %s (%.0fs elapsed)", job.jobid, phase, time.monotonic() - start)
                    last_phase = phase
                if job.is_finished():
                    break
                time.sleep(GAIA_JOB_POLL_SECONDS)
            final_phase = job.get_phase()
            logger.info("Gaia job %s: %s (%.0fs total)", job.jobid, final_phase, time.monotonic() - start)
            if final_phase != "COMPLETED":
                raise RuntimeError(f"Gaia job {job.jobid} ended in phase {final_phase}, not COMPLETED")
            return job
        except Exception as exc:
            last_exc = exc
            if attempt < GAIA_LAUNCH_JOB_ATTEMPTS - 1:
                delay = GAIA_LAUNCH_JOB_BACKOFF_SECONDS * (2**attempt)
                logger.warning(
                    "Gaia TAP range-scan failed (attempt %d/%d), retrying in %ds: %s",
                    attempt + 1, GAIA_LAUNCH_JOB_ATTEMPTS, delay, exc,
                )
                time.sleep(delay)
    raise last_exc


@dataclass
class Candidate:
    star_id: int | None       # None if not yet tracked in `stars`
    gaia_source_id: int | None  # DR3 id; for an untracked DR4-pool source, its DR4 id (see gaia_release)
    source_catalog: str       # 'bsc5' | 'gaia' | 'gaia_untracked'
    separation_arcsec: float
    phot_g_mean_mag: float | None
    gaia_dr4_source_id: int | None = None


def faintness_ceiling_mag(archive_code: str) -> float:
    return ARCHIVE_FAINTNESS_CEILING_MAG.get(archive_code, DEFAULT_FAINTNESS_CEILING_MAG)


def _healpix_cell(ra: float, dec: float) -> int:
    return int(_HEALPIX.lonlat_to_healpix(ra * u.deg, dec * u.deg))


def _healpix_source_id_range(pix: int) -> tuple[int, int]:
    """See module docstring's source_id encoding. shift=35 converts a level-
    12 pixel index to source_id's leading bits; the extra 2*(12-level) widens
    that to whatever coarser GAIA_HEALPIX_LEVEL pixel this project actually
    buckets by (each level up merges 4 child pixels into 1, i.e. 2 more bits)."""
    shift = 35 + 2 * (12 - GAIA_HEALPIX_LEVEL)
    return pix << shift, ((pix + 1) << shift) - 1


def _healpix_cell_and_ring(pix: int) -> list[int]:
    """pix plus its (up to 8) immediate neighbours -- see GAIA_HEALPIX_LEVEL
    for why this ring is guaranteed wide enough to catch every true
    candidate for any record whose own cell is pix. Near the poles HEALPix
    cells are irregular and neighbours() can repeat/omit entries; harmless
    here since this only ever widens or leaves unchanged the fetched area,
    never narrows it below a full ring."""
    neighbours = [int(n) for n in _HEALPIX.neighbours(pix) if n >= 0]
    return sorted(set([pix, *neighbours]))


def pick_best_candidate(archive_code: str, candidates: list[Candidate]) -> tuple[Candidate | None, str]:
    """Pure decision logic (see module docstring points 2-5) -- no DB/network
    access, so this is the part worth unit-testing directly rather than only
    smoke-testing live.
    """
    if not candidates:
        return None, "no candidates within radius"

    bsc5_candidates = [c for c in candidates if c.source_catalog == "bsc5"]
    if bsc5_candidates:
        bsc5_candidates.sort(key=lambda c: c.separation_arcsec)
        winner = bsc5_candidates[0]
        if len(bsc5_candidates) > 1:
            runner_up = bsc5_candidates[1]
            # See BSC5_DISAMBIGUATION_RATIO -- two+ BSC5 stars in range (a
            # close naked-eye visual binary, most notably) can't be told
            # apart by brightness the way a BSC5-vs-Gaia comparison can.
            if runner_up.separation_arcsec < winner.separation_arcsec * BSC5_DISAMBIGUATION_RATIO:
                return None, (
                    f"{len(bsc5_candidates)} BSC5 bright stars within radius, too close together "
                    "to disambiguate by position alone"
                )
        return winner, "bsc5 bright-star match (categorical win)"

    ceiling = faintness_ceiling_mag(archive_code)
    plausible = [c for c in candidates if c.phot_g_mean_mag is not None and c.phot_g_mean_mag <= ceiling]
    if not plausible:
        return None, f"no candidate at or brighter than {archive_code}'s faintness ceiling (G<={ceiling})"

    plausible.sort(key=lambda c: c.phot_g_mean_mag)
    winner = plausible[0]

    if len(plausible) == 1:
        # Candidates fainter than the archive's ceiling (or with no G) don't
        # count against the winner, even much closer ones: they couldn't have
        # been this spectrograph's target. Before 2026-12-10 they did, and
        # on the full Gaia DR4 all_source pool -- which keeps faint/spurious
        # detections near bright stars that DR3's catalogue had filtered out
        # -- that blocked ~68% of the starred fallback holdings that came out
        # 'lost' (median blocker G 20.8, 5.3 mag fainter than the real star).
        # See module docstring point 5 for the trade-off (transients).
        return winner, "sole plausible candidate within radius"

    runner_up = plausible[1]
    gap = runner_up.phot_g_mean_mag - winner.phot_g_mean_mag
    if gap < MAG_CONTRAST_THRESHOLD_MAG:
        return None, f"brightest candidate only {gap:.1f} mag ahead of runner-up (< {MAG_CONTRAST_THRESHOLD_MAG} mag)"

    closer_but_fainter = [
        c for c in plausible[1:]
        if c.separation_arcsec < winner.separation_arcsec / PROXIMITY_OVERRIDE_RATIO
    ]
    if closer_but_fainter:
        return None, "a fainter candidate sits much closer than the brightness winner -- ambiguous, not confident"

    return winner, f"brightness winner by {gap:.1f} mag over runner-up"


def _load_tracked_candidates(conn: psycopg.Connection, target_ra: list[float], target_dec: list[float], radius_deg: float) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT s.star_id, s.gaia_source_id, s.source_catalog, s.ra, s.dec,
                   s.ref_epoch, s.pmra, s.pmdec, s.phot_g_mean_mag, s.gaia_dr4_source_id
            FROM stars s, unnest(%(target_ra)s::float8[], %(target_dec)s::float8[]) AS t(ra, dec)
            WHERE q3c_join(t.ra, t.dec, s.ra, s.dec, %(radius_deg)s)
            """,
            {"target_ra": target_ra, "target_dec": target_dec, "radius_deg": radius_deg},
        )
        return cur.fetchall()


def _gaia_healpix_pool(pixels: list[int], release: str = "dr3") -> list[tuple]:
    """Every Gaia source in the given set of HEALPix pixels, via a plain
    source_id range scan (see module docstring) against the local
    gaia_source_lite_mirror table -- raw 2016.0-epoch astrometry, not yet
    propagated to any particular observation epoch.

    Opens its own short-lived connection rather than sharing the caller's:
    this runs concurrently across up to GAIA_FETCH_CONCURRENCY worker
    threads (see run_shitty_positional_match), and a single psycopg
    connection isn't safe to use from more than one thread at a time.
    """
    ranges_clause = " OR ".join(
        f"source_id BETWEEN {lo} AND {hi}"
        for lo, hi in (_healpix_source_id_range(p) for p in pixels)
    )
    if release == "dr4":
        query = GAIA_DR4_MIRROR_QUERY.format(ranges_clause=ranges_clause, pool_filter=_dr4_pool_filter())
    else:
        query = GAIA_SOURCE_LITE_MIRROR_QUERY.format(ranges_clause=ranges_clause)
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            # (source_id, ra, dec, pmra, pmdec, mag, ref_epoch): DR3's epoch is
            # the fixed GAIA_DR3_REF_EPOCH, DR4's is per source.
            return [
                (int(row[0]), float(row[1]), float(row[2]), clean_float(row[3]), clean_float(row[4]),
                 clean_float(row[5]), float(row[6]) if release == "dr4" else matcher.GAIA_DR3_REF_EPOCH)
                for row in cur.fetchall()
            ]


def _search_around(targets: SkyCoord, propagated: SkyCoord, ids: list, radius_arcsec: float) -> dict[int, list[tuple]]:
    """target-local-index -> [(candidate_id, separation_arcsec), ...] --
    vectorized KD-tree cross-match (astropy's search_around_sky), same
    pattern matcher.match_records already uses for its own candidate pool.
    search_around_sky's first return value indexes its *argument*
    (propagated), the second indexes self (targets) -- the reverse of what
    the field names suggest. Verified empirically (see matcher.py's own note).
    """
    idx_cat, idx_target, sep2d, _ = targets.search_around_sky(propagated, radius_arcsec * u.arcsec)
    out: dict[int, list[tuple]] = defaultdict(list)
    for cat_i, target_i, sep in zip(idx_cat, idx_target, sep2d):
        out[int(target_i)].append((ids[cat_i], sep.arcsec))
    return out


def _process_cell(conn: psycopg.Connection, cell: int, cell_entries: list[tuple[str, RawObservation]], pool: list[tuple],
                  release: str = "dr3", dr4_lookup=None, propose: list | None = None,
                  recorded: dict[int, RawObservation] | None = None) -> dict:
    """The local (DB + matching) work for one already-fetched HEALPix cell --
    split out from the Gaia fetch (_gaia_healpix_pool) so the fetch
    (network-bound, minutes) and this (DB + vectorized matching, fast) can be
    pipelined across cells instead of the whole run waiting on one fetch at a
    time -- see GAIA_FETCH_CONCURRENCY and run_shitty_positional_match.

    recorded: id(record) -> the record as the archive has it, for records
    whose position was corrected; that is what gets written back.
    """
    recorded = recorded or {}
    counts = {"shitty_matched": 0, "no_confident_candidate": 0}
    cell_records = [r for _, r in cell_entries]
    obs_jyears = [matcher._to_jyear(r.obs_date) for r in cell_records]

    # Same reasoning as matcher.py's positional_easy_match (matcher.py:456-457):
    # a tracked star's stored position (at its own ref_epoch) can have drifted
    # up to MAX_PM_ARCSEC_PER_YEAR per year by the time of an old record's
    # observation epoch, so a flat SHITTY_MATCH_RADIUS_ARCSEC query against
    # that stored position can miss a true candidate outright -- the
    # PM-propagation done further down only ever narrows the pool this query
    # already returned, it can't recover a candidate the query itself
    # dropped. Padded once per cell, using the widest epoch gap among the
    # cell's own records, rather than per epoch bucket, to keep this at one
    # query per cell instead of one per distinct epoch.
    max_years = max(max(abs(jyear - e) for e in REF_EPOCH_RANGE) for jyear in obs_jyears)
    tracked_radius_deg = (SHITTY_MATCH_RADIUS_ARCSEC + matcher.MAX_PM_ARCSEC_PER_YEAR * max_years) / 3600.0

    tracked_rows = _load_tracked_candidates(
        conn, [r.ra for r in cell_records], [r.dec for r in cell_records], tracked_radius_deg,
    )
    star_positions = {row[0]: row for row in tracked_rows}  # star_id -> full row

    live_astrometry = {
        row[0]: (row[1], row[2], row[6] if len(row) > 6 else matcher.GAIA_DR3_REF_EPOCH, row[3], row[4], row[5])
        for row in pool
    }

    # Grouped by observation epoch, same reasoning as matcher.match_records:
    # a cell's records can span an archive's whole backlog (years to
    # decades), and propagating every candidate to only one record's epoch
    # while reusing that for every other record would silently misplace any
    # fast-mover proportional to how far its actual epoch is from the one
    # used. Bucketed to the nearest EPOCH_BUCKET_YEARS rather than each
    # record's own exact date -- see EPOCH_BUCKET_YEARS/_epoch_bucket for why
    # that's safe (negligible added error even for Barnard's Star) and why
    # it matters (collapses "thousands of near-unique dates in one cell"
    # down to a bounded number of propagate_many_epochs calls).
    by_epoch: dict[float, list[int]] = defaultdict(list)
    for local_i, jyear in enumerate(obs_jyears):
        by_epoch[_epoch_bucket(jyear)].append(local_i)
    epochs = list(by_epoch.keys())

    star_rows = [(row[0], row[3], row[4], row[5], row[6], row[7]) for row in star_positions.values()]
    live_rows = [(gid, row[0], row[1], row[2], row[3], row[4]) for gid, row in live_astrometry.items()]

    # Accumulated across every epoch group and written in one batched round
    # trip at the end (see matcher.upsert_holdings_batch) instead of one
    # _upsert_holding() execute() per record -- a cell can carry tens of
    # thousands of records (e.g. repeat observations of one bright
    # calibration standard), for which the per-record round trips were
    # measured dominating cell wall time far more than the Gaia fetch itself.
    pending_rows: list[tuple] = []

    # See _epoch_chunk_size: shrinks below EPOCH_PROPAGATION_CHUNK_SIZE
    # whenever this cell's own candidate pool is large enough that a full
    # chunk would exceed PROPAGATION_ARRAY_ELEMENT_BUDGET.
    chunk_size = _epoch_chunk_size(max(len(star_rows), len(live_rows)))

    with conn.cursor() as cur:
        # Propagated in chunks of chunk_size distinct epochs per
        # matcher.propagate_many_epochs call, rather than one
        # apply_space_motion call per epoch (each of which builds its own
        # Time/SkyCoord -- measurably expensive per call): a cell with
        # thousands of near-unique observation dates was seen stalling to a
        # near-zero record rate, ~93% CPU, on exactly that per-epoch
        # construction overhead once upsert_holdings_batch removed the
        # earlier per-record DB-write bottleneck. Chunked, rather than one
        # call across every epoch in the cell, to bound the candidates x
        # epochs propagated array's size for a cell that also happens to
        # carry a large candidate pool.
        for chunk_start in range(0, len(epochs), chunk_size):
            epoch_chunk = epochs[chunk_start : chunk_start + chunk_size]

            star_ids, star_ra_chunk, star_dec_chunk = (
                matcher.propagate_many_epochs(star_rows, epoch_chunk) if star_rows else ([], None, None)
            )
            live_ids, live_ra_chunk, live_dec_chunk = (
                matcher.propagate_many_epochs(live_rows, epoch_chunk) if live_rows else ([], None, None)
            )

            for chunk_idx, epoch in enumerate(epoch_chunk):
                local_idxs = by_epoch[epoch]
                epoch_records = [cell_records[i] for i in local_idxs]
                targets = SkyCoord(ra=[r.ra for r in epoch_records] * u.deg, dec=[r.dec for r in epoch_records] * u.deg)

                tracked_hits: dict[int, list[tuple]] = {}
                if star_rows:
                    # Fresh plain SkyCoord from the sliced ndarrays, not
                    # star_ra_chunk/dec_chunk's own broadcast Time carried
                    # over from apply_space_motion -- see
                    # matcher.propagate_many_epochs's docstring for why
                    # slicing that directly crashes search_around_sky.
                    star_propagated = SkyCoord(ra=star_ra_chunk[:, chunk_idx] * u.deg, dec=star_dec_chunk[:, chunk_idx] * u.deg)
                    tracked_hits = _search_around(targets, star_propagated, star_ids, SHITTY_MATCH_RADIUS_ARCSEC)

                live_hits: dict[int, list[tuple]] = {}
                if live_rows:
                    live_propagated = SkyCoord(ra=live_ra_chunk[:, chunk_idx] * u.deg, dec=live_dec_chunk[:, chunk_idx] * u.deg)
                    live_hits = _search_around(targets, live_propagated, live_ids, SHITTY_MATCH_RADIUS_ARCSEC)

                for pos, local_i in enumerate(local_idxs):
                    archive_code, r = cell_entries[local_i]

                    by_gaia_id: dict[int, Candidate] = {}
                    tracked_untagged = []
                    for star_id, sep in tracked_hits.get(pos, []):
                        row = star_positions[star_id]
                        gaia_source_id, source_catalog, phot_g_mean_mag = row[1], row[2], row[8]
                        dr4_id = row[9] if len(row) > 9 else None
                        if release == "dr4" and source_catalog == "gaia" and dr4_id is None:
                            # The DR4 match is made from DR4 sources only: a
                            # Gaia star with no DR4 id is DR3 data, and next to
                            # its own DR4 source (in the pool, untracked) it
                            # would be the same object twice -- a 0-mag tie,
                            # i.e. 'lost' (observed 2026-12-11 for bright stars
                            # ESA's dr3_neighbourhood gave no probable match).
                            # DR3 only validates the result afterwards
                            # (register_dr4_sources, rematch_dr4 report).
                            # BSC5 stars aren't Gaia data and stay candidates.
                            continue
                        cand = Candidate(
                            star_id=star_id,
                            gaia_source_id=gaia_source_id,
                            source_catalog=source_catalog,
                            separation_arcsec=sep,
                            phot_g_mean_mag=phot_g_mean_mag,
                            gaia_dr4_source_id=dr4_id,
                        )
                        # Keyed by the pool's release, so a pool source that is
                        # an already-tracked star collapses into that star.
                        pool_key = dr4_id if release == "dr4" else gaia_source_id
                        if pool_key is not None:
                            by_gaia_id[pool_key] = cand
                        else:
                            tracked_untagged.append(cand)

                    # PM-propagated the same way as tracked stars above -- only
                    # 60"-precise once propagated to this record's own epoch,
                    # not trusted just for having appeared in the raw cell pool.
                    for gaia_source_id, sep in live_hits.get(pos, []):
                        if gaia_source_id in by_gaia_id:
                            continue  # already tracked -- richer record wins
                        _ra, _dec, _ref_epoch, _pmra, _pmdec, phot_g_mean_mag = live_astrometry[gaia_source_id]
                        by_gaia_id[gaia_source_id] = Candidate(
                            star_id=None,
                            gaia_source_id=None if release == "dr4" else gaia_source_id,
                            source_catalog="gaia_untracked",
                            separation_arcsec=sep,
                            phot_g_mean_mag=phot_g_mean_mag,
                            gaia_dr4_source_id=gaia_source_id if release == "dr4" else None,
                        )

                    candidates = tracked_untagged + list(by_gaia_id.values())
                    winner, reason = pick_best_candidate(archive_code, candidates)

                    if propose is not None:
                        # Propose mode (scripts.shitty_positional_match
                        # --propose-starred): record the decision, register
                        # nothing, write no holding.
                        propose.append((
                            archive_code, r.archive_obs_id,
                            winner.star_id if winner else None,
                            winner.gaia_dr4_source_id if winner and winner.star_id is None else None,
                            float(winner.separation_arcsec) if winner else None,
                        ))
                        counts["shitty_matched" if winner else "no_confident_candidate"] += 1
                        continue

                    if winner is None:
                        pending_rows.append(matcher.upsert_holding_row(archive_code, recorded.get(id(r), r), None, "shitty_positional_match", "needs_review", None))
                        counts["no_confident_candidate"] += 1
                        # DEBUG, not INFO: this fires once per unmatched record
                        # (millions, mostly eso_raw calibration/engineering frames)
                        # and grew monthly_reconcile.log to 1.4GB. The per-cell
                        # summary line's no_confident_candidate count carries the
                        # same information at a readable volume.
                        logger.debug("%s: no confident shitty_positional_match candidate for %s (%s)", archive_code, r.archive_obs_id, reason)
                        continue

                    star_id = winner.star_id
                    if star_id is None:
                        # A live-Gaia-only hit -- register it the same way
                        # ingest.add_star.discover_stars does, so future syncs
                        # (and future runs of this fallback) see it as tracked too.
                        # offline=True deliberately: this run already fetched the
                        # cell's Gaia pool from the local gaia_source_lite_mirror
                        # (see _gaia_healpix_pool), so paying for a live TAP+ round
                        # trip here just to register one star is a needless
                        # per-record network dependency in the middle of an
                        # otherwise-local matching loop -- observed live (2026-09-15)
                        # repeatedly stalling a --skipped-only resume for minutes at
                        # a time on TAP+ retries/backoff, one star at a time. The
                        # mirror only carries source_id/ra/dec/pmra/pmdec/
                        # phot_g_mean_mag, so a star added this way lands with
                        # parallax/phot_bp_mean_mag/phot_rp_mean_mag/has_gaia_rvs/
                        # has_xp_continuous left NULL/False -- same gap as the old
                        # gaia_degraded fallback used to leave, just unconditional
                        # now instead of only-on-TAP-failure. scripts.
                        # backfill_gaia_astrometry (run weekly via scripts/
                        # weekly_sync_export.sh) fills those in afterward from a
                        # live Gaia query, batched across every pending star at
                        # once rather than one-by-one here.
                        if release == "dr4":
                            # A DR4 source: an existing star if it's the DR4
                            # counterpart of one, else registered through its
                            # DR3 counterpart, else as a DR4-only star -- see
                            # ingest/dr4.py.
                            star_id = register_dr4_sources(conn, [winner.gaia_dr4_source_id], dr4_lookup).get(
                                winner.gaia_dr4_source_id
                            )
                            if star_id is None:
                                pending_rows.append(matcher.upsert_holding_row(
                                    archive_code, recorded.get(id(r), r), None, "shitty_positional_match",
                                    "needs_review", None))
                                counts["no_confident_candidate"] += 1
                                continue
                        else:
                            add_stars_batch(conn, [winner.gaia_source_id], offline=True)
                            with conn.cursor() as lookup_cur:
                                lookup_cur.execute("SELECT star_id FROM stars WHERE gaia_source_id = %s", (winner.gaia_source_id,))
                                star_id = lookup_cur.fetchone()[0]

                    pending_rows.append(matcher.upsert_holding_row(archive_code, recorded.get(id(r), r), star_id, "shitty_positional_match", "needs_review", float(winner.separation_arcsec)))
                    counts["shitty_matched"] += 1
                    logger.info("%s: shitty_positional_match %s -> star_id %d (%s)", archive_code, r.archive_obs_id, star_id, reason)

        if propose is None:
            matcher.upsert_holdings_batch(cur, pending_rows)
    conn.commit()
    logger.info("healpix cell %d: %d records processed -> %s", cell, len(cell_records), counts)
    return counts


def run_shitty_positional_match(conn: psycopg.Connection, records_by_archive: dict[str, list[RawObservation]],
                                propose: list | None = None) -> dict:
    """Entry point -- operates only on records that already carry a raw
    position (ra/dec/obs_date); a record with no position at all isn't in
    scope for this fallback. Always writes match_status='needs_review', never
    'matched' -- see module docstring.

    Takes every requested archive's records at once (not one archive/chunk
    at a time -- see module docstring) and buckets them by HEALPix cell:
    the unit of Gaia work is now "one cell's source pool," shared by however
    many archives happen to have pending records in that patch of sky.
    Commits once per cell, so a crash mid-run loses at most one cell's worth
    of (re-runnable) work.

    Fetches (the network-bound part, minutes per cell) are pipelined up to
    GAIA_FETCH_CONCURRENCY at a time; the DB + matching work for a completed
    cell (_process_cell, fast) runs on this thread while further fetches
    continue in the background. See GAIA_FETCH_CONCURRENCY's own comment for
    why 2, not more.
    """
    counts = {"shitty_matched": 0, "no_confident_candidate": 0}

    offsets = pointing_offsets.load(conn)
    entries: list[tuple[str, RawObservation]] = []
    recorded: dict[int, RawObservation] = {}
    n_held = 0
    for archive_code, records in records_by_archive.items():
        for r in records:
            if r.ra is None or r.dec is None or r.obs_date is None or not -90.0 <= r.dec <= 90.0:
                continue
            corrected = offsets.corrected(archive_code, r.instrument, r.obs_date, r.ra, r.dec)
            if corrected is not None:
                original, r = r, replace(r, ra=corrected[0], dec=corrected[1])
                recorded[id(r)] = original
            elif offsets.on_hold(archive_code, r.instrument, r.obs_date):
                n_held += 1  # left as it is, for a later run
                continue
            entries.append((archive_code, r))
    if recorded or n_held:
        logger.info("positional fallback: %d positions corrected for pointing offset, %d records held back "
                    "(no usable offset yet)", len(recorded), n_held)
    if not entries:
        return counts

    release = gaia_release_for_fallback(conn)
    dr4_lookup = Dr3CounterpartLookup() if release == "dr4" else None
    logger.info("positional fallback: Gaia %s candidate pool", release.upper())

    by_cell: dict[int, list[int]] = defaultdict(list)
    for i, (_, r) in enumerate(entries):
        by_cell[_healpix_cell(r.ra, r.dec)].append(i)

    cells = list(by_cell.items())

    with ThreadPoolExecutor(max_workers=GAIA_FETCH_CONCURRENCY) as executor:
        cell_iter = iter(cells)
        in_flight: dict[Future, tuple[int, list[int]]] = {}

        def submit_next() -> None:
            item = next(cell_iter, None)
            if item is None:
                return
            cell, idxs = item
            pixels = _healpix_cell_and_ring(cell)
            fut = (executor.submit(_gaia_healpix_pool, pixels, "dr4") if release == "dr4"
                   else executor.submit(_gaia_healpix_pool, pixels))
            in_flight[fut] = (cell, idxs)

        for _ in range(GAIA_FETCH_CONCURRENCY):
            submit_next()

        while in_flight:
            done, _ = wait(list(in_flight.keys()), return_when=FIRST_COMPLETED)
            for fut in done:
                cell, idxs = in_flight.pop(fut)
                pool = fut.result()
                submit_next()  # keep the pipeline full as soon as a slot frees up

                cell_entries = [entries[i] for i in idxs]
                cell_counts = _process_cell(conn, cell, cell_entries, pool, release, dr4_lookup, propose, recorded)
                for key, value in cell_counts.items():
                    counts[key] = counts.get(key, 0) + value

    return counts
