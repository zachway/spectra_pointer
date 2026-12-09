"""One-off / re-runnable: run sync.positional_fallback.run_shitty_positional_match
against every currently skipped/needs_review holding that carries a raw
position (ra/dec) but wasn't a positional_easy_match candidate at all --
matcher.py's own 1" search found nothing at any of them.

Deliberately separate from scripts.reprocess_against_new_stars: that script
replays matcher.py's existing, confident match paths against newly-added
stars; this one runs a distinct, intentionally-lower-confidence fallback
(sync/positional_fallback.py) that always lands results in needs_review, so
it's meant to be reviewed by a human afterward, not trusted as a source of
truth the way a normal reprocess run is. Re-running is safe (already
needs_review rows just get re-evaluated), but there's no reason to run a
*full* pass (skipped_only=False, the default) on a tight schedule -- unlike
scripts.reprocess_against_new_stars, nothing about *this* fallback's inputs
changes between full-pass runs except newly-tracked stars and whatever Gaia
itself updates, and a full pass over the whole multi-million-row backlog
takes on the order of days even with sync/positional_fallback.py's
per-cell-batching and epoch-bucketing optimizations.

skipped_only=True (--skipped-only) instead re-processes only match_status=
'skipped' rows, never 'needs_review' ones -- this fallback always moves a
row's status to 'needs_review' once it's touched it at all (win or lose, see
_process_cell), so 'skipped' unambiguously means "never yet attempted by
this fallback", not merely "still unmatched". That set only grows by
whatever a regular sync run's own tight-radius match just gave up on, so
it's naturally small and cheap -- safe to run on every sync.reconcile pass
(see reconcile_shitty_positional_match there), unlike a full pass. The
tradeoff: skipped_only=True alone will never revisit a 'needs_review' row
that would now match thanks to a star some *other* archive tracked since --
only an occasional full pass (still meant to be run manually/rarely, not on
this module's own schedule) catches that drift.

Candidates are paged by HEALPix cell (see _page_candidates_by_cell) instead
of all being loaded as full RawObservation records up front. Loading the
whole ~13.1M-record backlog's full columns (archive_url/instrument/obs_date/
program_id/raw_target_name, several of them text) measured at ~15.9GB
resident, and on 2026-08-20, combined with GAIA_FETCH_CONCURRENCY=5's extra
in-flight Gaia result memory, that OOM-killed the whole morgan host (twice,
confirmed via dmesg -- not just our process; nfsd and systemd-journal also
hit their own oom-killer paths). Paging keeps only a lightweight (archive_
code, archive_obs_id, ra, dec) index of the full backlog resident for the
whole run (~2GB, not ~16GB), and only re-fetches full columns for one page's
worth of candidates at a time. Pages are built by whole HEALPix cell, never
splitting one across pages, so run_shitty_positional_match's cross-archive
cell-sharing still works fully within each page -- the only real cost is a
cell that would have been queried once now occasionally getting queried
again in a later page if a different archive's candidates in the same cell
land on the far side of a page boundary.

Usage:
    DATABASE_URL=postgresql:///spectra_local python3 -m scripts.shitty_positional_match
    DATABASE_URL=postgresql:///spectra_local python3 -m scripts.shitty_positional_match --only eso lick
"""

from __future__ import annotations

import argparse
import logging
import os
from collections import defaultdict

import psycopg

from scripts.reprocess_against_new_stars import _rows_to_records_by_archive
from sync.positional_fallback import CEILING_PENDING_ARCHIVES, _healpix_cell, run_shitty_positional_match

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# Max candidates per page. At ~1.2KB/candidate (measured: ~15.9GB / 13.1M
# full-column records), 1M candidates is ~1.2GB of RawObservation data per
# page -- comfortably bounded even stacked against several concurrent Gaia
# HEALPix-pool fetches (see GAIA_FETCH_CONCURRENCY), unlike loading the
# entire backlog's full columns at once.
CANDIDATE_PAGE_SIZE = 1_000_000

def _candidate_where(skipped_only: bool, no_star_only: bool = False, propose_starred: bool = False) -> str:
    """See module docstring for skipped_only's meaning: 'skipped' alone
    (never yet touched by this fallback) for a cheap incremental pass, or
    'skipped' plus 'needs_review' (also re-check what this fallback already
    tried before) for the full, multi-day backlog pass.

    Mirrors run_shitty_positional_match's own entry filter (obs_date not
    null, raw_dec in [-90, 90]) at the SQL level. Without this, rows that
    fail that filter still get HEALPix-indexed and their full columns
    loaded here, only to be silently dropped inside run_shitty_positional_
    match with no logging or counter -- for skipped_only=True in particular
    (wired into sync.reconcile on every pass), any such row never leaves
    'skipped' status, so it gets re-indexed and re-dropped, invisibly,
    forever. Verified against prod on 2026-09-09: 13,679 rows with obs_date
    IS NULL and 4,297 with raw_dec outside [-90, 90] among the ~13.1M
    candidates otherwise matching this WHERE."""
    if propose_starred:
        # --propose-starred: this fallback's own matches that have a star,
        # not yet re-checked against DR4 (resumable via dr4_rematch).
        return (
            "match_method = 'shitty_positional_match' AND star_id IS NOT NULL "
            "AND raw_ra IS NOT NULL AND raw_dec IS NOT NULL AND obs_date IS NOT NULL AND raw_dec BETWEEN -90 AND 90 "
            "AND NOT EXISTS (SELECT 1 FROM dr4_rematch d WHERE d.holding_id = spectroscopy_holdings.id "
            "AND d.population = 'shitty')"
        )
    match_statuses = "('skipped')" if skipped_only else "('skipped', 'needs_review')"
    where = (
        f"match_status IN {match_statuses} AND raw_ra IS NOT NULL AND raw_dec IS NOT NULL "
        "AND obs_date IS NOT NULL AND raw_dec BETWEEN -90 AND 90"
    )
    if no_star_only:
        # The Gaia DR4 re-run (docs/gaia_dr4_migration.md): only holdings with
        # no star, so nothing already matched is overwritten, and never one
        # with triage votes -- those are for the triage quorum to decide.
        where += (
            " AND star_id IS NULL AND NOT EXISTS (SELECT 1 FROM skip_classifications c "
            "WHERE c.archive_code = spectroscopy_holdings.archive_code "
            "AND c.archive_obs_id = spectroscopy_holdings.archive_obs_id)"
        )
    return where


def _index_candidates_by_cell(
    conn: psycopg.Connection, only_archives: list[str] | None, skipped_only: bool = False, no_star_only: bool = False,
    propose_starred: bool = False,
) -> dict[int, list[tuple[str, str]]]:
    """Lightweight (archive_code, archive_obs_id, ra, dec) pass over the
    whole backlog, immediately reduced to just (archive_code, archive_obs_id)
    keys grouped by HEALPix cell -- never materializes a plain list of every
    candidate's full row, only this per-cell index, which is what decides
    page boundaries."""
    query = f"SELECT archive_code, archive_obs_id, raw_ra, raw_dec FROM spectroscopy_holdings WHERE {_candidate_where(skipped_only, no_star_only, propose_starred)}"
    params: tuple = ()
    if only_archives:
        query += " AND archive_code = ANY(%s)"
        params = (only_archives,)
    elif CEILING_PENDING_ARCHIVES:
        # Unscoped: skip archives still waiting on a measured faintness
        # ceiling (see CEILING_PENDING_ARCHIVES).
        query += " AND archive_code <> ALL(%s)"
        params = (sorted(CEILING_PENDING_ARCHIVES),)

    by_cell: dict[int, list[tuple[str, str]]] = defaultdict(list)
    with conn.cursor() as cur:
        cur.execute(query, params)
        for archive_code, archive_obs_id, ra, dec in cur:
            by_cell[_healpix_cell(ra, dec)].append((archive_code, archive_obs_id))
    return by_cell


def _page_candidates_by_cell(by_cell: dict[int, list[tuple[str, str]]], page_size: int):
    """Yields pages of (archive_code, archive_obs_id) keys, each page made
    up of whole HEALPix cells -- accumulates cells into a page until the
    next one would push it over page_size, except a single cell denser than
    page_size still gets its own (oversized) page rather than being split.
    Pops each cell out of by_cell as it's consumed so the index doesn't
    outlive its usefulness."""
    page: list[tuple[str, str]] = []
    for cell in list(by_cell.keys()):
        keys = by_cell.pop(cell)
        if page and len(page) + len(keys) > page_size:
            yield page
            page = []
        page.extend(keys)
    if page:
        yield page


def _load_candidate_page(conn: psycopg.Connection, page_keys: list[tuple[str, str]], skipped_only: bool = False,
                         no_star_only: bool = False, propose_starred: bool = False) -> dict:
    by_archive_ids: dict[str, list[str]] = defaultdict(list)
    for archive_code, archive_obs_id in page_keys:
        by_archive_ids[archive_code].append(archive_obs_id)

    query = f"""
        SELECT archive_code, archive_obs_id, archive_url, instrument, obs_date, program_id,
               raw_target_name, raw_ra, raw_dec
        FROM spectroscopy_holdings
        WHERE archive_code = %s AND archive_obs_id = ANY(%s) AND {_candidate_where(skipped_only, no_star_only, propose_starred)}
    """
    rows: list[tuple] = []
    with conn.cursor() as cur:
        for archive_code, archive_obs_ids in by_archive_ids.items():
            cur.execute(query, (archive_code, archive_obs_ids))
            rows.extend(cur.fetchall())
    return _rows_to_records_by_archive(rows)


PROPOSE_PAGE_SIZE = 50_000

PROPOSAL_SQL = """
INSERT INTO dr4_rematch (holding_id, population, outcome, old_star_id, new_star_id, new_dr4_source_id, sep_arcsec)
SELECT h.id, 'shitty',
       CASE WHEN %(star)s::bigint IS NULL AND %(dr4)s::bigint IS NULL THEN 'lost'
            WHEN %(star)s::bigint = h.star_id THEN 'same'
            ELSE 'changed' END,
       h.star_id, %(star)s::bigint, %(dr4)s::bigint, %(sep)s
FROM spectroscopy_holdings h
WHERE h.archive_code = %(archive)s AND h.archive_obs_id = %(obs)s
ON CONFLICT (holding_id, population) DO UPDATE SET
    outcome = EXCLUDED.outcome, old_star_id = EXCLUDED.old_star_id, new_star_id = EXCLUDED.new_star_id,
    new_dr4_source_id = EXCLUDED.new_dr4_source_id, sep_arcsec = EXCLUDED.sep_arcsec,
    checked_at = now(), applied_at = NULL
"""


def _write_proposals(conn: psycopg.Connection, proposals: list[tuple], lookup) -> None:
    """Store --propose-starred decisions in dr4_rematch. An untracked DR4
    winner that is the DR4 counterpart of a tracked DR3 star (ESA's
    dr3_neighbourhood, read-only) is proposed as that star."""
    untracked = sorted({p[3] for p in proposals if p[2] is None and p[3] is not None})
    star_by_dr4: dict[int, int] = {}
    if untracked:
        counterparts = lookup.dr3_counterparts(untracked)
        dr3_ids = sorted({d for ids in counterparts.values() for d in ids})
        with conn.cursor() as cur:
            cur.execute("SELECT gaia_source_id, star_id FROM stars WHERE gaia_source_id = ANY(%s)", (dr3_ids,))
            star_by_dr3 = dict(cur.fetchall())
        for dr4_id, ids in counterparts.items():
            for d in ids:
                if d in star_by_dr3:
                    star_by_dr4[dr4_id] = star_by_dr3[d]
                    break
    rows = []
    for archive, obs, star_id, dr4_id, sep in proposals:
        if star_id is None and dr4_id in star_by_dr4:
            star_id, dr4_id = star_by_dr4[dr4_id], None
        rows.append({"archive": archive, "obs": obs, "star": star_id, "dr4": dr4_id, "sep": sep})
    with conn.cursor() as cur:
        cur.executemany(PROPOSAL_SQL, rows)
    conn.commit()


def run(conn: psycopg.Connection, only_archives: list[str] | None = None, skipped_only: bool = False,
        no_star_only: bool = False, propose_starred: bool = False) -> dict:
    lookup = None
    if propose_starred:
        from ingest.dr4 import Dr3CounterpartLookup
        from sync.positional_fallback import gaia_release_for_fallback

        if gaia_release_for_fallback(conn) != "dr4":
            raise SystemExit("--propose-starred re-checks against DR4: the DR4 mirror isn't complete")
        lookup = Dr3CounterpartLookup()
    by_cell = _index_candidates_by_cell(conn, only_archives, skipped_only=skipped_only, no_star_only=no_star_only,
                                        propose_starred=propose_starred)
    total_candidates = sum(len(keys) for keys in by_cell.values())
    logger.info(
        "shitty_positional_match: %d candidates across %d HEALPix cells, paging by %d (skipped_only=%s)",
        total_candidates,
        len(by_cell),
        CANDIDATE_PAGE_SIZE,
        skipped_only,
    )

    totals: dict[str, int] = {}
    page_size = PROPOSE_PAGE_SIZE if propose_starred else CANDIDATE_PAGE_SIZE
    for page_num, page_keys in enumerate(_page_candidates_by_cell(by_cell, page_size), start=1):
        by_archive = _load_candidate_page(conn, page_keys, skipped_only=skipped_only, no_star_only=no_star_only,
                                          propose_starred=propose_starred)
        logger.info("shitty_positional_match: page %d, %d candidates across %d archives", page_num, len(page_keys), len(by_archive))
        if propose_starred:
            proposals: list = []
            page_totals = run_shitty_positional_match(conn, by_archive, propose=proposals)
            _write_proposals(conn, proposals, lookup)
        else:
            page_totals = run_shitty_positional_match(conn, by_archive)
        for key, value in page_totals.items():
            totals[key] = totals.get(key, 0) + value

    return totals


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--only", nargs="+", metavar="ARCHIVE_CODE", help="restrict to these archive_codes")
    parser.add_argument(
        "--skipped-only",
        action="store_true",
        help="only match_status='skipped' rows (never yet attempted by this fallback), not 'needs_review' ones "
        "too -- a cheap incremental pass instead of the full multi-day backlog scan (see module docstring). "
        "This is what sync.reconcile runs on every pass; pass this directly for a manual one-off incremental run.",
    )
    parser.add_argument(
        "--no-star-only",
        action="store_true",
        help="only holdings with no star (skipped or needs_review) and no triage votes -- the Gaia DR4 re-run "
        "(see docs/gaia_dr4_migration.md); nothing already attached to a star is touched.",
    )
    parser.add_argument(
        "--propose-starred",
        action="store_true",
        help="re-check this fallback's matches that have a star against the DR4 pool, writing the decision to "
        "dr4_rematch (population 'shitty': same/changed/lost) instead of changing the holding or registering stars",
    )
    args = parser.parse_args()

    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        totals = run(conn, only_archives=args.only, skipped_only=args.skipped_only, no_star_only=args.no_star_only,
                     propose_starred=args.propose_starred)
    logger.info("done: %s", totals)


if __name__ == "__main__":
    main()
