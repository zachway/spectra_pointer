# Gaia DR4 migration

Gaia DR4 was released on 2026-12-02. This page records how The Spectra
Pointer added DR4 source_ids, what was run against production that day, and
how to inspect, redo or undo it.

**Status:** step 1 is done (every tracked star with a DR3 source_id has a DR4
source_id or a recorded reason why not; source_id searches can say which
release they mean). Step 2 (re-matching holdings against DR4 positions) is
not started.

## The model in one paragraph

`stars.star_id` is the identity every holding points at, and it doesn't
change. The DR3 `stars.gaia_source_id` doesn't change either, and is still
what all matching (sync, positional fallback, triage) uses. DR4 is added
*alongside* it: `stars.gaia_dr4_source_id` plus how it was chosen. Nothing in
`spectroscopy_holdings` was touched. A Gaia DR3 id and a DR4 id can be the
same number for **different** sources, so the two are never mixed: searches
carry an explicit DR3/DR4 choice.

## Step 1: DR3 → DR4 ids from ESA's cross-release table

ESA publishes `gaiadr4.dr3_neighbourhood`: for each E/DR3 source, its nearby
DR4 sources with a proper-motion-corrected separation, a G magnitude
difference, and ESA's own `probable_match` flag. We take the DR4 id from it
(our own positional check of it is step 2).

### Data source

| Where | What |
|---|---|
| `https://users.flatironinstitute.org/~gaia/dr4/Cross_match/Dr3Neighbourhood/` | Flatiron Institute's DR4 mirror (a Gaia Partner Data Center). 1,788 VOParquet files (~12 MB each, ~21 GB) under `data/region=*/sector_*/`, listed with MD5s in `_MD5SUM.txt`. Directories return 403, but files are readable over HTTP. **What we used.** |
| Gaia archive TAP, `gaiadr4.dr3_neighbourhood` | Same table (2,448,832,159 rows). Anonymous users share one 50-job queue, which was full on release day (HTTP 429). Logged in, ~400 s per 200k-id upload chunk, and the run died on chunk 2 with an HTTP 500 from the archive. Only chunk 1 came from here. |
| ESA CDN `https://cdn.gea.esac.esa.int/Gaia/gdr4/` | Still empty on release day. ESA serves the six epoch products only by SFTP on request. |

Columns: `source_id` (DR4), `dr3_source_id`, `angular_distance` (**mas** —
the TAP metadata gives no unit, the Parquet VO footer says mas),
`magnitude_difference` (mag), `proper_motion_propagation`, `probable_match`.

Other DR4 facts worth knowing for step 2: reference epoch J2017.5 (DR3 was
J2016.0); `gaiadr4.gaia_source` is only the 2.0B "high-quality" subset, the
full ~2.8B set is in the `all_source_*` tables (`in_gaia_source` flag);
`has_rvs`/`has_xp` moved to `all_source_flags`, GSP-Phot to `ap_xp`;
`bright_source_astrometry` covers 49 of the 51 brightest stars. The Flatiron
mirror has `GaiaSource/` (2,812 files) too.

### Schema (migration `db/migrations/0018_gaia_dr4_mapping.sql`)

On `stars`:

| Column | Meaning |
|---|---|
| `gaia_dr4_source_id` | The DR4 id (unique where not NULL). |
| `dr4_match_status` | `matched`, `split`, `merged`, `no_probable_match`, `no_counterpart` (below). |
| `dr4_angular_distance`, `dr4_magnitude_difference` | ESA's values for the chosen pair (mas, mag). |
| `dr4_n_probable` | Number of `probable_match` neighbours. |
| `dr4_merged_into_star_id` | For `merged`: the star that holds the DR4 id. |
| `dr4_checked_at` | When assigned. NULL = not done yet. |

Plus `gaia_dr3_dr4_neighbourhood` (the neighbourhood rows for our DR3 ids
only) and `gaia_dr3_dr4_neighbourhood_load_log` (one row per loaded file,
keyed by its path, or per TAP chunk, `tap:<first>-<last>`).

### How a DR4 id is chosen (`scripts/assign_gaia_dr4_ids.py`)

For each star with a DR3 id, among its neighbourhood rows with
`probable_match`:

- best = smallest |ΔG|, then smallest separation (for a DR3 blend that DR4
  splits, the component closest in brightness is the primary);
- one probable row → `matched`; several → `split` (best assigned, the rest
  are left for step 2);
- two of our stars picking the same DR4 source → `merged`: a star that
  already holds it keeps it, otherwise the better match wins;
- rows but none probable → `no_probable_match` (no DR4 id);
- no rows at all → `no_counterpart`, written either by the TAP loader for
  ids it asked about, or by `--complete` once all bulk files are in.

### What was run on production (2026-12-02)

All on morgan, from `/nfs/morgan/users/way/spectra_pointer`; logs are in that
directory.

| Time (ET) | Step | Result |
|---|---|---|
| 08:4x | Migration 0018 applied (with `lock_timeout`, monthly reconcile running) | OK |
| 09:00–09:20 | `load_dr3_neighbourhood --source tap` (log `dr4_neighbourhood_load_20261202.log`) | chunk 1 committed: 212,500 rows for 200,000 ids, 84 marked `no_counterpart`; chunk 2 died (Gaia HTTP 500) |
| 09:50–10:13 | `load_dr3_neighbourhood --source flatiron` (log `dr4_neighbourhood_flatiron_20261202.log`) | all 1,788 files, 18,823,036 more rows, 0 failures (the first 2 files added 0 rows: all already loaded from TAP chunk 1) |
| 10:14–10:44 | `assign_gaia_dr4_ids --complete --dry-run` | counts below, rolled back |
| 11:07–11:36 | `assign_gaia_dr4_ids --complete`, then `VACUUM ANALYZE stars` (log `dr4_assign_20261202.log`) | committed, counts below; VACUUM OK |
| 11:41–12:34 | `export_to_parquet --out-dir ~/public_html/spectra_data` (log `dr4_export_20261202.log`) | exit 0; `star_dr4_index.parquet` 262 MB. Slow (~53 min, usually ~30): the monthly reconcile was running alongside |
| 12:35–12:36 | joy: checkout pulled to `db2018e`, gunicorn restarted (~35 s down) | live-verified below |

Live check (on joy and via `https://astro.gsu.edu/~way/spectra_pointer/`):
the DR3/DR4 option shows on the search and batch forms; DR4
`6407842789022158080` → α Tuc (DR3 `6407842789021567872`, 261 spectra);
`Gaia DR4 5853498713190525696` → Proxima Cen; a DR4 batch CSV maps to the DR3
id. Warm DR4 lookups take 0.3–0.9 s, like DR3; the first one after the
restart took 10 s (cold read of the new index).

After loading: 19,035,536 neighbourhood rows, no duplicate (dr3, dr4) pairs,
17,607,049 of 17,616,656 DR3-tracked stars with at least one row.

Assignment outcome (the committed run; identical to the dry run):

| `dr4_match_status` | Stars |
|---|---|
| matched | 17,508,760 |
| no_probable_match | 98,244 |
| no_counterpart | 9,607 |
| split | 45 |
| merged | 0 |
| not checked | 5 (added by the running reconcile after the run picked its targets) |

About 97% of matched stars have the same number as their DR3 id (e.g.
Proxima Cen, 5853498713190525696, 0.32 mas, ΔG 0.04) — don't rely on that;
it isn't guaranteed.

### Webapp

- `scripts/export_to_parquet.py` writes `star_dr4_index.parquet` (DR4 id →
  DR3 id / HR number, sorted by DR4 id). `stars.parquet` stays sorted by the
  DR3 id, so DR4 lookups go through this small index rather than scanning
  `stars`.
- The star search and batch lookup get a "source_ids are Gaia DR3 / DR4"
  option, shown only when `star_dr4_index` has rows. `Gaia DR3 <id>` /
  `Gaia DR4 <id>` text names its own release; a batch header line naming DR4
  (e.g. `gaia_dr4_source_id`) switches the batch to DR4.
- The star page shows the DR4 id, with a note for `split`, `merged` and
  no-counterpart stars.
- Not DR4-aware yet: `/overlap`, triage submissions (`proposed_gaia_source_id`
  is DR3), SIMBAD links (DR3 ids).

**DR4 is the default release (2026-12-02, later that day).** A bare number
in the star search or batch lookup is read as a Gaia DR4 source_id; if no
tracked star has that DR4 id, it is tried as a DR3 id (then, in the star
search, as an HR number), and the page/status says so ("tracked (as Gaia
DR3 id)"). `dr=dr3` (the selector), `Gaia DR3 <id>`, or a batch header
naming DR3 (`gaia_dr3_source_id`) reads DR3 only; `Gaia DR4 <id>` reads DR4
only, with no fallback. Every link the site generates names its release:
links from `stars` rows (search results, overlap, star and spectrum pages)
use the DR4 id with `dr=dr4` where there is one; links from precomputed
export tables (leaderboard, timeplots, CMD, sky map), which carry only the
DR3 id or HR number, say `dr=dr3`. CSV downloads keep `source_id` as the
DR3 id (for existing users' scripts) and add `gaia_dr4_source_id`.

## Inspecting

```sql
-- outcome counts
SELECT dr4_match_status, count(*) FROM stars WHERE gaia_source_id IS NOT NULL GROUP BY 1;

-- one star's neighbourhood rows
SELECT * FROM gaia_dr3_dr4_neighbourhood WHERE dr3_source_id = 5853498713190525696;

-- which files/chunks are loaded
SELECT chunk_key, row_count, loaded_at FROM gaia_dr3_dr4_neighbourhood_load_log ORDER BY loaded_at;

-- stars with a DR3 id but no DR4 decision yet (e.g. added since the load)
SELECT count(*) FROM stars WHERE gaia_source_id IS NOT NULL AND dr4_checked_at IS NULL;
```

## Fixing things

All commands run on morgan in the checkout, in tmux (they take minutes to
tens of minutes), with `DATABASE_URL` from the login shell.

**Re-run the assignment with changed rules** (after a code change to
`assign_gaia_dr4_ids.py`): `python -m scripts.assign_gaia_dr4_ids --redo
--complete --dry-run`, check the counts, then without `--dry-run`. `--redo`
recomputes every star; ~30 min for 17.6M stars. Then `VACUUM ANALYZE stars`,
export, redeploy.

**Reload the neighbourhood from scratch** (e.g. ESA republishes the table):

```sql
TRUNCATE gaia_dr3_dr4_neighbourhood, gaia_dr3_dr4_neighbourhood_load_log;
UPDATE stars SET gaia_dr4_source_id = NULL, dr4_match_status = NULL, dr4_angular_distance = NULL,
                 dr4_magnitude_difference = NULL, dr4_n_probable = NULL,
                 dr4_merged_into_star_id = NULL, dr4_checked_at = NULL
WHERE dr4_checked_at IS NOT NULL;
```

then `python -m scripts.load_dr3_neighbourhood --source flatiron` (~25 min)
and `python -m scripts.assign_gaia_dr4_ids --complete`.

**Stars added after 2026-12-02** get their DR4 id in the weekly run
(`scripts/weekly_sync_export.sh`, before the export):
`load_dr3_neighbourhood --source flatiron --new-stars`, then
`assign_gaia_dr4_ids`. It picks the stars with a DR3 id, no neighbourhood
rows and no decision; maps each DR3 id to its level-12 HEALPix cell
(`source_id >> 35`) plus the 8 neighbouring cells; downloads only the mirror
files whose `region=` covers those cells (the region names are nested
HEALPix cells: a hex base pixel then base-4 child digits, and the 1,788 of
them tile the sky exactly); and keeps their rows. Stars still without a row
afterwards are marked `no_counterpart` — only if every file loaded; on a
download failure they stay pending until the next week. Load-log keys look
like `new-stars <timestamp> <file path>`. Check the weekly log for
`Gaia DR4 new-star step exited`.

To run it by hand, or if the weekly step is failing, there are two other ways:

- Gaia archive, small: `python -m scripts.load_dr3_neighbourhood --source
  tap` (logs in with `~/.gaia_credentials`, see below; only stars with no
  rows and no decision are sent), then `python -m scripts.assign_gaia_dr4_ids`
  (no `--complete`).
- Flatiron, no archive queries: clear the file entries so they're read
  again (`DELETE FROM gaia_dr3_dr4_neighbourhood_load_log WHERE chunk_key
  LIKE 'data/%';`), `--source flatiron` (re-downloads ~21 GB; pairs already
  loaded are skipped), then `assign_gaia_dr4_ids --complete`.

**Undo DR4 entirely:** the `UPDATE` above (or `ALTER TABLE stars DROP COLUMN
...` for each `dr4_*`/`gaia_dr4_source_id` column, and drop the two tables),
then export. With an empty `star_dr4_index` the webapp hides the DR4 option
and reads every id as DR3.

**Gaia archive login:** `~/.gaia_credentials` on morgan (mode 600) holds
`GAIA_USER='...'` and `GAIA_PASSWORD='...'`; the TAP path reads them from the
environment (`set -a; . ~/.gaia_credentials; set +a`) or prompts. Avoid
logging in from a second session while a TAP load runs — the chunk-2 failure
on release day came right after one did.

## Lessons from release day

- `psycopg` 3: on a non-autocommit connection, any SELECT opens a
  transaction, and a later `conn.transaction()` is then only a savepoint —
  nothing commits until the connection closes. The first TAP run sat
  "idle in transaction" with chunk 1 uncommitted for 6 minutes before this
  was caught (PR #257). Both scripts now connect with `autocommit=True`, and
  `insert_rows` refuses anything else.
- The Flatiron files are partitioned by **DR4** source_id, so one DR3 star's
  neighbours can be spread across files; "has rows" doesn't mean "done"
  while a file load is in progress. The Flatiron mode filters on all
  unchecked stars and skips existing pairs instead.

## Step 2, part 1: DR4 is the default astrometry

Decided 2026-12-02: DR4 replaces DR3 as the astrometry stars are matched
with (the DR3 values are kept), and the DR4 mirror holds the full ~2.8B
`all_source` set, not just the 2.0B `gaia_source` subset.

- **Migration `0019_gaia_dr4_astrometry.sql`:** `stars.astrometry_release`
  (`dr3`/`dr4`/`bsc5`) and `dr3_ra … dr3_phot_rp_mean_mag` (the DR3 values
  of a switched star); `gaia_dr4_source_mirror` (+ load log) and
  `gaia_dr4_star_astrometry` (the mirror rows for our stars).
- **Source:** Flatiron `dr4/All-source/AllSourceAstrometry` (2,817 files)
  and `AllSourcePhotometry` (3,409 files), split into the same 1,788
  `region=` directories with different numbers of files per region.
  `scripts/load_gaia_dr4_mirror.py` reads only the needed columns of both
  per region with DuckDB over HTTP (~4 s for a 2.6M-source region), joins
  them on `source_id`, COPYs the result, copies our stars' rows, and logs
  the region, in one transaction per region. In region 000, 30% of
  sources are in `gaia_source` and 81% have G. **`ref_epoch` varies per
  source** in `all_source` (e.g. 2014.68, 2019.50), so it's stored per row;
  the matcher already propagates from each star's own epoch.
- **`scripts/switch_stars_to_dr4.py`:** for `matched`/`split` stars, copies
  the DR3 values to `dr3_*` and writes DR4 into `ra, dec, ref_epoch, pmra,
  pmdec` (as one set) and `parallax`, G/BP/RP (DR4 where present, else the
  DR3 value). Not switched: stars without a DR4 id, BSC5 stars, and stars
  whose DR4 solution has no proper motion while DR3's does. `--dry-run`,
  `--undo`, and `--new-stars` (weekly, after the DR4 assignment, reading
  the mirror).
- The star page labels the position with its release and epoch.
- Not changed by this: GSP-Phot Teff/logg/[M/H] (still DR3), `has_gaia_rvs`
  / `has_xp_continuous` (still DR3), and the positional fallback (still
  draws candidates from the DR3 mirror until the fallback PR).

### Where things stand (end of 2026-12-02) and what to run next

- The full DR4 mirror load was started at 15:54 in tmux `dr4mirror` on
  morgan (log `dr4_mirror_20261202.log` in the checkout), ~190k rows/s,
  expected to finish ~20:00. Check it ended with
  `EXIT=0` and no `ERROR` lines; if not, re-run the same command
  (`venv/bin/python -m scripts.load_gaia_dr4_mirror`) — it resumes at the
  first region not in `gaia_dr4_source_mirror_load_log` (1,788 regions in
  all).
- **The bulk astrometry switch has NOT been run.** Next, on morgan in the
  checkout, in tmux:

  ```
  venv/bin/python -m scripts.switch_stars_to_dr4 --dry-run   # counts only
  venv/bin/python -m scripts.switch_stars_to_dr4             # the switch
  /nfs/morgan/users/way/miniconda3/envs/pg/bin/psql "$DATABASE_URL" -c "VACUUM ANALYZE stars"
  venv/bin/python -m scripts.export_to_parquet --out-dir ~/public_html/spectra_data
  ```

  then redeploy on joy (pull, restart gunicorn). Expect roughly the 17.5M
  matched/split stars minus the few without DR4 proper motion. Undo:
  `switch_stars_to_dr4 --undo`.
- The weekly cron's `switch_stars_to_dr4 --new-stars` does nothing until
  that bulk switch has been run by hand, and afterwards only switches stars
  newly given a DR4 id — it never makes the bulk switch itself.

## Step 2, part 2: stars that exist only in DR4

Decided 2026-12-02: register a DR4 source as a new star only if it has no DR3
counterpart. `ingest/dr4.py`'s `register_dr4_sources(conn, dr4_ids, lookup)`
is what the DR4 fallback (next part) calls for an untracked winner:

1. a star that already carries the DR4 id is reused;
2. otherwise ESA's `dr3_neighbourhood` is asked for a probable DR3
   counterpart (`Dr3CounterpartLookup`, which reads the Flatiron file holding
   that DR4 id's region and caches files per process). With one, the star is
   the DR3 star: reused if tracked, else registered by DR3 id from the local
   DR3 mirror as before; the DR4 id is attached if the star has none, and
   the weekly `switch_stars_to_dr4 --new-stars` moves it to DR4 astrometry;
3. only without one is a **DR4-only star** created: `gaia_source_id` NULL,
   `gaia_dr4_source_id` set, `astrometry_release = 'dr4'`,
   `dr4_match_status = 'dr4_only'`, astrometry from `gaia_dr4_source_mirror`.

Migration `0021_dr4_only_stars.sql` relaxes the `stars` CHECK (a Gaia star
needs a DR3 or a DR4 id) and adds the `dr4_only` status.

Webapp and export: every precomputed export table that carries
`gaia_source_id` also carries `gaia_dr4_source_id` (sky sample, leaderboard,
diversity, CMD tables, the stats lists, `star_name_index`), and labels fall
back to "Gaia DR4 <id>". Every link the site generates, including the
JavaScript click-throughs on the sky map, CMD and timeplots, now uses the
same release-aware query string (DR4 id where the star has one). The star
page has a DR4-only branch (SIMBAD link by position), and the batch lookup
finds DR4-only stars by DR4 id ("tracked (Gaia DR4 only)"). The webapp reads
`gaia_dr4_source_id` from a precomputed view only if the snapshot has it, so
it works against snapshots exported before this change.

`switch_stars_to_dr4`: `--undo` only touches stars it switched (`dr3_ra`
set), and the weekly `--new-stars` gate looks for a switched star, not just
any `dr4` star -- DR4-only stars are `dr4` from the start.

## Step 2, part 3: the positional fallback on DR4

`sync/positional_fallback.py` (shitty_positional_match) draws its candidate
pool from `gaia_dr4_source_mirror` once that mirror is complete (all 1,788
regions in its load log; `gaia_release_for_fallback`), otherwise from the
DR3 mirror as before, with a warning. `SHITTY_MATCH_GAIA_RELEASE=dr3|dr4`
overrides. With the DR4 pool:

- each pool source is propagated from its own `ref_epoch` (DR4 epochs vary
  per source, ~2014.7–2019.5); the tracked-star query is padded for that
  range;
- a pool source whose DR4 id is an already-tracked star's
  `gaia_dr4_source_id` collapses into that star (one candidate, not two);
- an untracked winner goes through `ingest.dr4.register_dr4_sources`: DR3
  counterpart first (registered by DR3 id, DR4 id attached), DR4-only star
  only if there is none. If it can't be registered, the record stays
  unmatched (`needs_review`, no star).

**Candidate pool = DR4 `gaia_source` only (since 2026-12-10).** The mirror
holds all ~2.8B `all_source` sources, but the fallback draws candidates only
from those with `in_gaia_source` (~2.0B). The first `--propose-starred`
run, on the full set, left 24.7% of starred holdings "lost" (no confident
winner), 92% of them for stars that have a DR4 id: the extra ~800M sources
are mostly faint or spurious detections that become rivals in a 60″
search. On 3,000 of those "lost" holdings, the full pool resolved 0 and the
`gaia_source` pool resolved 2,521 (84%), every one back to its existing
star. `SHITTY_MATCH_DR4_POOL=all` restores the full set.

**Too-faint candidates no longer block the winner (2026-12-10, user
decision).** The fallback's proximity rule used to count every candidate
within 60″, even ones fainter than the archive's faintness ceiling that can
never win; on the DR4 pool those faint detections blocked ~68% of the
"lost" holdings (median blocker G 20.8, 5.3 mag fainter than the real
star). Now only candidates at or brighter than the ceiling count. On one
fixed sample of 1,000 "lost" holdings, with this rule: full pool 46%
resolved; `gaia_source` + any other source with G ≤ 13 75%; `gaia_source`
only 86% (the bright non-`gaia_source` extras are mostly duplicate
detections of the star itself, which create brightness ties). Both changes
apply. Tracked stars are candidates regardless of the pool, and all 17.5M
tracked stars with a DR4 id have `gaia_source` solutions, so the pool
restriction only affects discovering untracked stars. Trade-off: a
transient fainter than the ceiling in quiescence no longer blocks a
brighter star further away.

**The DR4 match uses DR4 data only; DR3 only validates it (2026-12-11, user
decision).** With the DR4 pool, a tracked Gaia star with no DR4 id (the
~108k `no_probable_match` / `no_counterpart` stars) is not a candidate:
its astrometry is DR3, and next to its own DR4 source (in the pool,
untracked) it was the same object twice — a 0.0-mag tie, so "lost". That
was the main cause of the starred re-check's remaining losses: in a sample
of 200 lost holdings, 107 were bright stars (G < 13) with
`no_probable_match`, and for every one of 12 checked, ESA's
`dr3_neighbourhood` has the DR4 source carrying the *same source_id*, 0.1–1″
away and within ~0.02 mag, `in_gaia_source` true, RUWE mostly 1.0–1.5 —
yet `probable_match` false. BSC5 stars (not Gaia data) remain candidates.

DR3 then only validates: an untracked DR4 winner with no probable DR3
counterpart is not registered as a DR4-only star if any of its
`dr3_neighbourhood` rows (probable or not) is a tracked star — that star
may be the same object, and a DR4-only star would track it twice. The
holding stays `needs_review` with no star. `rematch_dr4 report` shows, for
the propose run, how each untracked DR4 winner relates to the old star's
DR3 id (probable / neighbour, not probable / unrelated). Whether those
~98k stars should get a DR4 id is a separate, open decision; if it is
made, it should rest on DR4-side evidence.

## Step 2, part 4: re-checking existing holdings against DR4

Done on prod 2026-12-07: `switch_stars_to_dr4` moved 17,509,118 stars to DR4
astrometry (133 kept on DR3), followed by `VACUUM ANALYZE stars`, the
Flatiron DR3 backfill for stars still on DR3 (1,808 filled), an export and
a joy redeploy (unattended chain: `~/dr4_jobs/` on morgan). Every new sync
has matched against DR4 positions since.

`scripts/rematch_dr4.py` replays what's already stored; results go to
`dr4_rematch` (migration `0022_dr4_rematch.sql`), and holdings only change
through `apply`:

| Subcommand | Holdings | What it does |
|---|---|---|
| `positional` | `positional_easy_match` with a raw position (matched, needs_review, skipped) | the matcher's tight-radius test against DR4 astrometry, grouped by sky cell and observation year; outcome `same` / `new_match` / `changed` / `lost` / `ambiguous` / `none`; resumable |
| `direct` | `direct_gaia_column` | report-only: raw position vs the star's DR4 position at the observation epoch, per archive (>1″, >3″, >10″); holdings beyond `--threshold` (3″) written as `disagrees` — the internal check on ESA's mapping |
| `names` | `name_resolved` | the same, flagging those beyond the matcher's 600″ name sanity radius |
| `apply` | — | applies only `new_match` (a holding with no star now has exactly one), never to a holding with triage votes; `--dry-run` |
| `report` | — | counts by population and outcome |

`changed`, `lost`, `ambiguous` and `disagrees` are for review; nothing
applies them.

The wide-radius fallback's no-star holdings (9.08M) are re-run with
`scripts.shitty_positional_match --no-star-only`: only holdings with no
star and no triage votes, so nothing already attached is overwritten. With
the DR4 mirror complete it uses the DR4 pool and registers DR4-only stars
(part 3). Expect ~11 days; run detached.

The wide-radius fallback's holdings that **have** a star (~4.2M) are
re-checked with `scripts.shitty_positional_match --propose-starred`: the
fallback's own candidate selection on the DR4 pool (same code path,
`propose` mode in `sync/positional_fallback.py`), with the decision written
to `dr4_rematch` as population `shitty` — `same`, `changed` (a different
tracked star in `new_star_id`, or an untracked DR4 source in
`new_dr4_source_id`) or `lost` (no confident winner now). Nothing is
registered and no holding changes; an untracked DR4 winner that is the DR4
counterpart of a tracked DR3 star (ESA's `dr3_neighbourhood`) is proposed
as that star. Refuses to run unless the DR4 mirror is complete; resumable;
writes results every 50k holdings. Migration `0023_dr4_rematch_shitty.sql`
adds the population and `new_dr4_source_id`. Expect ~5 days.

Memory: the DR3-neighbour lookup caches 32 region files as sorted arrays
(~17 MB per 1M-row region). Until 2026-12-12 it cached them as dicts of
Python ints, and the starred run grew to 12.4 GB; at 20:18 on 2026-12-11
the kernel OOM-killed a website export (22 GB) running beside it. Check
`free -g` before starting an export next to a fallback run.

Re-running after the 2026-12-11 change (DR3-only stars no longer
candidates), with the queue stopped: delete the `shitty` rows that the
change can affect — `outcome = 'lost'`, or an old star that is a Gaia star
without a DR4 id — and restart; `--propose-starred` resumes on exactly the
deleted ones:

```sql
DELETE FROM dr4_rematch d USING stars s
WHERE d.population = 'shitty' AND s.star_id = d.old_star_id
  AND (d.outcome = 'lost' OR (s.source_catalog = 'gaia' AND s.gaia_dr4_source_id IS NULL));
```

## Step 2, later parts (not started)

Re-match holdings against DR4 positions with our own matcher, as the check
on ESA's mapping: the ~15M positional holdings (re-match; registers DR4-only
stars) and the 27.7M archive-id holdings (report only). Needs DR4 astrometry
on `stars` and a local DR4 mirror (`GaiaSource/` from Flatiron), the `stars`
CHECK relaxed to allow DR4-only stars, and a review path for reassignments.
The 98,244 `no_probable_match`, 9,607 `no_counterpart` and 45 `split` stars
are the first ones to look at.

## Pull requests

- #256 — schema, loader (TAP + bulk files), assignment, export index, webapp option
- #257 — commit each chunk (autocommit)
- #258 — Flatiron mirror loader
