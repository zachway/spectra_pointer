#!/bin/bash
# Weekly full archive sync + Parquet export, run via cron every Saturday
# night (see crontab -l on morgan). sync.main exits 1 if any individual
# archive fails -- gemini_ghost/gemini_igrins in particular fail every run
# unless GOA_SESSION_COOKIE is set, since morgan is headless and that cookie
# can only be obtained by logging into archive.gemini.edu in a browser
# elsewhere (see sync/main.py's docstring and sync/archives/_goa_common.py).
# sync.main already handles a failing archive without stopping the others,
# so this wrapper doesn't let sync's exit code skip the export step either.
#
# To include gemini_ghost/gemini_igrins in the weekly run, copy a fresh
# session cookie value into ~/.goa_session_cookie (no trailing newline). If
# that file is absent or empty, those two archives are just skipped for the
# week like any other transient failure -- nothing needs to be edited here.
#
# Setup (not done by this script):
#   (crontab -l 2>/dev/null; echo "0 23 * * 6 $PWD/scripts/weekly_sync_export.sh >> $PWD/weekly_sync_export.log 2>&1") | crontab -

cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
source venv/bin/activate
export DATABASE_URL="postgresql:///spectra_db?host=/tmp"

COOKIE_FILE="$HOME/.goa_session_cookie"
if [ -s "$COOKIE_FILE" ]; then
    export GOA_SESSION_COOKIE
    GOA_SESSION_COOKIE="$(cat "$COOKIE_FILE")"
fi

# scripts/run_queue.sh holds this lock for as long as a manual queue of
# syncs/backfills is running (a new archive's first load can take days).
# sync.main has no locking of its own, so running alongside one would crawl
# the same archive twice and compete for morgan's two cores -- skip the week
# instead; the queue ends with its own export.
exec 8>/tmp/spectra_sync.lock
if ! flock -n 8; then
    echo "$(date): a manual queue holds /tmp/spectra_sync.lock, skipping this week's sync+export"
    exit 0
fi

echo "=== $(date): weekly sync+export starting ==="

python3 -m sync.main
sync_status=$?
if [ "$sync_status" -ne 0 ]; then
    echo "$(date): sync.main exited $sync_status (one or more archives failed -- see above)"
fi

# Fills in parallax/phot_bp_mean_mag/phot_rp_mean_mag/has_gaia_rvs/
# has_xp_continuous and GSP-Phot Teff/logg/[M/H] for stars added since the
# last run (the offline insert path leaves the former blank; nothing else
# writes the latter), from the Flatiron Institute's DR3 mirror -- one HTTP
# range read per needed column per file, only files holding pending stars,
# no Gaia archive queries. Replaced the two Gaia TAP scripts
# (backfill_gaia_astrometry, backfill_gaia_gspphot) on 2026-12-07, after the
# Gaia archive rejected the 2026-12-05 run ("maximum number of synchronous
# queued jobs (150) reached"). Runs even if sync.main above failed for some
# archives (it only touches stars already in the table) and before the
# export, so a star backfilled this run shows up complete this week.
python3 -m scripts.backfill_gaia_from_flatiron
backfill_status=$?
if [ "$backfill_status" -ne 0 ]; then
    echo "$(date): scripts.backfill_gaia_from_flatiron exited $backfill_status"
fi

# Gaia DR4 source_ids for stars added since the last run (see
# docs/gaia_dr4_migration.md): ESA's DR3->DR4 neighbourhood rows for just
# those stars, from only the Flatiron mirror files that cover them (no Gaia
# archive queries), then the same assignment rules as the initial load,
# then those stars' astrometry switches to DR4 from the local DR4 mirror
# (scripts.switch_stars_to_dr4). A fast no-op when no star is pending. If a
# file fails to download, the affected stars stay pending and are retried
# next week.
python3 -m scripts.load_dr3_neighbourhood --source flatiron --new-stars \
    && python3 -m scripts.assign_gaia_dr4_ids \
    && python3 -m scripts.switch_stars_to_dr4 --new-stars
dr4_status=$?
if [ "$dr4_status" -ne 0 ]; then
    echo "$(date): Gaia DR4 new-star step exited $dr4_status"
fi

python3 -m scripts.export_to_parquet --out-dir ~/public_html/spectra_data
export_status=$?

# Needs the export, so it runs last: this week's offsets are used by the next
# reconcile's positional fallback. A failure leaves last week's in place.
offsets_status=skipped
if [ "$export_status" -eq 0 ]; then
    python3 -m scripts.update_pointing_offsets ~/public_html/spectra_data
    offsets_status=$?
fi

echo "=== $(date): weekly sync+export finished (sync=$sync_status backfill=$backfill_status dr4=$dr4_status export=$export_status offsets=$offsets_status) ==="
exit "$export_status"
