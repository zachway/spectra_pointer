-- Migration: mark stars whose DR3 parallax/BP/RP/has_rvs/has_xp_continuous
-- have been looked up, so the weekly backfill stops re-fetching them.
--
-- A star counts as needing that backfill while phot_bp_mean_mag and
-- phot_rp_mean_mag are both NULL (see scripts/backfill_gaia_astrometry.py
-- for why). Some Gaia sources genuinely have neither, so they matched that
-- test every week forever (46,796 stars were pending on 2026-12-05). The
-- weekly run now uses scripts.backfill_gaia_from_flatiron, which stamps
-- dr3_extras_checked_at on every star it looks up, found or not; a stamped
-- star is never selected again.
--
-- No backfill of existing rows needed: only rows with both magnitudes NULL
-- are ever selected, and the next run stamps those.

BEGIN;

ALTER TABLE stars ADD COLUMN dr3_extras_checked_at TIMESTAMPTZ;

COMMIT;
