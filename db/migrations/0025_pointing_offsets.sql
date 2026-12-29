-- Migration: weekly pointing offsets per spectrograph (sync/pointing_offsets.py),
-- filled by scripts.update_pointing_offsets.

BEGIN;

CREATE TABLE pointing_offsets (
    instrument_key  TEXT NOT NULL,         -- archive/instrument; eso_raw is filed under eso
    week            INTEGER NOT NULL,      -- weeks since Monday 1970-01-05
    dra_arcsec      REAL NOT NULL,         -- recorded minus true, on the sky
    ddec_arcsec     REAL NOT NULL,
    scatter_arcsec  REAL NOT NULL,         -- median distance of the stars' offsets from the above
    n_stars         INTEGER NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (instrument_key, week)
);

COMMIT;
