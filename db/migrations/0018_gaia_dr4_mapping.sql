-- Migration: Gaia DR4 source_ids on tracked stars, step 1 of the DR4
-- migration (Gaia DR4 released 2026-12-02).
--
-- stars.star_id stays the identity every holding points at; DR3's
-- gaia_source_id stays as it is. This adds the DR4 source_id alongside it,
-- taken from ESA's own DR3 -> DR4 cross-release table
-- (gaiadr4.dr3_neighbourhood), plus enough of how it was chosen to review
-- the hard cases:
--
--   matched          exactly one DR4 source flagged probable_match
--   split            more than one probable DR4 source (e.g. a binary DR4
--                    resolves); the best one is assigned, the rest are
--                    left for step 2 to register as new stars
--   merged           another of our stars took the same DR4 source (two
--                    DR3 sources that DR4 treats as one); no DR4 id here,
--                    dr4_merged_into_star_id says which star has it
--   no_probable_match  neighbours exist, none flagged probable
--   no_counterpart   no neighbourhood row at all for this DR3 source
--
-- Step 2 (a later PR) re-matches holdings against DR4 positions; that
-- needs DR4 astrometry columns and a mirror, not added here.
--
-- gaia_dr3_dr4_neighbourhood holds only the dr3_neighbourhood rows for
-- DR3 source_ids we track (~17.6M of DR3's ~1.8B), loaded by
-- scripts/load_dr3_neighbourhood.py; its load log makes that load
-- resumable (one row per TAP chunk or bulk file).
--
-- Adding nullable columns doesn't rewrite stars. Run inside a transaction
-- against the live database before pulling the matching code on morgan,
-- since scripts.export_to_parquet reads the new column.

BEGIN;

ALTER TABLE stars
    ADD COLUMN gaia_dr4_source_id        BIGINT,
    ADD COLUMN dr4_match_status          TEXT CHECK (dr4_match_status IN (
                                             'matched', 'split', 'merged', 'no_probable_match', 'no_counterpart'
                                         )),
    ADD COLUMN dr4_angular_distance      REAL,     -- as given by ESA; no unit in the DR4 metadata, mas going by DR3's dr2_neighbourhood and Proxima Cen's 0.32
    ADD COLUMN dr4_magnitude_difference  REAL,     -- G mag, as given by ESA
    ADD COLUMN dr4_n_probable            SMALLINT,
    ADD COLUMN dr4_merged_into_star_id   BIGINT REFERENCES stars(star_id),
    ADD COLUMN dr4_checked_at            TIMESTAMPTZ;

CREATE UNIQUE INDEX stars_gaia_dr4_source_id_key ON stars (gaia_dr4_source_id) WHERE gaia_dr4_source_id IS NOT NULL;

CREATE TABLE gaia_dr3_dr4_neighbourhood (
    dr3_source_id              BIGINT NOT NULL,
    dr4_source_id              BIGINT NOT NULL,
    angular_distance           REAL,
    magnitude_difference       REAL,
    proper_motion_propagation  BOOLEAN,
    probable_match             BOOLEAN
);

CREATE INDEX gaia_dr3_dr4_neighbourhood_dr3_idx ON gaia_dr3_dr4_neighbourhood (dr3_source_id);

CREATE TABLE gaia_dr3_dr4_neighbourhood_load_log (
    chunk_key   TEXT PRIMARY KEY,   -- 'tap:<first dr3 id>-<last dr3 id>' or a bulk file name
    row_count   BIGINT NOT NULL,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMIT;
