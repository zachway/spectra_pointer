-- Migration: Gaia DR4 becomes the default astrometry (step 2, part 1 of the
-- DR4 migration -- see docs/gaia_dr4_migration.md).
--
-- 1. stars.ra/dec/ref_epoch/pmra/pmdec (what sync.matcher propagates and
--    q3c indexes), parallax and G/BP/RP switch to DR4 for stars with a DR4
--    id, via scripts.switch_stars_to_dr4. The DR3 values are kept in the
--    new dr3_* columns so the switch can be undone, and astrometry_release
--    says which release a row currently holds ('bsc5' for Bright Star
--    Catalogue stars, which never switch).
--
-- 2. gaia_dr4_source_mirror: every DR4 source (~2.8 billion, the full
--    all_source set, not just the 2.0B gaia_source subset), loaded from
--    the Flatiron mirror by scripts.load_gaia_dr4_mirror -- the DR4
--    counterpart of gaia_source_lite_mirror (migration 0011), for the
--    positional fallback and offline star registration. Unlike DR3,
--    ref_epoch varies per source (sources outside gaia_source often have a
--    position at their own epoch), so it is stored per row. Same BRIN-on-
--    source_id reasoning as 0011: the loader writes regions in HEALPix
--    order, so the table is near-sorted by source_id.
--
-- 3. gaia_dr4_star_astrometry: the mirror rows for our own stars' DR4 ids,
--    extracted during the same load (primary key on source_id), which is
--    what the switch reads.
--
-- Adding columns with constant/NULL defaults doesn't rewrite stars.

BEGIN;

ALTER TABLE stars
    ADD COLUMN astrometry_release    TEXT NOT NULL DEFAULT 'dr3' CHECK (astrometry_release IN ('dr3', 'dr4', 'bsc5')),
    ADD COLUMN dr3_ra                DOUBLE PRECISION,
    ADD COLUMN dr3_dec               DOUBLE PRECISION,
    ADD COLUMN dr3_ref_epoch         DOUBLE PRECISION,
    ADD COLUMN dr3_pmra              DOUBLE PRECISION,
    ADD COLUMN dr3_pmdec             DOUBLE PRECISION,
    ADD COLUMN dr3_parallax          REAL,
    ADD COLUMN dr3_phot_g_mean_mag   REAL,
    ADD COLUMN dr3_phot_bp_mean_mag  REAL,
    ADD COLUMN dr3_phot_rp_mean_mag  REAL;

UPDATE stars SET astrometry_release = 'bsc5' WHERE source_catalog = 'bsc5';

CREATE TABLE gaia_dr4_source_mirror (
    source_id         BIGINT NOT NULL,
    ra                DOUBLE PRECISION NOT NULL,   -- deg, ICRS, at ref_epoch
    dec               DOUBLE PRECISION NOT NULL,
    ref_epoch         REAL NOT NULL,               -- Julian year, per source in DR4
    pmra              REAL,                        -- mas/yr
    pmdec             REAL,
    parallax          REAL,                        -- mas
    phot_g_mean_mag   REAL,
    phot_bp_mean_mag  REAL,
    phot_rp_mean_mag  REAL,
    in_gaia_source    BOOLEAN
);

CREATE INDEX gaia_dr4_source_mirror_source_id_brin ON gaia_dr4_source_mirror USING BRIN (source_id);

CREATE TABLE gaia_dr4_source_mirror_load_log (
    region       TEXT PRIMARY KEY,     -- Flatiron region=<name> (a nested HEALPix cell)
    row_count    BIGINT NOT NULL,
    star_rows    BIGINT NOT NULL,      -- of which for our stars (copied to gaia_dr4_star_astrometry)
    loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE gaia_dr4_star_astrometry (
    source_id         BIGINT PRIMARY KEY,
    ra                DOUBLE PRECISION NOT NULL,
    dec               DOUBLE PRECISION NOT NULL,
    ref_epoch         REAL NOT NULL,
    pmra              REAL,
    pmdec             REAL,
    parallax          REAL,
    phot_g_mean_mag   REAL,
    phot_bp_mean_mag  REAL,
    phot_rp_mean_mag  REAL,
    in_gaia_source    BOOLEAN
);

COMMIT;
