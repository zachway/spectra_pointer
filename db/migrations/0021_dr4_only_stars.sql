-- Migration: allow stars that exist only in Gaia DR4 (step 2 of the DR4
-- migration -- see docs/gaia_dr4_migration.md).
--
-- A 'gaia' star needed a DR3 gaia_source_id. A DR4 source with no DR3
-- counterpart in ESA's dr3_neighbourhood (new, fainter, or newly resolved
-- in DR4) can now be tracked by its DR4 id alone: gaia_source_id NULL,
-- gaia_dr4_source_id set, astrometry_release 'dr4', dr4_match_status
-- 'dr4_only'. ingest/dr4.py registers these, and only after checking
-- dr3_neighbourhood -- a DR4 source that does have a DR3 counterpart is
-- registered through its DR3 id as before, so the same object is never
-- tracked twice.
--
-- The old CHECK constraints are found by definition rather than name: a
-- database built from schema.sql names them stars_check /
-- stars_dr4_match_status_check, production's come from migrations 0001 and
-- 0018. NOT VALID + VALIDATE avoids holding an exclusive lock on stars for
-- the full-table check.

BEGIN;

DO $$
DECLARE c record;
BEGIN
    FOR c IN
        SELECT conname FROM pg_constraint
        WHERE conrelid = 'stars'::regclass AND contype = 'c'
          AND (pg_get_constraintdef(oid) LIKE '%bsc_hr_number IS NULL%'
               OR pg_get_constraintdef(oid) LIKE '%no_counterpart%')
    LOOP
        EXECUTE format('ALTER TABLE stars DROP CONSTRAINT %I', c.conname);
    END LOOP;
END $$;

ALTER TABLE stars ADD CONSTRAINT source_catalog_id_consistency CHECK (
    (source_catalog = 'gaia' AND bsc_hr_number IS NULL
        AND (gaia_source_id IS NOT NULL OR gaia_dr4_source_id IS NOT NULL))
    OR
    (source_catalog = 'bsc5' AND bsc_hr_number IS NOT NULL AND gaia_source_id IS NULL)
) NOT VALID;

ALTER TABLE stars ADD CONSTRAINT stars_dr4_match_status_check CHECK (dr4_match_status IN (
    'matched', 'split', 'merged', 'no_probable_match', 'no_counterpart', 'dr4_only'
)) NOT VALID;

COMMIT;

ALTER TABLE stars VALIDATE CONSTRAINT source_catalog_id_consistency;
ALTER TABLE stars VALIDATE CONSTRAINT stars_dr4_match_status_check;
