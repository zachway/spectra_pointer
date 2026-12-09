-- Migration: dr4_rematch gains the wide-radius fallback's starred holdings
-- (population 'shitty', from scripts.shitty_positional_match
-- --propose-starred) -- see docs/gaia_dr4_migration.md.
--
-- new_dr4_source_id: when the fallback's DR4 winner is a source no tracked
-- star corresponds to (not even through its DR3 counterpart), the proposal
-- names that DR4 source instead of a star -- nothing is registered in
-- propose mode.

BEGIN;

ALTER TABLE dr4_rematch DROP CONSTRAINT dr4_rematch_population_check;
ALTER TABLE dr4_rematch ADD CONSTRAINT dr4_rematch_population_check
    CHECK (population IN ('positional', 'direct', 'name', 'shitty'));
ALTER TABLE dr4_rematch ADD COLUMN new_dr4_source_id BIGINT;

COMMIT;
