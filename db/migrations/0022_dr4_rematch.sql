-- Migration: results of re-checking existing holdings against Gaia DR4
-- (step 2, part 4 of the DR4 migration -- see docs/gaia_dr4_migration.md and
-- scripts/rematch_dr4.py).
--
-- One row per (holding, check). Nothing in spectroscopy_holdings changes when
-- a row is written here; `rematch_dr4 apply` applies only the safe class
-- (outcome 'new_match': a holding with no star now has exactly one, and no
-- triage votes), stamping applied_at. Everything else is for review.
--
--   population 'positional': positional_easy_match holdings re-run through
--     the matcher's own tight-radius test against stars' DR4 astrometry.
--     outcome: same | new_match | changed | lost | ambiguous | none
--   population 'direct' / 'name': report-only checks of archive-id and
--     name matches -- the holding's raw position vs its star's DR4 position
--     at the observation epoch. Only disagreements are written
--     (outcome 'disagrees').

BEGIN;

CREATE TABLE dr4_rematch (
    holding_id      BIGINT NOT NULL REFERENCES spectroscopy_holdings(id) ON DELETE CASCADE,
    population      TEXT NOT NULL CHECK (population IN ('positional', 'direct', 'name')),
    outcome         TEXT NOT NULL CHECK (outcome IN (
                        'same', 'new_match', 'changed', 'lost', 'ambiguous', 'none', 'disagrees'
                    )),
    old_star_id     BIGINT,
    new_star_id     BIGINT,
    n_candidates    INTEGER,
    sep_arcsec      REAL,      -- to new_star_id (positional) / to old_star_id (direct, name)
    checked_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    applied_at      TIMESTAMPTZ,
    PRIMARY KEY (holding_id, population)
);

CREATE INDEX dr4_rematch_outcome_idx ON dr4_rematch (population, outcome);

COMMIT;
