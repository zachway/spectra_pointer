# Pointing offsets

Some archives record positions that are consistently off the target. A spectrum
with a usable name or Gaia id doesn't care, but the positional fallback then
looks in the wrong place. `sync/pointing_offsets.py` measures the offset and
removes it before the search.

## The rule

- **Calibrators:** spectra matched by name (including Gaia ids in target
  names). Positional matches never count.
- **Estimate:** for each instrument and week, the median offset over stars,
  one value per star, from 2 weeks before to 2 weeks after. At least 8 stars.
  ESO's raw and reduced copies share one model.
- **Used if** the offset is at least 5" and at least twice its scatter (the
  median distance of the stars from it). There is no list of instruments.
- **On hold:** an instrument whose usable offsets are typically 20" or more,
  usable in over half of its weeks, isn't matched in a week without a usable
  estimate. Its spectra stay `skipped` for a later run.
- Results are `needs_review` like any fallback match. `raw_ra`/`raw_dec` stay
  as the archive gave them; `theta_arcsec` is from the corrected position.

## Does it find the right star?

2026-12-28: name-matched stars, re-matched by position only against Gaia DR4,
each corrected with an estimate that leaves that star out. Percent right /
percent wrong; the rest get no match. About 100 stars per instrument (36 for
HORuS). Estimates here used spectra from both sides in time.

| Instrument | Recorded position | Corrected |
|---|---|---|
| GTC HORuS | 0 / 36 | 75 / 0 |
| ESO FEROS | 9 / 22 | 67 / 2 |
| DAO Cassegrain Spectropolarimeter | 1 / 15 | 59 / 8 |
| DAO Cassegrain Spectrograph | 6 / 18 | 52 / 7 |
| DAO McKellar Spectrograph | 23 / 19 | 69 / 4 |
| Asiago Echelle (iKon) | 37 / 7 | 71 / 2 |
| ESO FORS2 | 59 / 8 | 82 / 3 |
| NOT FIES | 52 / 0 | 75 / 0 |
| NOIRLab ARCoIRIS | 18 / 11 | 39 / 8 |
| NOIRLab CHIRON | 51 / 4 | 69 / 1 |
| mean of 21 instruments | 50 / 7.5 | 71 / 2.3 |

The other 11 gain 0 to 14 points. Stars without a usable name may be fainter
than these, so expect somewhat less in practice.

Search radii of 30, 40 and 50" around the corrected position were tried too.
60" (the fallback's own) has the fewest wrong matches.

## Keeping it current

`scripts/weekly_sync_export.sh` runs `scripts.update_pointing_offsets` after
each export. The whole history is recomputed, and it warns about instruments
that are usually correctable but aren't in their latest week.

The newest weeks only have spectra from one side, so an estimate for them is a
little worse (FEROS: median error 11" against 8") and improves later. To redo
recent matches with the better one:

    python3 -m scripts.rematch_pointing_offsets decide FILE --export DIR --since YYYY-MM-DD
    python3 -m scripts.rematch_pointing_offsets apply FILE

`decide` changes nothing and can be resumed. `apply --undo` restores.

## Not handled here

- **Gemini NIFS, LCO FLOYDS:** the position we read isn't the telescope's.
  They need better coordinates from the archive, not a model
  (`scripts/backfill_nifs_floyds_positions.py`), and are excluded from it.
- **Instruments whose offsets are mostly scatter** (EMMI, most of HARPS) fail
  the rule and are searched where the archive says.
