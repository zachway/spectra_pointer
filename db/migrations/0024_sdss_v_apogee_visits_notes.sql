-- sdss_v_apogee now also syncs SDSS-V APOGEE visits (astra mwmAllVisit),
-- not just DR17 apStar -- keep the archive's notes in step with db/schema.sql.
UPDATE archives
SET notes = 'Implemented — DR17 apStar combined spectra via CAS apogeeStar.gaiaedr3_source_id, plus every SDSS-V (DR19/DR20, apred 1.3) apVisit from the astra 0.6.0 mwmAllVisit file via gaia_dr3_source_id; near-IR.'
WHERE archive_code = 'sdss_v_apogee';
