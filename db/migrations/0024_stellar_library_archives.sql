-- Migration: register irtf_library and lick_ids as new archives -- fully
-- reduced empirical stellar libraries added at a JOSS reviewer's request
-- (see sync/archives/irtf_library.py and sync/archives/lick_ids.py). Must be
-- run BEFORE the first sync of either: the holdings table's foreign key to
-- archives.archive_code otherwise rejects every row.
--
-- Run inside a transaction against the live database.

BEGIN;

INSERT INTO archives (archive_code, display_name, access_mechanism, has_native_gaia_column, native_gaia_dr, notes)
VALUES
    ('irtf_library',            'IRTF Spectral Libraries (via IRSA)', 'bulk_file', FALSE, NULL, 'Two fully reduced, flux-calibrated empirical stellar libraries taken with IRTF/SpeX and archived at IRSA: the IRTF Spectral Library (Cushing et al. 2005; Rayner et al. 2009; 0.8-5 um, ~210 cool stars) and the Extended IRTF Library (Villaume et al. 2017; 0.7-2.5 um, the MILES stars). Added 2026-12-11 at a JOSS reviewer''s request for bright-star libraries. Read from IRSA''s static IPAC tables (speclib.tbl, extspectrallibrary.tbl), one direct FITS URL per spectrum; no observation dates, so rows match by name (the extended library also gives RA/Dec). Static: pulled once. Distinct from irtf_spex/irtf_legacy, which track the raw SpeX frames. See sync/archives/irtf_library.py.'),
    ('lick_ids',                'Lick/IDS Stellar Library (Worthey)', 'html_form', FALSE, NULL, 'The Lick/IDS stellar library behind the Lick index system (Worthey et al. 1994): 1972-1984 Lick 3-m + Image Dissecting Scanner spectra, ~394-650 nm at 8-9 A FWHM, ~455 stars incl. cluster members. Added 2026-12-11 at a JOSS reviewer''s request for bright-star libraries (LickX, the same spectra re-registered by Worthey et al. 2014, is only on VizieR). Read from Guy Worthey''s download page (astro.wsu.edu/worthey/html/sdr.html, plain http), one FITS file per spectrum; no coordinates or dates, so rows match by name only. Static: pulled once. See sync/archives/lick_ids.py.')
ON CONFLICT (archive_code) DO NOTHING;

COMMIT;
