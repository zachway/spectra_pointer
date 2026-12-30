-- Migration: LAMOST is read from DR12 (0025 is in the pointing-offsets PR).
UPDATE archives SET notes = replace(notes, 'dr11/v2.0', 'dr12/v2.0') WHERE archive_code = 'lamost';
