"""LAMOST DR12 LRS — SQL API, direct Gaia DR3 source_id column.

https://www.lamost.org/dr12/v2.0/sql (form) posts to
https://www.lamost.org/dr12/v2.0/sql/q — a real, unauthenticated, PostgreSQL
(pg_sphere) query API. No REST/TAP docs exist for it; found by reading the
form's action attribute directly. `catalogue` table, gaia_source_id column,
100% populated among CLASS='STAR' rows (11,570,626 / 11,570,626 — better than
the ~97.6% previously assumed for an older DR).

Deep link found the same way — not documented, read out of the viewer page's
own JS (lrs_spectrum.js sets the download button's href to
../spectrum/fits/{obsid}): observed at
https://www.lamost.org/dr12/v2.0/spectrum/fits/{obsid}, no auth needed for
this public DR.

Throughput is the real constraint here, not a row cap: ~500 rows/sec
regardless of ORDER BY (tested with and without — not a sort-cost cliff like
CFHT/KOA, the API is just generally slow). A full initial sync of 11.57M
rows would take hours — fine as a one-time server-side pull, paginated here
at a modest page size to keep each call bounded.

reduction_status is hardcoded 'reduced' -- the spectrum/fits/{obsid} deep
link serves LAMOST's pipeline-extracted, wavelength-calibrated 1D spectrum
(the standard LRS public data product), never a raw CCD frame; LAMOST has
no public raw-frame distribution path.

Moving to a new release: change BASE_URL (and ARCHIVE_DATA_RELEASES in
webapp/app.py) and let the cursor carry on. obsid grows with time, and going
from DR11 to DR12 (2026-12-30) the obsids both cover were the same set, give
or take ~0.02%. Older rows keep their DR11 links, which still work. A release
is only usable once its /sql/q answers without a login: on that date DR13 v1.0
and DR14 v0 redirected to /user/login. The Gaia id column turned from a number
into text in DR12, so compare it with quotes.
"""

import requests
from astropy.time import Time

from sync.base import RawObservation

BASE_URL = "https://www.lamost.org/dr12/v2.0"
SQL_URL = f"{BASE_URL}/sql/q"

QUERY = """
select obsid, ra, dec, mjd, gaia_source_id
from catalogue
where class='STAR' and gaia_source_id is not null and obsid > {last_obsid}
order by obsid
limit {page_size}
"""

PAGE_SIZE = 10000

SPECTRUM_URL = BASE_URL + "/spectrum/fits/{obsid}"


def fetch(cursor: dict) -> tuple[list[RawObservation], dict]:
    last_obsid = cursor.get("last_obsid", 0)

    resp = requests.post(
        SQL_URL,
        data={"sql": QUERY.format(last_obsid=last_obsid, page_size=PAGE_SIZE), "output.fmt": "json"},
        timeout=120,
    )
    resp.raise_for_status()
    rows = resp.json()

    records = []
    max_obsid = last_obsid
    for row in rows:
        obsid = int(row["obsid"])
        max_obsid = max(max_obsid, obsid)
        records.append(
            RawObservation(
                archive_obs_id=str(obsid),
                archive_url=SPECTRUM_URL.format(obsid=obsid),
                instrument="LAMOST",
                obs_date=Time(int(row["mjd"]), format="mjd").to_datetime().date(),
                gaia_source_id=int(row["gaia_source_id"]),
                ra=float(row["ra"]),
                dec=float(row["dec"]),
                reduction_status="reduced",
            )
        )

    return records, {"last_obsid": max_obsid}
