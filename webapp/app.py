"""Minimal search webpage for the spectra database — single-star search by
Gaia source_id or name, plus a batch upload for a list of either.

Reads a read-only DuckDB view over a Parquet snapshot instead of a live
Postgres connection — this process has no DATABASE_URL and never touches
Postgres at all, not even to write. The snapshot is written by
scripts.export_to_parquet from the real Postgres database (wherever that
runs) directly into morgan's ~/public_html, which joy's Apache (mod_userdir)
already serves publicly — morgan and joy share the same NFS home directory,
so nothing needs to explicitly sync/publish anything. This app reads it
straight over HTTP via DuckDB's httpfs extension (SPECTRA_DATA_URL), or from
a local directory (SPECTRA_DATA_DIR) -- the hosted joy deployment uses
SPECTRA_DATA_DIR, since the app runs colocated with the exported snapshot on
the same NFS mount; SPECTRA_DATA_URL is for running this app somewhere else
(local dev, or any future non-joy host) against the published copy over
plain HTTP.

The one exception is /triage's classification submissions, which do need to
persist somewhere: rather than opening a write path from this public,
unauthenticated web tier to Postgres, they're appended as JSON lines to
another public file. Under SPECTRA_DATA_DIR (what production uses) that's a
direct, flock-guarded local append (see _append_triage_submission_local);
under SPECTRA_DATA_URL it goes instead over a narrowly-scoped SSH connection
to joy (see _append_triage_submission / _joy_ssh_client below) since there's
no local filesystem access to write through in that mode. Either way, the
submission only actually lands in skip_classifications the next time
scripts.export_to_parquet runs and imports it.

Run locally against a local export:
    python3 -m scripts.export_to_parquet --out-dir ./data
    SPECTRA_DATA_DIR=./data python3 -m webapp.app

Run against the hosted snapshot over HTTP (for a dev/staging instance not
colocated with the data -- not what the joy deployment itself does):
    SPECTRA_DATA_URL=http://joy.chara.gsu.edu/~way/spectra_data python3 -m webapp.app
"""

from __future__ import annotations

import base64
import csv
import io
import json
import math
import os
import random
import re
import secrets
import threading
import time
import urllib.error
import urllib.request
import zlib
from collections import Counter, defaultdict
from datetime import datetime, timezone
from urllib.parse import urlencode, urlsplit

import astropy.units as u
import duckdb
import numpy as np
import paramiko
import requests
import skyplothelper.plotly as sph_plotly
from astropy.coordinates import Angle, SkyCoord
from flask import Flask, Response, abort, redirect, render_template_string, request, stream_with_context
from pyvo.dal.exceptions import DALServiceError
from werkzeug.middleware.proxy_fix import ProxyFix

from ingest import simbad_servers
from ingest.add_star import (
    GaiaTimeout,
    _launch_gaia_job,
    resolve_bsc_hr_number,
    resolve_bsc_hr_number_via_sesame,
    resolve_gaia_position,
    resolve_gaia_source_id,
    resolve_gaia_source_id_via_sesame,
    resolve_stellar_gaia_ids_batch,
    resolve_stellar_gaia_ids_batch_via_sesame,
)
from webapp.instrument_resolving_power import (
    INSTRUMENT_RESOLVING_POWER,
    parse_resolving_power_range as _parse_resolving_power_range,
)
from webapp.instrument_wavelengths import INSTRUMENT_WAVELENGTH_RANGE_NM
from webapp.spectrum_viewer import (
    SpectrumUnavailable,
    check_rate_limit,
    fetch_spectrum,
    is_heavy,
    is_spectrum_viewable,
    size_hint_label,
)

app = Flask(__name__)
# Lets the app run correctly behind a reverse proxy that mounts it under a
# subpath (joy's Apache serves it at /~way/spectra_pointer/) -- reads
# X-Forwarded-Prefix/-Proto/-Host/-For so url_for() and redirects produce
# paths under that prefix instead of root-relative ones. A no-op when those
# headers aren't sent, so it doesn't change anything for local dev run
# directly against gunicorn/Flask's dev server, without the proxy in front.
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)


def archive_instrument_label(display_name: str, instrument: str | None, empty: str = "—") -> str:
    """"<archive> — <instrument>", or just the archive when its name already
    says the instrument (DESI/DESI, "Las Cumbres Observatory — FLOYDS"/
    FLOYDS, "SALT HRS (SAAO SSDA)"/HRS) instead of repeating it. Archive
    display names deliberately don't list several instruments (see
    db/migrations/0017), so a contained instrument is always *the* one."""
    if not instrument:
        return f"{display_name} — {empty}" if empty else display_name
    if re.search(rf"(?<!\w){re.escape(instrument)}(?!\w)", display_name, re.IGNORECASE):
        return display_name
    return f"{display_name} — {instrument}"


app.jinja_env.globals["archive_instrument_label"] = archive_instrument_label


def _simbad_web_url(path: str, query: str) -> str:
    """Link to SIMBAD's web UI on whichever server is answering. During the
    Nov 2026 CDS incident simbad.cds.unistra.fr served a 404 "Page
    unavailable" page; the CfA and IDIA mirrors serve the same /simbad/sim-id
    and /simbad/sim-coo pages. Falls back to CDS if no server is up, so the
    links go back to CDS on their own once it returns."""
    host = simbad_servers.first_available() or simbad_servers.SIMBAD_SERVERS[0]
    return f"https://{host}/simbad/{path}?{query}"


app.jinja_env.globals["simbad_web_url"] = _simbad_web_url


def _parse_coord(text: str, is_ra: bool) -> float:
    """A radial-search RA or Dec box -> degrees. A bare number is decimal
    degrees (unchanged from before sexagesimal input was accepted, so old
    links and bookmarks keep working). Anything else is read by astropy as
    sexagesimal -- "12:34:56.7", "12 34 56.7", "12h34m56.7s" for RA (hours
    by default), "-05:06:07", "-05 06 07", "-5d06m07s" for Dec. An explicit
    unit in the string wins, so "188d30m" in the RA box is degrees.
    Raises ValueError on anything unparseable."""
    text = text.strip()
    try:
        return float(text)
    except ValueError:
        pass
    if not text:
        raise ValueError("empty coordinate")
    try:
        return Angle(text, unit=u.hourangle if is_ra else u.deg).deg
    except Exception as e:  # astropy raises several types for bad strings
        raise ValueError(str(e)) from e


def _ra_hms(ra_deg) -> str:
    """Degrees -> "hh:mm:ss.ss" (empty string for a missing value)."""
    if ra_deg is None:
        return ""
    return Angle(float(ra_deg) % 360.0, unit=u.deg).to_string(unit=u.hourangle, sep=":", precision=2, pad=True)


def _dec_dms(dec_deg) -> str:
    """Degrees -> "+dd:mm:ss.s" (empty string for a missing value)."""
    if dec_deg is None:
        return ""
    return Angle(float(dec_deg), unit=u.deg).to_string(unit=u.deg, sep=":", precision=1, pad=True, alwayssign=True)


app.jinja_env.filters["ra_hms"] = _ra_hms
app.jinja_env.filters["dec_dms"] = _dec_dms

# ProxyFix (above) only fixes up SCRIPT_NAME/url_for() -- but every nav
# link, form action, and JS fetch() in this app's hand-written HTML is a
# hardcoded absolute path (e.g. `href="/instruments"`), not url_for(), so
# none of them pick up the subpath automatically. Rewrite them here
# instead of touching every template. No-op when not mounted under a
# prefix (e.g. local dev without the proxy in front), since
# request.script_root is only ever set by ProxyFix's X-Forwarded-Prefix
# handling.
# Every hardcoded-absolute-path spot found so far (href=/src=/action=
# attributes, fetch('/...'), window.location(.href) = '/...', a plain
# element.href = '/...', a JS helper's `return '/...'`) reduces to the same
# shape once you strip whitespace: a leading-slash string literal right
# after an `=`, a `(`, or a `return` keyword. One general pattern instead
# of a growing pile of syntax-specific ones -- and a single combined sub()
# pass (not several run back to back) so an already-rewritten
# `href="{prefix}/..."` can't get matched a second time and prefixed twice.
_ABS_PATH_RE = re.compile(rb'(=|\(|\breturn)\s*(["\'])/(?!/)')


@app.after_request
def _rewrite_links_for_subpath_mount(response):
    prefix = request.script_root
    if not prefix:
        return response

    # redirect()'s Location header is root-relative too (no _external=True
    # anywhere in this app), and it's a header, not body text -- the body
    # rewrite below can never touch it. A relative Location resolves against
    # the origin root per HTTP semantics, so /triage/submit's redirect back
    # to /triage was landing on the proxy's origin root and 404ing there,
    # even though the POST itself succeeded (confirmed via gunicorn's access
    # log showing a normal 302 for that request).
    location = response.headers.get("Location")
    if location and location.startswith("/") and not location.startswith("//"):
        response.headers["Location"] = prefix + location

    if response.content_type and "text/html" in response.content_type:
        prefix_bytes = prefix.encode()
        body = response.get_data()
        body = _ABS_PATH_RE.sub(lambda m: m.group(1) + m.group(2) + prefix_bytes + b"/", body)
        response.set_data(body)
    return response


# Set on the old renamed-away service (e.g. the original spectra-database
# Cloud Run URL) so every request there shows a moved notice with a link to
# the current site, instead of just going dark or silently redirecting --
# keeps old bookmarks/links understandable during the decommission window.
_REDIRECT_BASE_URL = os.environ.get("REDIRECT_BASE_URL", "").rstrip("/")
_MOVED_NOTICE_DEADLINE = "October 15th, 2026"

if _REDIRECT_BASE_URL:
    @app.before_request
    def _show_moved_notice():
        target = _REDIRECT_BASE_URL + request.path
        if request.query_string:
            target += "?" + request.query_string.decode()
        # request.host_url, not _REDIRECT_BASE_URL, in the "will be taken
        # offline" line below -- _REDIRECT_BASE_URL is the destination
        # you're being sent to, not this page. Got that backwards the first
        # time this was written (for the spectra-database -> spectra-pointer
        # Cloud Run rename) and it went unnoticed since nobody reads a
        # moved-notice page closely; caught this time around because it
        # actually confused someone testing the new spectra-pointer -> joy
        # redirect.
        this_address = request.host_url.rstrip("/")
        return f"""
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer has moved</title>
  <style>{SHARED_STYLE}</style>
</head>
<body>
  <h1>This site has moved</h1>
  <p><b>The Spectra Pointer</b> now lives at a new address:</p>
  <p><a href="{target}">{target}</a></p>
  <p class="note">This address ({this_address}) will be taken offline
    {_MOVED_NOTICE_DEADLINE} -- please update any bookmarks or links.</p>
</body>
</html>
"""

# Source_id lookups are one indexed query regardless of list size — no cap
# needed. Name lookups each cost a SIMBAD round trip (batched, but still),
# so cap the list to keep a single upload from turning into a huge SIMBAD
# query — per project to-do, laptop/small-server scale, not a bulk pipeline.
MAX_NAME_LOOKUPS = 2000

SIMBAD_UNAVAILABLE_MESSAGE = "SIMBAD is currently unavailable — try again in a bit."

# Deadlines for the webapp's live Gaia TAP calls (see ingest.add_star.
# _launch_gaia_job's deadline_s), all inside Apache's 60s proxy timeout.
# Observed 2026-10-30: a 2" cone search took 93.6s, so without these a
# slow Gaia surfaced as a bare "Proxy Error" page. The name-search one
# leaves room for the SIMBAD lookup that runs before it.
GAIA_SEARCH_DEADLINE_S = 30
GAIA_POSITION_DEADLINE_S = 20
GAIA_TRIAGE_DEADLINE_S = 40


def _gaia_timeout_message(what: str, deadline_s: float) -> str:
    return (f"Gaia's archive didn't answer within {deadline_s:g} seconds, so {what}. "
            "Gaia is slow or down right now — try again in a bit.")


def _simbad_available() -> bool:
    """Whether any SIMBAD server (CDS or a mirror) answered a quick probe
    recently -- see ingest.simbad_servers. Checked before a live resolve
    because a failing one takes ~75s, past Apache's 60s proxy timeout, so
    users saw a bare "Proxy Error" page instead of SIMBAD_UNAVAILABLE_MESSAGE.
    """
    return simbad_servers.any_available()


# A batch on a mirror without TAP uploads goes name by name (see
# ingest.simbad_servers), so MAX_NAME_LOOKUPS would run minutes past the 60s
# proxy timeout. Caps sized for ~25-30s at each mirror's observed rate with
# 8 parallel lookups: CfA ~7 names/s, IDIA ~1.6 names/s.
MIRROR_MAX_NAME_LOOKUPS = {"simbad.harvard.edu": 200, "simbad.idia.ac.za": 40}


def _simbad_name_lookup_cap() -> int:
    server = simbad_servers.first_available()
    return MIRROR_MAX_NAME_LOOKUPS.get(server, MAX_NAME_LOOKUPS)


# When no SIMBAD server is up, names go through Sesame (ingest.sesame) one
# request each, 3-5 s uncached at CfA on 2026-12-21; with 8 in parallel
# that's ~2 names/s, so this keeps a batch near 20-25 s.
SESAME_MAX_NAME_LOOKUPS = 40


def _resolve_name_to_gaia(name: str) -> int:
    """resolve_gaia_source_id with Sesame as the last resort: used when
    the SIMBAD probe says every server is down, or when SIMBAD fails
    mid-lookup. Raises DALServiceError only if Sesame is down too; a
    ValueError (SIMBAD doesn't know the name) is not retried elsewhere."""
    if _simbad_available():
        try:
            return resolve_gaia_source_id(name, gaia_deadline_s=GAIA_SEARCH_DEADLINE_S)
        except (DALServiceError, requests.RequestException):
            app.logger.warning("SIMBAD failed resolving %r, trying Sesame", name, exc_info=True)
    return resolve_gaia_source_id_via_sesame(name, gaia_deadline_s=GAIA_SEARCH_DEADLINE_S)


def _resolve_name_to_hr_number(name: str) -> int:
    """resolve_bsc_hr_number with Sesame as the last resort -- see
    _resolve_name_to_gaia."""
    if _simbad_available():
        try:
            return resolve_bsc_hr_number(name)
        except (DALServiceError, requests.RequestException):
            app.logger.warning("SIMBAD failed resolving %r, trying Sesame", name, exc_info=True)
    return resolve_bsc_hr_number_via_sesame(name)

DATA_TABLES = (
    "stars", "archives", "spectroscopy_holdings", "archive_sync_state",
    "leaderboard", "diversity", "cmd_stars", "archive_status", "instruments", "instrument_healpix",
    "sky_sample", "triage_queue", "star_name_index",
    "archive_overlap", "archive_overlap_triple", "instrument_overlap", "instrument_overlap_triple",
    "needs_review", "skipped_by_archive", "skipped", "spectroscopy_holdings_by_position",
)


def _resolve_data_source() -> str:
    """Base path or URL containing the DATA_TABLES parquet files."""
    url = os.environ.get("SPECTRA_DATA_URL")
    if url:
        return url.rstrip("/")
    local_dir = os.environ.get("SPECTRA_DATA_DIR")
    if local_dir:
        return local_dir.rstrip("/")
    raise RuntimeError(
        "Set SPECTRA_DATA_DIR (local export directory — what the hosted joy "
        "deployment uses) or SPECTRA_DATA_URL (e.g. "
        "http://joy.chara.gsu.edu/~way/spectra_data, for a non-colocated "
        "instance) — see webapp.app's module docstring."
    )


_DATA_SIZE_TTL_S = 3600
_data_size_cache = {"at": 0.0, "label": None}


def data_download_size():
    """Total size of the export directory as e.g. "6.0 GB", or None.

    Shown next to the bulk-download link on the search page. Summed from
    SPECTRA_DATA_DIR (a few dozen files, so a stat walk is cheap) and cached
    for an hour so it follows the weekly export without a redeploy. None
    under SPECTRA_DATA_URL or if the directory can't be read -- the template
    then just omits the size.
    """
    now = time.time()
    if now - _data_size_cache["at"] < _DATA_SIZE_TTL_S:
        return _data_size_cache["label"]
    label = None
    local_dir = os.environ.get("SPECTRA_DATA_DIR")
    if local_dir and not os.environ.get("SPECTRA_DATA_URL"):
        try:
            total = 0
            for root, _dirs, files in os.walk(local_dir):
                for name in files:
                    try:
                        total += os.path.getsize(os.path.join(root, name))
                    except OSError:
                        pass  # file swapped out mid-export
            if total:
                label = f"{total / 1e9:.1f} GB"
        except OSError:
            label = None
    _data_size_cache.update(at=now, label=label)
    return label


app.jinja_env.globals["data_download_size"] = data_download_size


def _make_connection() -> duckdb.DuckDBPyConnection:
    source = _resolve_data_source()
    con = duckdb.connect(database=":memory:")
    con.execute("INSTALL json")
    con.execute("LOAD json")
    if source.startswith("http://") or source.startswith("https://"):
        con.execute("INSTALL httpfs")
        con.execute("LOAD httpfs")
    for table in DATA_TABLES:
        path = f"{source}/{table}.parquet"
        con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{path}')")
    # /stats' summary numbers -- precomputed by scripts.export_to_parquet
    # (see its module for why) as one JSON object with mixed scalar/list
    # fields, rather than one table per field like everything else here.
    con.execute(f"CREATE VIEW stats_summary AS SELECT * FROM read_json_auto('{source}/stats_summary.json')")
    # /info's "Who's using The Spectra Pointer?" map -- country-level request
    # counts derived from joy's own gunicorn access log, published
    # independently by scripts.build_access_heatmap (see that module for the
    # privacy reasoning) on its own schedule rather than as part of this
    # export pipeline. A fresh SPECTRA_DATA_DIR/out_dir that hasn't had that
    # script run against it yet won't have this file -- falls back to an
    # empty view instead of crashing app startup on import.
    # The CMD page's preset tables (see scripts.export_to_parquet's
    # _export_cmd_presets). A snapshot exported before they existed doesn't
    # have them -- rather than refuse to start, stand in a single "all"
    # preset built from cmd_stars, which is what the page showed before.
    try:
        for table in ("cmd_presets", "cmd_preset_stars"):
            con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{source}/{table}.parquet')")
    except duckdb.Error:
        con.execute("DROP VIEW IF EXISTS cmd_presets")
        con.execute(
            "CREATE VIEW cmd_presets AS SELECT 'all' AS preset_key, 'class' AS kind, "
            "'Most-observed tracked stars' AS label, count(*) AS n_stars, count(*) AS n_plottable FROM cmd_stars"
        )
        con.execute(
            "CREATE VIEW cmd_preset_stars AS SELECT 'all' AS preset_key, row_number() OVER () AS obs_rank, "
            "NULL::BIGINT AS n_obs, gaia_source_id, label, NULL::REAL AS phot_g_mean_mag, bp_rp, abs_g_mag, "
            "NULL::REAL AS teff_gspphot, NULL::REAL AS logg_gspphot, NULL::REAL AS mh_gspphot FROM cmd_stars"
        )
    # Gaia DR4 id -> DR3 id index (scripts.export_to_parquet's
    # STAR_DR4_INDEX_QUERY). A snapshot exported before DR4 ids existed
    # doesn't have it: stand in an empty table, which also hides the DR4
    # search option (see _dr4_search_available).
    try:
        con.execute(f"CREATE VIEW star_dr4_index AS SELECT * FROM read_parquet('{source}/star_dr4_index.parquet')")
        con.execute("SELECT 1 FROM star_dr4_index LIMIT 0")
    except duckdb.Error:
        con.execute("DROP VIEW IF EXISTS star_dr4_index")
        con.execute(
            "CREATE VIEW star_dr4_index AS SELECT NULL::BIGINT AS gaia_dr4_source_id, "
            "NULL::BIGINT AS gaia_source_id, NULL::INTEGER AS bsc_hr_number WHERE false"
        )
    try:
        con.execute(f"CREATE VIEW access_heatmap AS SELECT * FROM read_json_auto('{source}/access_heatmap.json')")
    except duckdb.Error:
        con.execute(
            "CREATE VIEW access_heatmap AS SELECT "
            "NULL::VARCHAR AS generated_at, 0::BIGINT AS total_requests, 30::BIGINT AS window_days, "
            "[]::STRUCT(country VARCHAR, country_code VARCHAR, count BIGINT)[] AS countries"
        )
    return con


# One shared connection, loaded once at process startup — re-reading the
# Parquet snapshot per request would be wasteful and it only changes when
# scripts.export_to_parquet publishes a new one anyway. DuckDB connections
# aren't safe for concurrent execute() calls from multiple threads, so each
# request pulls its own cursor off this rather than sharing it directly —
# cursors share the parent's views/data and are safe to use concurrently.
_con = _make_connection()


def get_cursor() -> duckdb.DuckDBPyConnection:
    return _con.cursor()


def _dr4_search_available() -> bool:
    """Whether this snapshot carries any Gaia DR4 ids -- the DR3/DR4 option
    on source_id searches is only shown (and only honoured) when it does."""
    return bool(_con.cursor().execute("SELECT EXISTS (SELECT 1 FROM star_dr4_index)").fetchone()[0])


DR4_SEARCH_AVAILABLE = _dr4_search_available()


def _views_with_dr4_ids() -> set[str]:
    out = set()
    for view in ("sky_sample", "cmd_stars", "cmd_preset_stars", "leaderboard", "diversity", "star_name_index"):
        try:
            cols = {r[0] for r in _con.cursor().execute(f"DESCRIBE {view}").fetchall()}
        except duckdb.Error:
            continue
        if "gaia_dr4_source_id" in cols:
            out.add(view)
    return out


_DR4_ID_VIEWS = _views_with_dr4_ids()


def _dr4_id_col(view: str) -> str:
    """Select-list entry for a view's gaia_dr4_source_id: the column, or NULL
    for a snapshot exported before the column existed."""
    return "gaia_dr4_source_id" if view in _DR4_ID_VIEWS else "NULL::BIGINT AS gaia_dr4_source_id"


def _requested_gaia_release() -> str:
    """'dr3' or 'dr4': which Gaia release a bare numeric source_id in this
    request refers to (the `dr` field on the search and batch forms). The
    same number can be a different source in each release, so this can't
    be guessed from the id itself. DR4 is the default once the snapshot has
    DR4 ids (searches then fall back to DR3 for a number that isn't a
    tracked DR4 id -- see search()/batch_search()); `dr=dr3` asks for DR3."""
    if not DR4_SEARCH_AVAILABLE:
        return "dr3"
    release = (request.values.get("dr") or "").strip().lower()
    return "dr3" if release == "dr3" else "dr4"


def _search_q(row: dict) -> str:
    """Query string for a link to a star's page, naming its release: the
    DR4 id where the row has one, else the DR3 id, else (BSC5 stars) the HR
    number, which only the DR3 path resolves. Links from precomputed export
    tables that carry only the DR3 id therefore say dr=dr3."""
    dr4 = row.get("gaia_dr4_source_id")
    if dr4 is not None and DR4_SEARCH_AVAILABLE:
        return f"q={dr4}&dr=dr4"
    dr3 = row.get("gaia_source_id")
    return f"q={dr3 if dr3 is not None else row.get('bsc_hr_number')}&dr=dr3"


@app.context_processor
def _gaia_release_context() -> dict:
    return {"dr4_search_available": DR4_SEARCH_AVAILABLE, "gaia_release": _requested_gaia_release(),
            "search_q": _search_q}


# "Gaia DR3 123", "Gaia EDR3 123", "Gaia DR4 123" (SIMBAD's identifier
# style) name their own release, whatever the form's option says.
_GAIA_DESIGNATION_RE = re.compile(r"^\s*gaia\s*(e?dr3|dr4)\s+(\d+)\s*$", re.IGNORECASE)


def _split_gaia_designation(query: str, release: str) -> tuple[str, str]:
    """(query, release) with an explicit "Gaia DRn <id>" designation turned
    into the bare id plus the release it names; anything else is returned
    as given. EDR3 and DR3 share source_ids."""
    m = _GAIA_DESIGNATION_RE.match(query)
    if not m:
        return query, release
    return m.group(2), ("dr4" if m.group(1).lower() == "dr4" else "dr3")


def _dr4_to_dr3_ids(cur: duckdb.DuckDBPyConnection, dr4_ids: list[int]) -> dict[int, int | None]:
    """DR4 source_id -> the tracked star's DR3 gaia_source_id, for the DR4
    ids we have (None for a BSC5-only star holding one)."""
    if not dr4_ids:
        return {}
    placeholders = ", ".join("?" for _ in dr4_ids)
    cur.execute(
        f"SELECT gaia_dr4_source_id, gaia_source_id FROM star_dr4_index WHERE gaia_dr4_source_id IN ({placeholders})",
        list(dr4_ids),
    )
    return {r[0]: r[1] for r in cur.fetchall()}


def _rows_as_dicts(cur: duckdb.DuckDBPyConnection) -> list[dict]:
    columns = [c[0] for c in cur.description]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


def _csv_response(fieldnames: list[str], rows: list[dict], filename: str) -> Response:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    return Response(
        buf.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


def _aitoff_project(ra_deg: list[float], dec_deg: list[float]) -> tuple[list[float], list[float]]:
    """RA/Dec (degrees) -> Aitoff-projection x/y, for an all-sky map. Flips
    RA so it increases right-to-left, matching the conventional sky-map
    view (looking up/out at the sky, not down at a map of it)."""
    ra = np.radians(np.array(ra_deg, dtype=float))
    dec = np.radians(np.array(dec_deg, dtype=float))
    lam = np.where(ra > np.pi, ra - 2 * np.pi, ra)
    lam = -lam
    alpha = np.arccos(np.cos(dec) * np.cos(lam / 2))
    sinc_alpha = np.where(alpha == 0, 1.0, np.sin(alpha) / np.where(alpha == 0, 1.0, alpha))
    x = 2 * np.cos(dec) * np.sin(lam / 2) / sinc_alpha
    y = np.sin(dec) / sinc_alpha
    return x.tolist(), y.tolist()


def _galactic_plane_xy() -> tuple[list[float | None], list[float | None]]:
    """Points along the Galactic plane (b=0), Aitoff-projected, for a
    computed Milky Way overlay on the sky map. A real astropy coordinate
    transform, not a raster image — sourcing a photographic all-sky image
    and warping it pixel-for-pixel into this exact Aitoff parameterization
    to align with the star coordinates would be a lot of extra work (and
    licensing to sort out) for the same visual payoff.
    """
    lon = np.linspace(0, 360, 361)
    gal = SkyCoord(l=lon * u.deg, b=np.zeros_like(lon) * u.deg, frame="galactic").icrs
    x, y = _aitoff_project(gal.ra.deg.tolist(), gal.dec.deg.tolist())

    # Break the line wherever consecutive points jump discontinuously (the
    # RA wrap-around in the projection), so Plotly doesn't draw a spurious
    # line straight across the plot connecting the two edges.
    x_out, y_out = [x[0]], [y[0]]
    for i in range(1, len(x)):
        if (x[i] - x[i - 1]) ** 2 + (y[i] - y[i - 1]) ** 2 > 0.25:
            x_out.append(None)
            y_out.append(None)
        x_out.append(x[i])
        y_out.append(y[i])
    return x_out, y_out


def _group_holdings(holdings: list[dict]) -> list[dict]:
    """Collapse repeat observations (common for multi-epoch archives) into
    one group per (archive, instrument) pair — the raw per-row table was
    unreadable for stars with many visits."""
    groups: dict[tuple, dict] = {}
    order = []
    for h in holdings:
        key = (h["display_name"], h["instrument"])
        if key not in groups:
            groups[key] = {
                "display_name": h["display_name"],
                "instrument": h["instrument"],
                # Same hand-maintained lookup the Instruments tab uses --
                # see INSTRUMENT_RESOLVING_POWER's own comment for why it's
                # keyed by (archive, instrument) rather than instrument alone.
                "resolving_power": INSTRUMENT_RESOLVING_POWER.get(key, "—"),
                "observations": [],
            }
            order.append(key)
        groups[key]["observations"].append(h)
    return [groups[k] for k in order]


# Categorical palette for the wavelength-coverage chart below (dataviz
# skill's default 8-slot categorical order -- validated for adjacent-pair
# CVD/contrast under the "bars" pairlist, see references/palette.md).
# Assigned per-star (not globally across every archive_code) since no star
# in practice has holdings from more than a handful of archives at once.
WAVELENGTH_CHART_PALETTE = [
    '#2a78d6', '#eb6834', '#1baf7a', '#eda100',
    '#e87ba4', '#008300', '#4a3aa7', '#e34948',
]


def _pack_wavelength_rows(intervals: list[tuple[float, float]]) -> list[int]:
    """Greedy interval-graph-coloring row assignment for the wavelength
    chart below: sort by start, place each interval in the first existing
    row whose last-placed bar already ended (row_end <= this start), else
    open a new row. First-fit-by-start-order is optimal for interval
    graphs -- the row count it produces equals the maximum simultaneous
    overlap depth, which is exactly "share a row whenever two bars don't
    overlap, split only when they do" -- the chart's whole point."""
    order = sorted(range(len(intervals)), key=lambda i: intervals[i][0])
    row_end: list[float] = []
    rows = [0] * len(intervals)
    for i in order:
        start, end = intervals[i]
        for r, e in enumerate(row_end):
            if e <= start:
                row_end[r] = end
                rows[i] = r
                break
        else:
            row_end.append(end)
            rows[i] = len(row_end) - 1
    return rows


def _spectrum_epoch_options(observations: list[dict]) -> list[dict]:
    """Builds the per-epoch <option> list for one instrument group in the
    spectrum viewer's dropdown. obs_date alone is the label's only real
    content -- fine for the common case of one file per star per night, but
    a real bug this caught live: some instruments (confirmed live --
    eso/XSHOOTER, which always splits one visit into 3 separate per-arm
    files -- UVB/VIS/NIR -- with no DB column recording which; eso/GIRAFFE
    also saw same-night multi-setup pairs) put >1 holding under the exact
    same obs_date. Every one of those got the textually identical dropdown
    option AND, since the client builds the plotted legend name from this
    same label, the identical legend entry too -- so adding two of them
    (easy to do by accident when they look like one option) silently
    overlaid two real, disjoint-but-adjacent spectra (confirmed live: a
    real XSHOOTER VIS file, 5336-10198 Angstrom, plotted alongside a NIR
    file, 9940-24785 Angstrom, from the same night) under one shared name,
    reading as a single spectrum with an impossible discontinuity rather
    than two correct, distinct ones.
    A short "#2"/"#3" ordinal suffix is appended only when a date is
    genuinely shared within this group, so the normal single-file-per-night
    case is untouched. This doesn't know *which* arm/setup each file is
    (that's only knowable after fetching -- no DB column for it) -- just
    that they're different files, which is enough to stop the collision."""
    viewable = [h for h in observations if h["spectrum_viewable"]]
    date_counts = Counter(h["obs_date"] for h in viewable)
    date_seen: Counter = Counter()
    options = []
    for h in viewable:
        date_seen[h["obs_date"]] += 1
        ordinal_suffix = f" #{date_seen[h['obs_date']]}" if date_counts[h["obs_date"]] > 1 else ""
        size_suffix = f" ({h['spectrum_size_hint']})" if h["spectrum_size_hint"] else ""
        options.append({"id": h["id"], "label": f"{h['obs_date'] or 'no date'}{ordinal_suffix}{size_suffix}"})
    return options


def _wavelength_coverage_bars(holdings_groups: list[dict]) -> dict | None:
    """Build the search page's wavelength-coverage chart data: one bar per
    (archive, instrument) group with a published range in
    INSTRUMENT_WAVELENGTH_RANGE_NM, packed onto as few y-rows as possible
    (see _pack_wavelength_rows). Groups with no known range -- BeSS's
    hundreds of free-text amateur setups, a handful of obscure retired
    instruments, see INSTRUMENT_WAVELENGTH_RANGE_NM's own comment -- are
    silently skipped; returns None if nothing here could be plotted at all
    (so the template can omit the chart entirely rather than show an empty
    plot)."""
    bars = []
    for g in holdings_groups:
        coverage = INSTRUMENT_WAVELENGTH_RANGE_NM.get((g["display_name"], g["instrument"]))
        if coverage is None:
            continue
        bars.append({
            "archive": g["display_name"],
            "label": archive_instrument_label(g["display_name"], g["instrument"]),
            "resolving_power": g["resolving_power"],
            "wave_min": coverage[0],
            "wave_max": coverage[1],
        })
    if not bars:
        return None

    rows = _pack_wavelength_rows([(b["wave_min"], b["wave_max"]) for b in bars])
    archive_order: list[str] = []
    for b in bars:
        if b["archive"] not in archive_order:
            archive_order.append(b["archive"])

    for b, row in zip(bars, rows):
        b["row"] = row
        b["color"] = WAVELENGTH_CHART_PALETTE[archive_order.index(b["archive"]) % len(WAVELENGTH_CHART_PALETTE)]

    return {"bars": bars, "n_rows": max(rows) + 1}


def _archive_color_map(archive_names: list[str]) -> dict[str, str]:
    """Assigns each archive one WAVELENGTH_CHART_PALETTE color, in
    first-seen order over `archive_names`, cycling once there are more
    archives than palette slots. Shared by the Instruments page's treemap
    and wavelength-coverage chart so the same archive reads as the same
    color in both -- there are more archives (~30) than palette slots (8),
    so distinct archives can land on the same color; that's an accepted
    tradeoff for the two charts speaking a consistent visual language over
    every archive having a guaranteed-unique hue."""
    order: list[str] = []
    for name in archive_names:
        if name not in order:
            order.append(name)
    return {name: WAVELENGTH_CHART_PALETTE[i % len(WAVELENGTH_CHART_PALETTE)] for i, name in enumerate(order)}


def _all_instrument_wavelength_bars(rows: list[dict], archive_color_map: dict[str, str]) -> dict | None:
    """Instruments page's version of the chart above: one bar per known
    published range across *every* tracked instrument, not one star's
    holdings. `rows` is the (display_name, instrument, n) list already
    fetched by instruments_page() from the precomputed `instruments` table.
    The same physical instrument synced under two archive_codes with an
    identical published range (e.g. HARPS via both 'ESO Science Archive'
    and 'ESO Archive (Raw)') collapses into one bar rather than drawing
    twice -- keyed on (instrument name, range), with every contributing
    archive named in the label. Rows with no known range are silently
    skipped, same as _wavelength_coverage_bars above. `archive_color_map`
    (see _archive_color_map) is the same one instruments_page() uses to
    color the treemap, so a bar's color always matches its archive's box
    there."""
    grouped: dict[tuple[str, tuple[float, float]], dict] = {}
    for r in rows:
        coverage = INSTRUMENT_WAVELENGTH_RANGE_NM.get((r["display_name"], r["instrument"]))
        if coverage is None:
            continue
        key = (r["instrument"], coverage)
        g = grouped.get(key)
        if g is None:
            grouped[key] = {
                "archives": [r["display_name"]],
                "instrument": r["instrument"],
                "resolving_power": INSTRUMENT_RESOLVING_POWER.get((r["display_name"], r["instrument"]), "—"),
                "wave_min": coverage[0],
                "wave_max": coverage[1],
            }
        elif r["display_name"] not in g["archives"]:
            g["archives"].append(r["display_name"])

    bars = [
        {
            "archive": g["archives"][0],
            "label": f"{', '.join(g['archives'])} — {g['instrument']}",
            "resolving_power": g["resolving_power"],
            "wave_min": g["wave_min"],
            "wave_max": g["wave_max"],
        }
        for g in grouped.values()
    ]
    if not bars:
        return None

    rows_assign = _pack_wavelength_rows([(b["wave_min"], b["wave_max"]) for b in bars])
    for b, row in zip(bars, rows_assign):
        b["row"] = row
        b["color"] = archive_color_map[b["archive"]]

    return {"bars": bars, "n_rows": max(rows_assign) + 1}


# How many stars the CMD plots as individually-clickable points -- the
# most-observed CMD_SAMPLE_SIZE of whichever preset is picked (see
# scripts.export_to_parquet's _export_cmd_presets for what a preset is).
CMD_SAMPLE_SIZE = 30000
# Must match scripts.export_to_parquet's CMD_PRESET_MAX_STARS -- how many
# stars per preset the snapshot keeps at all (same "duplicated constant"
# pattern as INSTRUMENT_HEALPIX_NSIDE below). Only used to tell the reader
# when a preset's list has been cut off there.
CMD_PRESET_MAX_STARS = 100000

# Sky Map still uses a genuine random sample (unlike CMD) — the catalog is
# 1.4M+ and growing toward several million, so shipping every star to the
# browser would mean an ever-growing multi-MB payload and more points than
# any charting library renders interactively without WebGL trouble. USING
# SAMPLE applies after the WHERE filter, not before, so this is a sample of
# valid points, not valid points among a sample of everything.
#
# Descriptive text only -- the actual sampling is precomputed by
# scripts.export_to_parquet's SKY_SAMPLE_QUERY into sky_sample.parquet (same
# "duplicated constant, just for the caption" pattern as CMD_SAMPLE_SIZE).
# Used to be a live `USING SAMPLE n` against the full `stars` table on every
# /sky request -- observed as ~27s per request (DuckDB's remote-parquet
# reader has to scan nearly the whole ~500MB+ file to sample from a 9.8M-row
# table with no filter pushdown available), the dominant cost in "webapp is
# sluggish switching tabs".
SKY_SAMPLE_SIZE = 30000

# Radial (cone) search by sky position, below the name search box. The
# webapp has no q3c/spatial index available (that's Postgres-side, used
# only by sync.matcher during ingest — see this module's docstring for why
# the webapp reads a plain Parquet snapshot instead), so this is a
# straight-up great-circle-distance computation over the whole `stars`
# table rather than an indexed query. Same cost profile as /sky's existing
# live full-table read (1.4M+ rows and growing) — DuckDB vectorizes the trig
# over the whole column fast enough for interactive use; the dec-band
# pre-filter below cuts most of that work for a typical small-radius search.
RADIAL_SEARCH_DEFAULT_RADIUS_ARCMIN = 5.0
RADIAL_SEARCH_MAX_RADIUS_ARCMIN = 300.0  # 5 degrees
RADIAL_SEARCH_MAX_RESULTS = 200

# The unmatched-records mode below (_radial_search_unmatched) queries a much
# bigger, unindexed table (17.9M rows vs. `stars`' 1.4M) with far more
# rows per unit sky area -- many individual observation records can share
# one real position. Observed 2026-08-12: a routine 5' search near a
# dense field returned 8,306 real candidates, silently truncated to
# RADIAL_SEARCH_MAX_RESULTS's 200. Per feedback, that mode drops the
# row-count cap entirely instead of just raising it (still an arbitrary
# truncation point) -- bounding cost the other two ways instead: a much
# tighter max radius than stars-mode's 300', and a hard query timeout (see
# _execute_with_timeout) so a genuinely huge candidate set fails fast with
# a clear message rather than hanging the request indefinitely.
RADIAL_SEARCH_UNMATCHED_MAX_RADIUS_ARCMIN = 60.0
RADIAL_SEARCH_UNMATCHED_TIMEOUT_SECONDS = 120.0


def _radial_search(ra_str: str, dec_str: str, radius_str: str, export_csv: bool, adv_filters: dict | None,
                    search_unmatched: bool = False):
    try:
        ra_val = _parse_coord(ra_str, is_ra=True) % 360.0
        dec_val = _parse_coord(dec_str, is_ra=False)
    except ValueError:
        return _render_radial(ra_str, dec_str, radius_str,
                               radial_error="RA and Dec must be decimal degrees or sexagesimal "
                                            "(e.g. 12:34:56.7 and -05:06:07; RA in hours).",
                               search_unmatched=search_unmatched)
    if not (-90.0 <= dec_val <= 90.0):
        return _render_radial(ra_str, dec_str, radius_str, radial_error="Dec must be between -90 and 90 degrees.",
                               search_unmatched=search_unmatched)

    radius_arcmin = RADIAL_SEARCH_DEFAULT_RADIUS_ARCMIN
    if radius_str:
        try:
            radius_arcmin = float(radius_str)
        except ValueError:
            return _render_radial(ra_str, dec_str, radius_str, radial_error="Radius must be a number of arcminutes.",
                                   search_unmatched=search_unmatched)
    max_radius_arcmin = RADIAL_SEARCH_UNMATCHED_MAX_RADIUS_ARCMIN if search_unmatched else RADIAL_SEARCH_MAX_RADIUS_ARCMIN
    radius_arcmin = max(0.01, min(radius_arcmin, max_radius_arcmin))
    radius_deg = radius_arcmin / 60.0

    if search_unmatched:
        return _radial_search_unmatched(ra_val, dec_val, radius_deg, radius_arcmin, ra_str, dec_str, export_csv)

    cur = get_cursor()
    cur.execute(
        """
        SELECT star_id, gaia_source_id, gaia_dr4_source_id, bsc_hr_number, ra, dec, phot_g_mean_mag, name_aliases,
               input_name, sep_deg
        FROM (
            SELECT star_id, gaia_source_id, gaia_dr4_source_id, bsc_hr_number, ra, dec, phot_g_mean_mag,
                name_aliases, input_name,
                degrees(acos(least(1.0, greatest(-1.0,
                    sin(radians(dec)) * sin(radians(?)) +
                    cos(radians(dec)) * cos(radians(?)) * cos(radians(ra - ?))
                )))) AS sep_deg
            FROM stars
            WHERE ra IS NOT NULL AND dec IS NOT NULL AND dec BETWEEN ? AND ?
        ) t
        WHERE sep_deg <= ?
        ORDER BY sep_deg
        LIMIT ?
        """,
        [dec_val, dec_val, ra_val, dec_val - radius_deg, dec_val + radius_deg, radius_deg, RADIAL_SEARCH_MAX_RESULTS],
    )
    rows = _rows_as_dicts(cur)
    for r in rows:
        r["known_as"] = _known_as(r)
        r["sep_arcsec"] = r["sep_deg"] * 3600.0
        # Click-through link: DR4 id where there is one, else DR3 id, else
        # (BSC5 star with no credible Gaia counterpart) the HR number.
        r["search_q"] = _search_q(r)

    # Advanced-search filters narrow the radial result list to only stars
    # with a matching holding -- bounded to this page's <=200 candidates, see
    # _advanced_matches_for_star_ids for why that bound matters.
    if adv_filters:
        matches = _advanced_matches_for_star_ids(cur, [r["star_id"] for r in rows], adv_filters)
        rows = [r for r in rows if r["star_id"] in matches]
        for r in rows:
            r["adv_matches"] = matches[r["star_id"]]

    if export_csv:
        fieldnames = ["gaia_source_id", "gaia_dr4_source_id", "known_as", "ra", "dec", "sep_arcsec", "phot_g_mean_mag"]
        if adv_filters:
            for r in rows:
                r["matched_holdings"] = "; ".join(r["adv_matches"])
            fieldnames.append("matched_holdings")
        return _csv_response(
            fieldnames,
            rows,
            f"spectra_pointer_radial_ra{ra_val:.5f}_dec{dec_val:.5f}_r{radius_arcmin:g}arcmin.csv",
        )

    return _render_radial(
        ra_str, dec_str, str(radius_arcmin), radial_results=rows, radius_display=radius_arcmin,
        adv_active=bool(adv_filters), center=(ra_val, dec_val),
    )


# DuckDB has no native per-query timeout/statement_timeout equivalent --
# cur.interrupt() from a second thread is the documented cancellation
# mechanism (observed: raises duckdb.InterruptException in the
# executing thread within milliseconds of being called). Runs `sql` on a
# background thread and interrupts+raises TimeoutError if it doesn't finish
# within timeout_seconds, so a caller can show a clean error instead of the
# request just hanging until the web server's own request timeout kills it.
def _execute_with_timeout(cur: duckdb.DuckDBPyConnection, sql: str, params: list, timeout_seconds: float) -> None:
    outcome: dict = {}

    def run():
        try:
            cur.execute(sql, params)
        except Exception as exc:  # re-raised on the calling thread below
            outcome["error"] = exc

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(timeout_seconds)
    if thread.is_alive():
        cur.interrupt()
        thread.join(5.0)  # let the interrupt actually land before returning
        raise TimeoutError(f"query did not finish within {timeout_seconds:g}s")
    if "error" in outcome:
        raise outcome["error"]


# Companion to _radial_search above, split out rather than another branch
# inside it -- the two modes share ra/dec/radius validation (done by the
# caller) but otherwise query, join, and render completely differently, so
# interleaving them under one function would mean threading two unrelated
# result shapes through the same code path.
#
# Queries spectroscopy_holdings_by_position (see its export query's own
# comment in scripts/export_to_parquet.py for why this file exists and what
# it deliberately leaves out) instead of `stars` -- this is the "search
# unmatched records" checkbox's whole reason to exist: `stars` only has
# rows sync.matcher already resolved to a Gaia/BSC5 counterpart, so a
# record that missed that 1" easy-match cutoff (match_status='skipped') or
# is still sitting in needs_review is otherwise invisible to any radius
# search, no matter how wide.
#
# Same `dec BETWEEN` pre-filter shape as the `stars` query above, matching
# how spectroscopy_holdings_by_position.parquet is sorted (ORDER BY
# raw_dec) so row-group pruning actually applies -- but this file is still
# ~13x more rows than `stars` even after slimming, hence the caveat on the
# checkbox itself that this mode is noticeably slower.
#
# No LIMIT here (unlike the stars-mode query above) -- see
# RADIAL_SEARCH_UNMATCHED_MAX_RADIUS_ARCMIN's comment for why a silent
# row-count truncation was replaced with a tighter radius cap + timeout
# instead. archive_url/archive_obs_id are pulled via a join against the
# main spectroscopy_holdings table directly (rather than collecting ids
# into a separate IN-list query, the previous approach) since an uncapped
# result set could otherwise mean an unbounded parameter list.
def _radial_search_unmatched(ra_val: float, dec_val: float, radius_deg: float, radius_arcmin: float,
                              ra_str: str, dec_str: str, export_csv: bool):
    cur = get_cursor()
    try:
        _execute_with_timeout(
            cur,
            """
            SELECT t.id, t.star_id, t.archive_code, a.display_name AS archive_display_name, t.instrument,
                   t.obs_date, t.match_status, t.raw_target_name, t.raw_ra, t.raw_dec, t.sep_deg,
                   h.archive_url, h.archive_obs_id, h.program_id, h.reduction_status
            FROM (
                SELECT id, star_id, archive_code, instrument, obs_date, match_status, raw_target_name, raw_ra, raw_dec,
                    degrees(acos(least(1.0, greatest(-1.0,
                        sin(radians(raw_dec)) * sin(radians(?)) +
                        cos(radians(raw_dec)) * cos(radians(?)) * cos(radians(raw_ra - ?))
                    )))) AS sep_deg
                FROM spectroscopy_holdings_by_position
                WHERE raw_dec BETWEEN ? AND ?
            ) t
            JOIN archives a ON a.archive_code = t.archive_code
            JOIN spectroscopy_holdings h ON h.id = t.id
            WHERE t.sep_deg <= ?
            ORDER BY t.sep_deg
            """,
            [dec_val, dec_val, ra_val, dec_val - radius_deg, dec_val + radius_deg, radius_deg],
            RADIAL_SEARCH_UNMATCHED_TIMEOUT_SECONDS,
        )
    except TimeoutError:
        return _render_radial(
            ra_str, dec_str, str(radius_arcmin),
            radial_error=(
                f"This search took too long (over {RADIAL_SEARCH_UNMATCHED_TIMEOUT_SECONDS:g}s) and was cancelled "
                "-- try a smaller radius."
            ),
            search_unmatched=True,
        )
    rows = _rows_as_dicts(cur)
    for r in rows:
        r["sep_arcsec"] = r["sep_deg"] * 3600.0
        r["direct_download"] = _direct_download_label(r["archive_code"], r["archive_url"])

    if export_csv:
        fieldnames = ["archive_display_name", "raw_target_name", "raw_ra", "raw_dec", "sep_arcsec",
                      "match_status", "instrument", "obs_date", "program_id", "reduction_status", "direct_download",
                      "archive_url"]
        return _csv_response(
            fieldnames,
            rows,
            f"spectra_pointer_radial_unmatched_ra{ra_val:.5f}_dec{dec_val:.5f}_r{radius_arcmin:g}arcmin.csv",
        )

    return _render_radial(
        ra_str, dec_str, str(radius_arcmin), radial_results=rows, radius_display=radius_arcmin,
        search_unmatched=True, center=(ra_val, dec_val),
    )


def _render_radial(ra_str, dec_str, radius_str, radial_error=None, radial_results=None, radius_display=None,
                    adv_active=False, search_unmatched=False, center=None):
    return render_template_string(
        PAGE_TEMPLATE, query=None, star=None, holdings=None, wavelength_chart=None,
        error=None, resolved_source_id=None,
        max_name_lookups=MAX_NAME_LOOKUPS,
        batch_error=None, batch_note=None, batch_results=None,
        active_tab="search", active_search_tab="star",
        ra=ra_str, dec=dec_str, radius=radius_str,
        radial_searched=True, radial_error=radial_error, radial_results=radial_results, radial_center=center,
        radius_display=radius_display if radius_display is not None else radius_str,
        adv_active=adv_active,
        search_unmatched=search_unmatched,
        **_advanced_search_context(),
    )

NAV_HTML = """
  <nav class="tabs">
    <a href="/" class="{{ 'active' if active_tab == 'search' else '' }}">Search</a>
    <a href="/cmd" class="{{ 'active' if active_tab == 'cmd' else '' }}">Spectroscopy CMD</a>
    <a href="/leaderboard" class="{{ 'active' if active_tab == 'leaderboard' else '' }}">Leaderboard</a>
    <a href="/instruments" class="{{ 'active' if active_tab == 'instruments' else '' }}">Instruments</a>
    <a href="/status" class="{{ 'active' if active_tab == 'archive_status' else '' }}">Archive Status</a>
    <a href="/triage" class="{{ 'active' if active_tab == 'triage' else '' }}">Triage</a>
    <a href="/info" class="{{ 'active' if active_tab == 'info' else '' }}">More Info</a>
    <a href="/citation" class="{{ 'active' if active_tab == 'citation' else '' }}">Citation</a>
  </nav>
"""

FOOTER_HTML = """
  <footer class="site-footer">
    <img class="gsu-logo" src="/static/gsu_logo.jpg" alt="Georgia State University logo">
    <p>Hosted by Georgia State University</p>
    <p class="job-hunt-note">I'm on the job hunt! See more of my work here:
      <a href="https://zachway.github.io" target="_blank" rel="noopener">zachway.github.io</a></p>
  </footer>
"""

SHARED_STYLE = """
    body { font-family: monospace; max-width: min(90vw, 1200px); margin: 2rem auto; padding: 0 1rem; color: #000; background: #fff; }
    dl { display: grid; grid-template-columns: max-content 1fr; gap: 0.2rem 1rem; }
    dt { font-weight: bold; }
    dd { margin: 0; }
    table { width: 100%; border-collapse: collapse; margin-top: 1rem; }
    th, td { text-align: left; padding: 0.3rem 0.5rem; border-bottom: 1px solid #000; }
    table.compact th, table.compact td { padding: 0.15rem 0.4rem; font-size: 0.85rem; }
    a { color: #000; }
    .error { font-weight: bold; border: 1px solid #000; padding: 0.5rem; }
    .note { font-style: italic; }
    textarea { width: 100%; font-family: monospace; }
    .search-input { width: 70%; max-width: 500px; font-family: monospace; font-size: 1rem; padding: 0.3rem; }
    hr { margin: 2rem 0; border: none; border-top: 1px solid #000; }
    details { border: 1px solid #000; margin-top: 0.5rem; padding: 0.3rem 0.5rem; }
    details table { margin-top: 0.3rem; }
    summary { cursor: pointer; font-weight: bold; }
    summary.summary-row { display: flex; justify-content: space-between; align-items: baseline; gap: 1rem; }
    summary.summary-row .summary-count { flex-shrink: 0; white-space: nowrap; font-weight: normal; }
    nav.tabs { display: flex; gap: 0; border-bottom: 1px solid #000; margin-bottom: 1.5rem; }
    nav.tabs a { text-decoration: none; padding: 0.5rem 1rem; border: 1px solid #000; border-bottom: none;
                 margin-right: 0.3rem; color: #000; }
    nav.tabs a.active { font-weight: bold; background: #000; color: #fff; }
    nav.subtabs { display: flex; gap: 0; border-bottom: 1px solid #666; margin: 0.5rem 0 1.2rem; }
    nav.subtabs button { font-family: monospace; font-size: 0.95rem; cursor: pointer; text-decoration: none;
                          padding: 0.35rem 0.8rem; border: 1px solid #666; border-bottom: none;
                          margin-right: 0.3rem; color: #000; background: #fff; }
    nav.subtabs button.active { font-weight: bold; background: #666; color: #fff; }
    .search-tab-panel[hidden] { display: none; }
    .instrument-search-controls { display: flex; gap: 0.6rem; flex-wrap: wrap; align-items: center; }
    .instrument-search-controls select { font-family: monospace; padding: 0.3rem; min-width: 280px; }
    .site-header { display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 0.3rem; margin-bottom: 1.5rem; text-align: center; }
    .site-header h1 { margin: 0; }
    .logo-placeholder { flex-shrink: 0; height: 110px; width: auto; object-fit: contain; order: -1; }
    .radial-form { display: inline-block; margin: 0.3rem 0; }
    label.unmatched-toggle { margin-left: 0.6rem; font-size: 0.95rem; }
    .caveat-tip { text-decoration: underline; cursor: help; }
    p.caveat-text { max-width: 700px; }
    details.advanced-search { max-width: 700px; }
    details.advanced-search summary { font-size: 1rem; }
    .advanced-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
                      gap: 0.6rem 1rem; margin: 0.6rem 0; }
    .advanced-grid label { display: flex; flex-direction: column; gap: 0.2rem; font-size: 0.9rem; }
    .advanced-grid select, .advanced-grid input { font-family: monospace; padding: 0.2rem; }
    .adv-source-picker { margin: 0.6rem 0; font-size: 0.9rem; }
    .adv-source-controls { display: flex; gap: 0.4rem; flex-wrap: wrap; margin-top: 0.2rem; }
    .adv-source-controls input, .adv-source-controls select { font-family: monospace; padding: 0.2rem; }
    .adv-source-controls input { flex: 1 1 160px; }
    .adv-source-controls select { flex: 2 1 260px; min-width: 0; }
    ul.adv-source-list { list-style: none; padding: 0; margin: 0.4rem 0; display: flex; flex-wrap: wrap; gap: 0.3rem; }
    ul.adv-source-list li { border: 1px solid #666; padding: 0.1rem 0.2rem 0.1rem 0.5rem; font-family: monospace; }
    .adv-source-remove { border: none; background: none; cursor: pointer; font-size: 1rem; padding: 0 0.2rem; }
    form.batch-download { margin: 0.8rem 0; }
    .site-footer { display: flex; flex-direction: column; align-items: center; gap: 0.3rem;
                    margin-top: 3rem; padding-top: 1rem; border-top: 1px solid #000;
                    text-align: center; font-size: 0.85rem; }
    .site-footer .gsu-logo { height: 90px; width: auto; }
    .job-hunt-note { margin: 0.5rem 0 0; font-size: 0.8rem; }
    @media (min-width: 1400px) {
      .job-hunt-note { position: fixed; left: 0.75rem; bottom: 0.75rem; max-width: 220px; margin: 0;
                       padding: 0.4rem 0.6rem; border: 1px solid #000; background: #fff; text-align: left; z-index: 1000; }
    }
"""

PAGE_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer</title>
  <style>""" + SHARED_STYLE + """
    #wavelength-plot { width: 100%; margin-top: 0.5rem; }
    .spectrum-row { display: flex; gap: 1.5rem; flex-wrap: wrap; align-items: flex-start; margin-top: 0.5rem; }
    .spectrum-panel { flex: 3 1 480px; min-width: 0; }
    .wavelength-panel { flex: 2 1 320px; min-width: 0; }
    .spectrum-controls { display: flex; gap: 0.5rem; flex-wrap: wrap; align-items: center; margin-bottom: 0.4rem; }
    .spectrum-controls select { font-family: monospace; padding: 0.2rem; }
    #spectrum-instrument-select { flex: 1 1 220px; }
    #spectrum-epoch-select { flex: 1 1 160px; }
    #spectrum-viewer-plot { width: 100%; }
    #spectrum-viewer-note:empty { display: none; }
    /* Table coordinates carry both formats; .sexagesimal on <html> (set by
       the toggle, remembered per browser) picks which one shows. */
    .c-sex { display: none; }
    html.sexagesimal .c-sex { display: inline; }
    html.sexagesimal .c-deg { display: none; }
    .coord-toggle { font-size: 0.85em; }
    .coord-toggle a[aria-pressed="true"] { font-weight: bold; text-decoration: none; color: inherit; }
  </style>
  <script>
    try { if (localStorage.getItem('coordFormat') === 'sexagesimal') document.documentElement.classList.add('sexagesimal'); } catch (e) {}
    function setCoordFormat(fmt) {
      document.documentElement.classList.toggle('sexagesimal', fmt === 'sexagesimal');
      try { localStorage.setItem('coordFormat', fmt); } catch (e) {}
      document.querySelectorAll('.coord-toggle a').forEach(function(a) {
        a.setAttribute('aria-pressed', a.dataset.fmt === fmt ? 'true' : 'false');
      });
      return false;
    }
    document.addEventListener('DOMContentLoaded', function() {
      setCoordFormat(document.documentElement.classList.contains('sexagesimal') ? 'sexagesimal' : 'degrees');
    });
  </script>
  {% macro coord_toggle() -%}
  <span class="coord-toggle">Coordinates:
    <a href="#" data-fmt="degrees" onclick="return setCoordFormat('degrees')">degrees</a> |
    <a href="#" data-fmt="sexagesimal" onclick="return setCoordFormat('sexagesimal')">sexagesimal</a></span>
  {%- endmacro %}
  {% macro ra_cell(v) %}<span class="c-deg">{{ "%.5f"|format(v) }}</span><span class="c-sex">{{ v|ra_hms }}</span>{% endmacro %}
  {% macro dec_cell(v) %}<span class="c-deg">{{ "%.5f"|format(v) }}</span><span class="c-sex">{{ v|dec_dms }}</span>{% endmacro %}
  {% if wavelength_chart %}<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>{% endif %}
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>""" + NAV_HTML + """
  <p class="note">A numeric search is read as a Gaia source_id or Bright Star Catalogue (HR) number. While I tried my best, completeness and accuracy are never guaranteed. If you expected records that don't appear, try the "Search unmatched records" option.</p>
  <p class="note">Under active development — file bugs or feature requests <a href="https://github.com/zachway/spectra_pointer">on GitHub</a> or email zway1 [at] gsu.edu.</p>
  {% set data_size = data_download_size() %}
  <p class="note">Please don't hammer this page with AI queries. All of the data can be downloaded{% if data_size %} (totaling {{ data_size }}){% endif %} <a href="https://astro.gsu.edu/~way/spectra_data/">here</a>.</p>

  <nav class="subtabs">
    <button type="button" data-tab="star" class="{{ 'active' if active_search_tab == 'star' else '' }}">Star search</button>
    <button type="button" data-tab="batch" class="{{ 'active' if active_search_tab == 'batch' else '' }}">Batch search</button>
    <button type="button" data-tab="instrument" class="{{ 'active' if active_search_tab == 'instrument' else '' }}">Instrument search</button>
    <button type="button" data-tab="overlap" class="{{ 'active' if active_search_tab == 'overlap' else '' }}">Overlap search</button>
  </nav>

  {#- The advanced-search panel is shared by the Star and Batch tabs: rendered
      once, into whichever of their .adv-slot divs matches the active tab, and
      moved between them by the tab-switching script at the bottom, so picks
      carry over when switching tabs. Every field carries form="star-form" (so
      it submits with the star/radial search wherever it sits in the DOM); the
      batch form copies them in on submit instead -- see its own script. -#}
  {% set adv_slot = "batch" if active_search_tab == "batch" else "star" %}
  {% macro advanced_panel() %}
    <details class="advanced-search" id="advanced-search"{{ " open" if adv_pairs else "" }}>
      <summary>Advanced search</summary>
      <p class="note">Narrows the star, sky-position, and batch searches to specific archives/instruments,
        a resolving-power range, a wavelength range, and/or a reduction status.</p>
      <div class="adv-source-picker">
        <label for="adv-source-select">Archives / instruments</label>
        <div class="adv-source-controls">
          <input type="search" id="adv-source-filter" placeholder="Filter list, e.g. HARPS" aria-label="Filter archives and instruments">
          <select id="adv-source-select">
            <option value="">Pick an archive or instrument…</option>
            {% for arc in overlap_side_options %}
            <optgroup label="{{ arc.display_name }}">
              <option value="{{ arc.archive_code }}">{{ arc.display_name }} — all instruments</option>
              {% for inst in arc.instruments %}
              <option value="{{ arc.archive_code }}::{{ inst }}">{{ archive_instrument_label(arc.display_name, inst) }}</option>
              {% endfor %}
            </optgroup>
            {% endfor %}
          </select>
          <button type="button" id="adv-source-add">Add to list</button>
        </div>
        <ul id="adv-source-list" class="adv-source-list">
          {% for s in adv_sources %}
          <li><span>{{ s.label }}{% if s.instrument is none %} — all instruments{% endif %}</span>
            <input type="hidden" name="adv_source" value="{{ s.value }}" form="star-form">
            <button type="button" class="adv-source-remove" aria-label="Remove">&times;</button></li>
          {% endfor %}
        </ul>
        <p class="note" id="adv-source-empty"{{ " hidden" if adv_sources else "" }}>No archives or instruments
          picked -- all of them count. Add several to match holdings from any of them.</p>
      </div>
      <div class="advanced-grid">
        <label>Reduction status
          <select name="adv_reduction" id="adv-reduction" form="star-form">
            <option value="">Any</option>
            {% for choice in reduction_status_choices %}
            <option value="{{ choice }}"{{ " selected" if adv_reduction == choice else "" }}>{{ choice|capitalize }}</option>
            {% endfor %}
          </select>
        </label>
        <label>Resolving power (R) min
          <input type="number" name="adv_res_min" id="adv-res-min" value="{{ adv_res_min }}" placeholder="e.g. 20000" form="star-form">
        </label>
        <label>Resolving power (R) max
          <input type="number" name="adv_res_max" id="adv-res-max" value="{{ adv_res_max }}" placeholder="e.g. 100000" form="star-form">
        </label>
        <label>Wavelength min (nm)
          <input type="number" name="adv_wave_min" id="adv-wave-min" value="{{ adv_wave_min }}" placeholder="e.g. 380" form="star-form">
        </label>
        <label>Wavelength max (nm)
          <input type="number" name="adv_wave_max" id="adv-wave-max" value="{{ adv_wave_max }}" placeholder="e.g. 900" form="star-form">
        </label>
      </div>
      <p class="note">How the wavelength and resolving-power min/max are applied:
        <span class="caveat-tip" tabindex="0" title="A holding matches if its instrument's published range overlaps yours at all, endpoints included -- so min 500 / max 600 nm returns a 400-600 nm instrument, and a 590-900 nm one too. It does not require the instrument to cover your whole range, or to sit entirely inside it. Leave min or max blank for no limit on that side. The range is the instrument's published envelope across all its modes, not what one particular spectrum covers. Instruments with no published range on file are left out whenever a min or max is set. Resolving power works the same way.">hover/click for details</span></p>
      <p class="note">Resolving powers are hand-compiled per-instrument typical values from published specs
        (often spanning several gratings/modes), not per-observation measurements. Treat a match as approximate;
        see the <a href="/instruments">Instruments</a> tab for each instrument's full range.</p>
    </details>
  {% endmacro %}

  <div id="tab-star" class="search-tab-panel"{{ "" if active_search_tab == "star" else " hidden" }}>
  <form method="get" action="/" id="star-form">
    <input type="text" name="q" class="search-input" placeholder="Gaia DR4 source_id (or DR3, see below) or star name, e.g. Proxima Centauri" value="{{ query or '' }}" autofocus>
    <button type="submit" name="mode" value="name">Search</button>
    {% if dr4_search_available %}
    <label class="unmatched-toggle" title="DR4 is the default. A number that isn't a tracked DR4 id is tried as a DR3 id (or HR number) next; choose DR3 to read it only as DR3.">
      source_ids are Gaia
      <select name="dr">
        <option value="dr4"{{ " selected" if gaia_release == "dr4" else "" }}>DR4</option>
        <option value="dr3"{{ " selected" if gaia_release == "dr3" else "" }}>DR3</option>
      </select>
    </label>
    {% endif %}
    <label class="unmatched-toggle">
      <input type="checkbox" name="resolve_only" value="1"{{ " checked" if resolve_only else "" }}>
      Resolve coordinates only (skips the records lookup below)
    </label>

    <p class="note">Or search by sky position:</p>
    <div class="radial-form">
      <input type="text" name="ra" placeholder="RA (deg or hh:mm:ss)" title="Decimal degrees, or sexagesimal hours: 12:34:56.7, 12 34 56.7 or 12h34m56.7s" value="{{ ra or '' }}" size="18">
      <input type="text" name="dec" placeholder="Dec (deg or &plusmn;dd:mm:ss)" title="Decimal degrees, or sexagesimal: -05:06:07, -05 06 07 or -5d06m07s" value="{{ dec or '' }}" size="18">
      <input type="text" name="radius" placeholder="Radius (arcmin, default {{ '%g'|format(5) }})" value="{{ radius or '' }}" size="20">
      <button type="submit" name="mode" value="radius">Search radius</button>
      <label class="unmatched-toggle">
        <input type="checkbox" name="search_unmatched" value="1"{{ " checked" if search_unmatched else "" }}>
        Search unmatched records (<span class="caveat-tip" tabindex="0" title="Includes records not confidently matched to a known star (see Match status), alongside matched ones. Slower -- scans much more data. Names/positions are exactly as reported by the archive, unverified, and can be inaccurate for skipped/needs-review rows.">hover/click for caveats</span>)
      </label>
    </div>

    <div class="adv-slot" data-adv-slot="star">{% if adv_slot == "star" %}{{ advanced_panel() }}{% endif %}</div>
  </form>
  <script>
    // On DOMContentLoaded, not inline: the advanced-search panel (which has
    // a .caveat-tip of its own) may sit in the batch tab's slot further
    // down the page than this script.
    document.addEventListener('DOMContentLoaded', function() {
      // .caveat-tip spans can live inside a checkbox <label> (see
      // "Search unmatched records" above) -- clicking anywhere in a
      // <label>, including this span, normally toggles its checkbox.
      // preventDefault() here stops that default action, so a click reveals
      // the caveat text instead of silently checking the box.
      document.querySelectorAll('.caveat-tip').forEach(function(span) {
        var note = document.createElement('p');
        note.className = 'note caveat-text';
        note.textContent = span.getAttribute('title');
        note.hidden = true;
        (span.closest('label') || span.closest('p') || span).insertAdjacentElement('afterend', note);
        function toggle(e) {
          e.preventDefault();
          e.stopPropagation();
          note.hidden = !note.hidden;
        }
        span.addEventListener('click', toggle);
        span.addEventListener('keydown', function(e) {
          if (e.key === 'Enter' || e.key === ' ') toggle(e);
        });
      });
    });
  </script>

  {% if radial_searched %}
    {% if radial_error %}
      <p class="error">Error: {{ radial_error }}</p>
    {% else %}
      <p>{{ radial_results|length }} {{ "record" if search_unmatched else "star" }}{{ "s" if radial_results|length != 1 else "" }} found within {{ '%g'|format(radius_display|float) }}&#39; of {% if radial_center %}RA {{ "%.5f"|format(radial_center[0]) }}, Dec {{ "%.5f"|format(radial_center[1]) }} ({{ radial_center[0]|ra_hms }}, {{ radial_center[1]|dec_dms }}){% else %}RA {{ ra }}, Dec {{ dec }}{% endif %}{% if adv_active %} matching the advanced search filters{% endif %}.
        {% if radial_results %} <a href="?ra={{ ra|urlencode }}&amp;dec={{ dec|urlencode }}&amp;radius={{ radius_display }}{% if search_unmatched %}&amp;search_unmatched=1{% endif %}{% if adv_active %}&amp;{{ adv_query }}{% endif %}&amp;format=csv">Download as CSV</a>{% endif %}
      </p>
      {% if radial_results %}
      <p>{{ coord_toggle() }}</p>
      <table{% if search_unmatched %} class="compact"{% endif %}>
        {% if search_unmatched %}
        <tr><th>Archive</th><th>Reported name</th><th>RA</th><th>Dec</th><th title="Separation from the searched position">Sep.</th><th>Date</th><th>Match status</th><th>Reduction</th><th title="The archive's own proposal/programme identifier for this observation, where the archive reports one">Program</th><th title="yes: the link downloads the spectrum file itself; no: it opens a page on the archive's site you have to go through first">Direct download</th><th>Link</th></tr>
        {% for r in radial_results %}
        <tr>
          <td>{{ r.archive_display_name }}</td>
          <td>{{ r.raw_target_name or "—" }}</td>
          <td>{{ ra_cell(r.raw_ra) }}</td>
          <td>{{ dec_cell(r.raw_dec) }}</td>
          <td>{{ '%.1f"'|format(r.sep_arcsec) }}</td>
          <td style="white-space: nowrap">{{ r.obs_date or "—" }}</td>
          <td>{{ r.match_status }}</td>
          <td>{{ r.reduction_status or "—" }}</td>
          <td>{{ r.program_id or "—" }}</td>
          <td>{{ r.direct_download or "—" }}</td>
          <td>{% if r.archive_url %}<a href="{{ r.archive_url }}" target="_blank" rel="noopener">open</a>{% else %}—{% endif %}</td>
        </tr>
        {% endfor %}
        {% else %}
        <tr><th>Star</th><th>RA</th><th>Dec</th><th>Separation</th><th>G mag</th>{% if adv_active %}<th>Matched holdings</th>{% endif %}</tr>
        {% for r in radial_results %}
        <tr>
          <td><a href="?{{ r.search_q }}">{{ r.known_as }}</a></td>
          <td>{{ ra_cell(r.ra) }}</td>
          <td>{{ dec_cell(r.dec) }}</td>
          <td>{{ '%.1f"'|format(r.sep_arcsec) }}</td>
          <td>{{ r.phot_g_mean_mag if r.phot_g_mean_mag is not none else "—" }}</td>
          {% if adv_active %}<td>{{ r.adv_matches|join(", ") }}</td>{% endif %}
        </tr>
        {% endfor %}
        {% endif %}
      </table>
      {% endif %}
    {% endif %}
  {% endif %}

  {% if resolved_source_id %}
    <p>"{{ query }}" resolved via SIMBAD to Gaia DR3 source_id {{ resolved_source_id }}.</p>
  {% endif %}
  {% if lookup_note %}
    <p class="note">{{ lookup_note }}</p>
  {% endif %}

  {% if error %}
    <p class="error">Error: {{ error }}</p>
    {% if error_ra is not none and error_dec is not none %}
    <p>Gaia DR3 position: RA {{ "%.5f"|format(error_ra) }}, Dec {{ "%.5f"|format(error_dec) }}
      ({{ error_ra|ra_hms }}, {{ error_dec|dec_dms }})
      &middot; <a href="/?ra={{ "%.6f"|format(error_ra) }}&amp;dec={{ "%.6f"|format(error_dec) }}&amp;mode=radius">search this position</a></p>
    {% endif %}
  {% endif %}

  {% if star %}
    <dl>
      {% if star.gaia_source_id is not none %}
      {% if dr4_search_available %}
      <dt>Gaia DR4 source_id</dt><dd>
        {%- if star.gaia_dr4_source_id -%}
          {{ star.gaia_dr4_source_id }}{% if star.dr4_match_status == "split" %} <span class="note">(DR4 resolves this DR3 source into {{ star.dr4_n_probable }} sources; this is the closest in brightness)</span>{% endif %}
        {%- elif star.dr4_match_status == "merged" -%}
          — <span class="note">(DR4 merges this source with another tracked star, which carries the DR4 id)</span>
        {%- elif star.dr4_match_status in ("no_probable_match", "no_counterpart") -%}
          — <span class="note">(no probable DR4 counterpart in ESA's DR3–DR4 cross-match)</span>
        {%- else -%}
          —
        {%- endif -%}
      </dd>
      {% endif %}
      <dt>Gaia DR3 source_id</dt><dd>{{ star.gaia_source_id }}</dd>
      <dt>SIMBAD</dt><dd><a href="{{ simbad_web_url('sim-id', 'Ident=Gaia+DR3+' ~ star.gaia_source_id) }}" target="_blank" rel="noopener">open</a></dd>
      {% elif star.gaia_dr4_source_id %}
      <dt>Gaia DR4 source_id</dt><dd>{{ star.gaia_dr4_source_id }} <span class="note">(new in Gaia DR4: no DR3 counterpart in ESA's DR3–DR4 cross-match)</span></dd>
      <dt>Gaia DR3 source_id</dt><dd>—</dd>
      <dt>SIMBAD</dt><dd><a href="{{ simbad_web_url('sim-coo', 'Coord=' ~ ('%.6f'|format(star.ra)) ~ '+' ~ ('%.6f'|format(star.dec)) ~ '&Radius=5&Radius.unit=arcsec') }}" target="_blank" rel="noopener">search around this position</a></dd>
      {% else %}
      <dt>Gaia source_id</dt><dd>— (no credible Gaia counterpart; tracked via Bright Star Catalogue HR {{ star.bsc_hr_number }})</dd>
      <dt>SIMBAD</dt><dd><a href="{{ simbad_web_url('sim-id', 'Ident=HR+' ~ star.bsc_hr_number) }}" target="_blank" rel="noopener">open</a></dd>
      {% endif %}
      <dt>ESASky</dt><dd><a href="https://sky.esa.int/esasky/?target={{ "%.6f"|format(star.ra) }}%20{{ "%.6f"|format(star.dec) }}&amp;fov=0.2&amp;hips=DSS2+color&amp;cooframe=J2000&amp;sci=true&amp;lang=en" target="_blank" rel="noopener">open</a></dd>
      <dt>RA, Dec</dt><dd>{{ "%.6f"|format(star.ra) }}, {{ "%.6f"|format(star.dec) }}
        ({{ star.ra|ra_hms }}, {{ star.dec|dec_dms }})
        {%- if star.astrometry_release in ("dr3", "dr4") and star.ref_epoch is not none %}
        <span class="note">(Gaia {{ star.astrometry_release | upper }}, epoch J{{ "%.1f"|format(star.ref_epoch) }})</span>
        {%- endif %}</dd>
      <dt>G mag</dt><dd>{{ star.phot_g_mean_mag if star.phot_g_mean_mag is not none else "—" }}</dd>
      <dt>Gaia XP continuous</dt><dd>{{ "yes" if star.has_xp_continuous else "no" }}</dd>
      {% if not resolve_only %}
      <dt>Total spectra</dt><dd>{{ "{:,}".format(holdings_total) }}</dd>
      {% endif %}
      <dt>Known as</dt><dd>{{ (star.name_aliases | join(", ")) if star.name_aliases else (star.input_name or "—") }}</dd>
    </dl>

    {% if wavelength_chart %}
      <h3>Spectra</h3>
      <div class="spectrum-row">
        <div class="spectrum-panel">
          <div class="spectrum-controls">
            <select id="spectrum-instrument-select">
              <option value="">Select an instrument…</option>
              {% for g in spectrum_groups %}
              <option value="{{ loop.index0 }}">{{ g.label }} ({{ g.options|length }})</option>
              {% endfor %}
            </select>
            <select id="spectrum-epoch-select" disabled>
              <option value="">Select an instrument first…</option>
            </select>
            <button type="button" id="spectrum-add">Add to plot</button>
            <button type="button" id="spectrum-clear">Clear plot</button>
            <label><input type="checkbox" id="spectrum-continuum"> Continuum fit (experimental)</label>
          </div>
          <div id="spectrum-viewer-plot"></div>
          <p id="spectrum-viewer-note" class="note"></p>
        </div>
        <div class="wavelength-panel">
          <p class="note">Each bar is one archive/instrument's published wavelength range, packed onto as few rows as possible -- hover a bar for its name and resolving power.</p>
          <div id="wavelength-plot"></div>
        </div>
      </div>
      <script>
        (function() {
          // Both plots share one height -- the spectrum viewer is the
          // reference (a fixed, readable size for a line plot); the
          // wavelength-coverage bar chart is fit to match it rather than
          // growing with however many archives this star has.
          var SPECTRUM_PANEL_HEIGHT = 420;
          var PALETTE = ['#2a78d6', '#eb6834', '#1baf7a', '#c0392b', '#8e44ad', '#16a085', '#d4ac0d', '#7f8c8d'];
          var SPECTRUM_GROUPS = {{ spectrum_groups | tojson }};

          var instrumentSelect = document.getElementById('spectrum-instrument-select');
          var epochSelect = document.getElementById('spectrum-epoch-select');
          instrumentSelect.addEventListener('change', function() {
            epochSelect.innerHTML = '';
            if (!instrumentSelect.value) {
              var placeholder = document.createElement('option');
              placeholder.value = '';
              placeholder.textContent = 'Select an instrument first…';
              epochSelect.appendChild(placeholder);
              epochSelect.disabled = true;
              return;
            }
            var group = SPECTRUM_GROUPS[instrumentSelect.value];
            group.options.forEach(function(opt) {
              var el = document.createElement('option');
              el.value = opt.id;
              el.textContent = opt.label;
              epochSelect.appendChild(el);
            });
            epochSelect.disabled = false;
          });

          var bars = {{ wavelength_chart.bars | tojson }};
          var nRows = {{ wavelength_chart.n_rows }};
          var trace = {
            type: 'bar',
            orientation: 'h',
            base: bars.map(function(b) { return b.wave_min; }),
            x: bars.map(function(b) { return b.wave_max - b.wave_min; }),
            y: bars.map(function(b) { return b.row; }),
            width: 0.7,
            marker: { color: bars.map(function(b) { return b.color; }) },
            hovertext: bars.map(function(b) {
              return b.label + '<br>' + b.resolving_power + '<br>' +
                b.wave_min + '–' + b.wave_max + ' nm';
            }),
            hoverinfo: 'text',
            showlegend: false,
          };
          Plotly.newPlot('wavelength-plot', [trace], {
            barmode: 'overlay',
            height: SPECTRUM_PANEL_HEIGHT,
            margin: { l: 8, r: 8, t: 4, b: 48 },
            xaxis: { title: { text: 'Wavelength (nm)', standoff: 12 }, type: 'log', automargin: true },
            yaxis: { visible: false, range: [-0.7, nRows - 0.3] },
          }, { responsive: true, displayModeBar: false });

          // Spectrum viewer: starts as an empty flux-vs-wavelength plot: no
          // data fetched until the user picks an instrument and clicks "Add
          // to plot" -- matches the fetch-only-on-click discipline the rest
          // of this feature is built around. Several holdings can be added
          // to the same plot for comparison; plotted[] tracks what's on it
          // (by holding_id) so re-adding the same one is a no-op.
          var plotted = []; // [{id, result}]

          function emptyPlot() {
            Plotly.newPlot('spectrum-viewer-plot', [], {
              height: SPECTRUM_PANEL_HEIGHT,
              margin: { t: 20 },
              xaxis: { title: 'Wavelength (Å)' },
              yaxis: { title: 'Scaled Flux' },
            }, { responsive: true });
          }
          emptyPlot();

          var LEGEND_MAX_CHARS = 28;
          function truncate(s) {
            return s.length > LEGEND_MAX_CHARS ? s.slice(0, LEGEND_MAX_CHARS - 1) + '…' : s;
          }

          // Median normalization keeps the *typical* flux near 1, but
          // doesn't clip outliers -- one cosmic ray or bad pixel at, say,
          // 40x the median would still dominate Plotly's default autorange
          // and squash the real spectrum flat near the bottom of the plot.
          // Fits the real data as usual (with a little padding) but never
          // lets either bound exceed +-cap -- a genuine outlier just draws
          // off-screen instead of ruining the scale for everything else on
          // the plot. Continuum-normalized flux is dimensionless and
          // centered on ~1, not the same axis at all, so it gets a tighter
          // cap than raw scaled flux.
          function yRangeCapped(traces, continuumNormalized) {
            var cap = continuumNormalized ? 3 : 5;
            var lo = Infinity, hi = -Infinity;
            traces.forEach(function(t) {
              (t.y || []).forEach(function(v) {
                if (typeof v === 'number' && isFinite(v)) {
                  if (v < lo) lo = v;
                  if (v > hi) hi = v;
                }
              });
            });
            if (!isFinite(lo) || !isFinite(hi)) { return [-cap, cap]; }
            lo = Math.max(lo, -cap);
            hi = Math.min(hi, cap);
            var pad = Math.max((hi - lo) * 0.08, 0.05);
            return [Math.max(lo - pad, -cap), Math.min(hi + pad, cap)];
          }

          function render() {
            var traces = [];
            var families = {};
            // Every archive's flux/uncertainty already arrives pre-scaled
            // by a live, per-spectrum factor (webapp.spectrum_viewer.
            // _apply_display_scale: 1/median(|flux|), computed fresh per
            // fetch, not a precomputed per-archive constant) -- one shared
            // linear "Scaled Flux" axis for everything, no per-unit axis
            // juggling. Not a claim of physical
            // comparability (flux_unit_family below still tracks that
            // separately for the note) -- just a display convenience so a
            // multi-instrument overlay is legible without a forest of
            // hidden axes.
            plotted.forEach(function(entry, i) {
              var result = entry.result;
              families[result.flux_unit_family] = true;
              var color = PALETTE[i % PALETTE.length];
              // Segments sharing the same computed name only get ONE
              // legend entry -- most archives have 1-3 genuinely distinct
              // segments (DESI's B/R/Z, lamost_mrs's blue/red) where every
              // one is worth its own legend line, but the two CARMENES
              // archives return one segment per echelle order (28-61 of
              // them) all sharing the same label on purpose -- without
              // this, that's 28-61 near-identical legend entries per
              // spectrum plotted. The trace itself (and its uncertainty
              // band) still renders for every segment either way; only the
              // legend visibility collapses.
              var seenNames = {};
              result.segments.forEach(function(seg) {
                if (seg.uncertainty) {
                  // Missing points arrive as null (see spectrum_viewer's
                  // _nan_to_none) -- null - u would be a spike at -u, not a gap.
                  var lower = seg.flux.map(function(f, j) { var u = seg.uncertainty[j]; return (f === null || u === null) ? null : f - u; });
                  var upper = seg.flux.map(function(f, j) { var u = seg.uncertainty[j]; return (f === null || u === null) ? null : f + u; });
                  traces.push({ x: seg.wavelength, y: lower, mode: 'lines', line: { width: 0 },
                                showlegend: false, hoverinfo: 'skip' });
                  traces.push({ x: seg.wavelength, y: upper, mode: 'lines', line: { width: 0 }, fill: 'tonexty',
                                fillcolor: color + '22', showlegend: false, hoverinfo: 'skip' });
                }
                // entry.label already names the instrument (and, via
                // epochLabel, the date) -- only append the segment label
                // too when an archive actually has more than one segment
                // (DESI's B/R/Z, lamost_mrs's blue/red), otherwise it's
                // just a redundant repeat. Legend text is truncated
                // (confirmed live: long labels were eating most of the
                // plot's width) -- hovertemplate keeps the full name and
                // the ORIGINAL (pre-scaling) unit + the scale factor
                // applied, so the real value is still one hover away.
                var fullName = result.segments.length > 1 ? entry.label + ' (' + seg.label + ')' : entry.label;
                var showInLegend = !seenNames[fullName];
                seenNames[fullName] = true;
                var hoverY = result.continuum_normalized
                  ? '%{y} (flux / continuum)'
                  : '%{y} scaled flux<br>(' + result.flux_unit + ' × ' + result.flux_scale_factor.toPrecision(3) + ')';
                traces.push({
                  x: seg.wavelength, y: seg.flux, mode: 'lines', showlegend: showInLegend,
                  name: truncate(fullName), line: { color: color, width: 1.2 },
                  hovertemplate: fullName + '<br>%{x} ' + result.wavelength_unit + ', ' + hoverY + '<extra></extra>',
                });
              });
            });
            // All currently plotted spectra share one continuum-normalized
            // state -- the checkbox toggle refetches everything already on
            // the plot (see its change handler below) rather than allowing
            // a mix of scaled-flux and continuum-normalized traces sharing
            // one axis, which wouldn't mean anything as an overlay.
            // The fit can fail per spectrum (confirmed live: every Spitzer/IRS
            // order raises an alpha_shape error -- 60-110 points per order),
            // and the server reports that only as continuum_normalized=false.
            // One such spectrum used to flip the whole plot's note and axis
            // back to the median-scaled wording while the checkbox stayed
            // ticked. Track fitted vs. unfitted separately and say so.
            var continuumRequested = document.getElementById('spectrum-continuum').checked;
            var fitted = plotted.filter(function(e) { return e.result.continuum_normalized; });
            var unfitted = plotted.filter(function(e) { return !e.result.continuum_normalized; });
            var continuumNormalized = fitted.length > 0;
            if (continuumNormalized) {
              var allX = [].concat.apply([], fitted.map(function(e) {
                return [].concat.apply([], e.result.segments.map(function(s) { return s.wavelength; }));
              }));
              traces.push({ x: [Math.min.apply(null, allX), Math.max.apply(null, allX)], y: [1, 1],
                            mode: 'lines', name: 'continuum', showlegend: false,
                            line: { color: '#888', width: 1, dash: 'dash' }, hoverinfo: 'skip' });
            }
            var familyCount = Object.keys(families).length;
            var xTitle = plotted.length ? 'Wavelength (' + plotted[0].result.wavelength_unit + ')' : 'Wavelength (Å)';
            Plotly.newPlot('spectrum-viewer-plot', traces, {
              height: SPECTRUM_PANEL_HEIGHT,
              margin: { t: 20, b: 90 },
              xaxis: { title: xTitle },
              yaxis: { title: continuumNormalized
                         ? (unfitted.length ? 'Flux (continuum-normalized where fit)' : 'Continuum-Normalized Flux')
                         : 'Scaled Flux',
                       range: yRangeCapped(traces, continuumNormalized) },
              hovermode: 'closest',
              legend: { font: { size: 10 }, orientation: 'h', x: 0, y: -0.22, yanchor: 'top' },
            }, { responsive: true });

            var noteEl = document.getElementById('spectrum-viewer-note');
            var unfittedNames = unfitted.slice(0, 3).map(function(e) { return e.label; }).join(', ')
              + (unfitted.length > 3 ? ', +' + (unfitted.length - 3) + ' more' : '');
            if (plotted.length && continuumNormalized) {
              noteEl.innerHTML = 'Each fitted spectrum is divided by its own fitted continuum (alpha-hull + '
                + 'local regression, experimental, via <a href="https://github.com/imedan/mdwarf_contin" '
                + 'target="_blank" rel="noopener">Ilija Medan’s mdwarf_contin</a>) -- values near 1 are '
                + 'the continuum, dips/bumps are real spectral features relative to it, not an absolute scale.'
                + (unfitted.length
                  ? ' The fit failed for ' + unfitted.length + ' of ' + plotted.length + ' plotted spectra ('
                    + unfittedNames + '), so those are shown divided by their median instead -- '
                    + 'not a continuum fit.'
                  : '');
            } else if (plotted.length && continuumRequested) {
              noteEl.textContent = 'Continuum fit was requested but failed for every plotted spectrum ('
                + unfittedNames + ') -- it needs long, stellar-continuum spectra and fails on short or '
                + 'non-stellar ones such as Spitzer/IRS orders. Showing median-normalized flux instead.';
            } else if (plotted.length) {
              noteEl.textContent = 'Each spectrum is normalized by its own median flux (see hover for '
                + 'the original unit) so everything fits one axis -- not a physical calibration.'
                + (familyCount > 1
                  ? ' Only spectra reporting the exact same flux_unit before scaling were ever on a '
                    + 'directly comparable physical scale to begin with.'
                  : '');
            } else {
              noteEl.textContent = '';
            }
          }

          var continuumCheckbox = document.getElementById('spectrum-continuum');

          function spectrumDataUrl(holdingId, confirmed) {
            var params = [];
            if (confirmed) { params.push('confirm=1'); }
            if (continuumCheckbox.checked) { params.push('continuum=1'); }
            return '/spectrum/' + holdingId + '/data' + (params.length ? '?' + params.join('&') : '');
          }

          function addToPlot(holdingId, label, confirmed) {
            var noteEl = document.getElementById('spectrum-viewer-note');
            noteEl.textContent = 'Loading…';
            var url = spectrumDataUrl(holdingId, confirmed);
            fetch(url).then(function(r) { return r.json(); }).then(function(data) {
              if (data.ok) {
                plotted.push({ id: holdingId, label: label, result: data.result });
                noteEl.textContent = '';
                render();
              } else if (data.needs_confirm) {
                noteEl.innerHTML = '';
                var warn = document.createElement('span');
                warn.textContent = 'This archive’s spectrum files run large'
                  + (data.size_hint ? ' (typically ' + data.size_hint + ')' : '') + '. ';
                var btn = document.createElement('button');
                btn.type = 'button';
                btn.textContent = 'Load anyway';
                btn.onclick = function() { addToPlot(holdingId, label, true); };
                noteEl.appendChild(warn);
                noteEl.appendChild(btn);
              } else {
                noteEl.textContent = 'Could not display this spectrum: ' + data.error;
              }
            }).catch(function(err) {
              noteEl.textContent = 'Could not reach the server: ' + err;
            });
          }

          document.getElementById('spectrum-add').addEventListener('click', function() {
            var holdingId = epochSelect.value;
            if (!holdingId) { return; }
            if (plotted.some(function(e) { return e.id === holdingId; })) { return; } // already on the plot
            var shortLabel = SPECTRUM_GROUPS[instrumentSelect.value].short_label;
            var epochLabel = epochSelect.options[epochSelect.selectedIndex].textContent;
            addToPlot(holdingId, shortLabel + ' · ' + epochLabel, false);
          });
          document.getElementById('spectrum-clear').addEventListener('click', function() {
            plotted = [];
            document.getElementById('spectrum-viewer-note').textContent = '';
            emptyPlot();
          });
          continuumCheckbox.addEventListener('change', function() {
            // Re-fetches everything already on the plot with the new
            // continuum state -- flux/continuum is computed server-side
            // (see webapp.spectrum_viewer._apply_continuum_normalization),
            // so toggling can't just relabel data already in the browser.
            // confirmed=true on every refetch: each of these already loaded
            // successfully once, so re-asking about a large-file warning
            // for something already on the plot would be pointless.
            if (!plotted.length) { return; }
            continuumCheckbox.disabled = true;
            var noteEl = document.getElementById('spectrum-viewer-note');
            noteEl.textContent = 'Loading…';
            Promise.all(plotted.map(function(entry) {
              return fetch(spectrumDataUrl(entry.id, true)).then(function(r) { return r.json(); }).then(function(data) {
                if (data.ok) { entry.result = data.result; }
                return data;
              });
            })).then(function(results) {
              continuumCheckbox.disabled = false;
              var failed = results.find(function(d) { return !d.ok; });
              noteEl.textContent = failed ? ('Could not display this spectrum: ' + failed.error) : '';
              render();
            }).catch(function(err) {
              continuumCheckbox.disabled = false;
              noteEl.textContent = 'Could not reach the server: ' + err;
            });
          });
        })();
      </script>
    {% endif %}

    {% if adv_active and holdings %}
      <p class="note">Showing {{ holdings_shown }} of {{ holdings_total }} observation{{ "s" if holdings_total != 1 else "" }}
        matching the advanced search filters. <a href="?{{ search_q(star) }}">Clear filters</a></p>
    {% endif %}
    {% if holdings %}
      <p><a href="?{{ search_q(star) }}{% if adv_active %}&amp;{{ adv_query }}{% endif %}&amp;format=csv">Download holdings as CSV</a></p>
      {% for g in holdings %}
      <details{% if holdings|length == 1 %} open{% endif %}>
        <summary class="summary-row">
          <span>{{ archive_instrument_label(g.display_name, g.instrument) }}{% if g.instrument and g.resolving_power != "—" %} ({{ g.resolving_power }}){% endif %}</span>
          <span class="summary-count">{{ g.observations|length }} observation{{ "s" if g.observations|length != 1 else "" }}</span>
        </summary>
        <table>
          <tr><th>Date</th><th title="The archive's own proposal/programme identifier for this observation, where the archive reports one">Program</th><th>Match</th><th>Method</th><th>Reduction</th><th title="yes: the link downloads the spectrum file itself; no: it opens a page on the archive's site you have to go through first">Direct download</th><th>Link</th></tr>
          {% for h in g.observations %}
          <tr>
            <td>{{ h.obs_date or "—" }}</td>
            <td>{{ h.program_id or "—" }}</td>
            <td>{{ h.match_status }}</td>
            <td>{{ h.match_method }}</td>
            <td>{{ h.reduction_status }}</td>
            <td>{{ h.direct_download or "—" }}</td>
            <td><a href="{{ h.archive_url }}" target="_blank" rel="noopener">open</a></td>
          </tr>
          {% endfor %}
        </table>
      </details>
      {% endfor %}
    {% elif adv_active %}
      <p>No holdings match the advanced search filters ({{ holdings_total }} total for this star).
        <a href="?{{ search_q(star) }}">Clear filters</a></p>
    {% elif resolve_only %}
      <p class="note">Coordinates only resolved above -- records were not searched.
        <a href="?{{ search_q(star) }}">Show records too</a></p>
    {% else %}
      <p>No spectroscopy holdings found for this star yet.</p>
    {% endif %}
  {% endif %}
  </div>

  <div id="tab-batch" class="search-tab-panel"{{ "" if active_search_tab == "batch" else " hidden" }}>
  <h2>Batch lookup</h2>
  {% set coords_mode = batch_kind == "coords" %}
  <form method="post" action="batch" enctype="multipart/form-data" id="batch-form">
    <p>My list contains:
      <label><input type="radio" name="kind" value="ids"{{ "" if coords_mode else " checked" }}> source_ids / star names</label>
      <label><input type="radio" name="kind" value="coords"{{ " checked" if coords_mode else "" }}> coordinates</label></p>
    <p class="note" data-batch-kind="ids"{{ " hidden" if coords_mode else "" }}>Paste or upload Gaia source_ids and/or star names, one per line. Name lookups (non-numeric)
      are capped at {{ max_name_lookups }} per batch; source_id lookups aren't. A column-header first line
      (e.g. <code>source_id</code> or <code>name</code>) is skipped. Use Advanced search below to
      count only holdings from specific archives/instruments.</p>
    <p class="note" data-batch-kind="coords"{{ "" if coords_mode else " hidden" }}>Paste or upload one position per line, RA then Dec,
      separated by a comma, tab or space: decimal degrees (<code>279.23473, 38.78369</code>) or sexagesimal with RA in hours
      (<code>18:36:56.3 +38:47:01</code>). Up to {{ "{:,}".format(batch_max_coords) }} positions per batch. A column-header first line is
      skipped. Star positions are mostly Gaia's (epoch 2016 or later), so the J2000 position of a
      fast-moving star can miss it, or land on a neighbor. Use Advanced search below to count only holdings from
      specific archives/instruments.</p>
    <textarea name="names" rows="8" placeholder="{% if coords_mode %}279.23473, 38.78369&#10;18:36:56.3 +38:47:01{% else %}4472832130942575872&#10;Proxima Centauri&#10;Barnard's Star{% endif %}">{% if coords_mode %}
{{ batch_names_text or "" }}{% endif %}</textarea>
    <p><input type="file" name="file" accept=".txt,.csv"></p>
    <div data-batch-kind="coords"{{ "" if coords_mode else " hidden" }}>
      <p><label>Radius (arcsec, max {{ '%g'|format(batch_max_radius) }})
        <input type="text" name="radius" size="8" value="{{ batch_radius or '%g'|format(batch_default_radius) }}"></label></p>
      <p><label class="unmatched-toggle" style="margin-left: 0">
        <input type="checkbox" name="search_unmatched" value="1"{{ " checked" if batch_unmatched else "" }}>
        Search unmatched records (<span class="caveat-tip" tabindex="0" title="Returns individual archive records near each position instead of stars. Includes records not confidently matched to a known star (see Match status), alongside matched ones. Names/positions are exactly as reported by the archive, unverified, and can be inaccurate for skipped/needs-review rows.">hover/click for caveats</span>)
      </label></p>
    </div>
    {% if dr4_search_available %}
    <p data-batch-kind="ids"{{ " hidden" if coords_mode else "" }}><label>source_ids are Gaia
      <select name="dr">
        <option value="dr4"{{ " selected" if gaia_release == "dr4" else "" }}>DR4</option>
        <option value="dr3"{{ " selected" if gaia_release == "dr3" else "" }}>DR3</option>
      </select></label>
      <span class="note">(with DR4, numbers that aren't a tracked DR4 id are tried as DR3; a header line naming a
        release, e.g. <code>gaia_dr3_source_id</code>, picks it by itself)</span></p>
    {% endif %}
    <div class="adv-slot" data-adv-slot="batch">{% if adv_slot == "batch" %}{{ advanced_panel() }}{% endif %}</div>
    <p>
      <button type="submit">Look up list</button>
      <button type="submit" name="format" value="csv">Look up and download CSV</button>
    </p>
  </form>
  <script>
    (function() {
      // The advanced-search panel's fields all carry form="star-form" (see
      // advanced_panel), so even while the panel sits inside this form they
      // don't submit with it. Copy their current values in as hidden
      // fields on every submit -- cleared first, so resubmitting after
      // changing the picks doesn't send stale copies too.
      var batchForm = document.getElementById('batch-form');
      if (!batchForm) return;
      // Show only the help text and options for the picked kind of list.
      var placeholders = { ids: "4472832130942575872\\nProxima Centauri\\nBarnard's Star",
                           coords: '279.23473, 38.78369\\n18:36:56.3 +38:47:01' };
      function syncKind() {
        var kind = batchForm.querySelector('input[name="kind"]:checked').value;
        batchForm.querySelectorAll('[data-batch-kind]').forEach(function(el) {
          el.hidden = el.getAttribute('data-batch-kind') !== kind;
        });
        batchForm.querySelector('textarea[name="names"]').placeholder = placeholders[kind];
      }
      batchForm.querySelectorAll('input[name="kind"]').forEach(function(r) { r.addEventListener('change', syncKind); });
      syncKind();  // browsers can restore a changed radio on reload/back
      batchForm.addEventListener('submit', function() {
        batchForm.querySelectorAll('input.adv-copy').forEach(function(el) { el.remove(); });
        document.querySelectorAll('[form="star-form"][name^="adv_"]').forEach(function(field) {
          if (!field.value) return;
          var copy = document.createElement('input');
          copy.type = 'hidden';
          copy.className = 'adv-copy';
          copy.name = field.name;
          copy.value = field.value;
          batchForm.appendChild(copy);
        });
      });
    })();
  </script>

  {% if batch_results %}
    {#- Re-POSTs the same looked-up list and filters with format=csv, so the
        results on screen can be downloaded without re-pasting/re-uploading. -#}
    <h3>Results</h3>
    <form method="post" action="batch" class="batch-download">
      <textarea name="names" hidden>
{{ batch_names_text }}</textarea>
      {% if coords_mode %}
      <input type="hidden" name="kind" value="coords">
      <input type="hidden" name="radius" value="{{ batch_radius }}">
      {% if batch_unmatched %}<input type="hidden" name="search_unmatched" value="1">{% endif %}
      {% endif %}
      <input type="hidden" name="dr" value="{{ batch_release or gaia_release }}">
      {% for name, value in adv_pairs %}<input type="hidden" name="{{ name }}" value="{{ value }}">{% endfor %}
      <button type="submit" name="format" value="csv">Download these results as CSV</button>
      <span class="note">One row per {{ "record" if batch_unmatched else "holding" }}{% if adv_active %}, filtered the same way{% endif %}.{% if not coords_mode %} Re-runs the lookup,
        so name lookups hit SIMBAD again.{% endif %}</span>
    </form>
  {% endif %}

  {% if batch_error %}
    <p class="error">Error: {{ batch_error }}</p>
  {% endif %}

  {% if batch_note %}
    <p class="note">{{ batch_note }}</p>
  {% endif %}

  {% if batch_results and coords_mode %}
    <p>{{ coord_toggle() }}</p>
    <table class="compact">
      {% if batch_unmatched %}
      <tr><th>Query</th><th>Archive</th><th>Reported name</th><th>RA</th><th>Dec</th><th title="Separation from the searched position">Sep.</th><th>Date</th><th>Match status</th><th>Reduction</th><th>Program</th><th title="download: the spectrum file itself; open: a page on the archive's site you have to go through first">Link</th></tr>
      {% for r in batch_results %}
      <tr>
        <td>{{ r.query }}</td>
        {% if r.sep_arcsec is none %}<td colspan="10">{{ r.status }}</td>{% else %}
        <td>{{ archive_instrument_label(r.archive, r.instrument, r.archive) }}</td>
        <td style="overflow-wrap: anywhere">{{ r.raw_target_name or "—" }}</td>
        <td>{{ ra_cell(r.raw_ra) }}</td>
        <td>{{ dec_cell(r.raw_dec) }}</td>
        <td>{{ '%.1f"'|format(r.sep_arcsec) }}</td>
        <td style="white-space: nowrap">{{ r.obs_date or "—" }}</td>
        <td>{{ r.match_status }}</td>
        <td>{{ r.reduction_status or "—" }}</td>
        <td style="overflow-wrap: anywhere">{{ r.program_id or "—" }}</td>
        <td>{% if r.archive_url %}<a href="{{ r.archive_url }}" target="_blank" rel="noopener">{{ "download" if r.direct_download == "yes" else "open" }}</a>{% else %}—{% endif %}</td>
        {% endif %}
      </tr>
      {% endfor %}
      {% else %}
      <tr><th>Query</th><th>Star</th><th>RA</th><th>Dec</th><th title="Separation from the searched position">Sep.</th><th>G mag</th><th>Holdings</th>{% if adv_active %}<th>Matched holdings</th>{% endif %}</tr>
      {% for r in batch_results %}
      <tr>
        <td>{{ r.query }}</td>
        {% if r.sep_arcsec is none %}<td colspan="{{ 7 if adv_active else 6 }}">{{ r.status }}</td>{% else %}
        <td><a href="/?{{ r.search_q }}">{{ r.known_as }}</a></td>
        <td>{{ ra_cell(r.ra) }}</td>
        <td>{{ dec_cell(r.dec) }}</td>
        <td>{{ '%.1f"'|format(r.sep_arcsec) }}</td>
        <td>{{ "%.2f"|format(r.phot_g_mean_mag) if r.phot_g_mean_mag is not none else "—" }}</td>
        <td>{{ r.holdings_count }}</td>
        {% if adv_active %}<td>{{ r.adv_matches|join(", ") if r.adv_matches else "—" }}</td>{% endif %}
        {% endif %}
      </tr>
      {% endfor %}
      {% endif %}
    </table>
  {% elif batch_results %}
    <table>
      <tr><th>Query</th>{% if dr4_search_available %}<th>Gaia DR4 source_id</th>{% endif %}<th>Gaia DR3 source_id</th><th>Tracked</th><th>Known as</th><th>Holdings</th>{% if adv_active %}<th>Matched holdings</th>{% endif %}</tr>
      {% for r in batch_results %}
      <tr>
        <td>{{ r.query }}</td>
        {% if dr4_search_available %}<td>{% if r.gaia_dr4_source_id %}<a href="/?q={{ r.gaia_dr4_source_id }}&amp;dr=dr4">{{ r.gaia_dr4_source_id }}</a>{% else %}—{% endif %}</td>{% endif %}
        <td>{% if r.source_id %}<a href="/?q={{ r.source_id }}&amp;dr=dr3">{{ r.source_id }}</a>{% else %}—{% endif %}</td>
        <td>{{ r.status }}</td>
        <td>{{ r.known_as or "—" }}</td>
        <td>{{ r.holdings_count if r.holdings_count is not none else "—" }}</td>
        {% if adv_active %}<td>{{ r.adv_matches|join(", ") if r.adv_matches else "—" }}</td>{% endif %}
      </tr>
      {% endfor %}
    </table>
  {% endif %}
  </div>

  <div id="tab-instrument" class="search-tab-panel"{{ "" if active_search_tab == "instrument" else " hidden" }}>
  <h2>Download by instrument</h2>
  <p class="note">Download every spectroscopy holding recorded for one archive as CSV -- metadata only
    (observation dates, match status, archive links), not the spectrum files themselves. Large archives run
    into the millions of rows; the download streams from the database rather than building the whole file in
    memory first, but it can still take a while and produce a multi-hundred-MB file for the biggest archives.</p>
  <div class="instrument-search-controls">
    <select id="instrument-search-select">
      <option value="">Select an archive…</option>
      {% for a in instrument_search_options %}
      <option value="{{ a.archive_code }}">{{ a.display_name }} ({{ "{:,}".format(a.holdings_count) }} holdings)</option>
      {% endfor %}
    </select>
    <a id="instrument-search-download" href="#">Download CSV</a>
  </div>
  <script>
    (function() {
      var select = document.getElementById('instrument-search-select');
      var link = document.getElementById('instrument-search-download');
      function update() {
        if (select.value) {
          link.href = '/instrument_holdings.csv?archive_code=' + encodeURIComponent(select.value);
          link.removeAttribute('aria-disabled');
        } else {
          link.href = '#';
          link.setAttribute('aria-disabled', 'true');
        }
      }
      link.addEventListener('click', function(e) { if (!select.value) { e.preventDefault(); } });
      select.addEventListener('change', update);
      update();
    })();
  </script>
  </div>

  <div id="tab-overlap" class="search-tab-panel"{{ "" if active_search_tab == "overlap" else " hidden" }}>
  <h2>Overlap search</h2>
  <p class="note">List every star with matched holdings in two archives or instruments. Each pick can be a whole
    archive ("all instruments") or one instrument within it, so archive-vs-archive, instrument-vs-instrument, and
    archive-vs-instrument all work. Open "Advanced" to compare more than two, either requiring a star to be in
    all of them or in any two or more of them. Only matched holdings count, same as the overlap heatmap on the
    <a href="/instruments">Instruments</a> page. Each search scans the full holdings table, so it can take
    several seconds.</p>
  <style>
    .overlap-form { max-width: 700px; }
    .overlap-row { margin: 0.3rem 0; }
    .overlap-row select { font-family: monospace; padding: 0.3rem; width: 100%; max-width: 560px; }
    .overlap-form:not(.advanced) .overlap-extra { display: none; }
    .overlap-form details { margin: 0.6rem 0; }
    .overlap-form fieldset { border: none; padding: 0; margin: 0.5rem 0 0; }
    .overlap-form fieldset label { display: block; margin: 0.2rem 0; }
    .overlap-buttons { display: flex; gap: 0.6rem; flex-wrap: wrap; margin-top: 0.6rem; }
  </style>
  <form method="get" action="/overlap" id="overlap-form" class="overlap-form{{ ' advanced' if overlap_advanced else '' }}">
    <div id="overlap-rows">
    {% for selected in overlap_values %}
      <div class="overlap-row{{ ' overlap-extra' if loop.index > 2 else '' }}">
        <select name="s" aria-label="Archive or instrument {{ loop.index }}">
          <option value="">Archive/instrument…</option>
          {% for arc in overlap_side_options %}
          <optgroup label="{{ arc.display_name }}">
            <option value="{{ arc.archive_code }}"{{ " selected" if selected == arc.archive_code else "" }}>{{ arc.display_name }} — all instruments</option>
            {% for inst in arc.instruments %}
            {% set v = arc.archive_code ~ "::" ~ inst %}
            <option value="{{ v }}"{{ " selected" if selected == v else "" }}>{{ archive_instrument_label(arc.display_name, inst) }}</option>
            {% endfor %}
          </optgroup>
          {% endfor %}
        </select>
      </div>
    {% endfor %}
    </div>
    <details id="overlap-advanced"{{ " open" if overlap_advanced else "" }}>
      <summary>Advanced: more than two archives/instruments</summary>
      <p><button type="button" id="overlap-add-row">+ Add another</button>
        <span class="note">up to {{ overlap_max_sides }}; blank rows are ignored</span></p>
      <fieldset>
        <label><input type="radio" name="match" value="all"{{ " checked" if overlap_match == "all" else "" }}>
          Only stars in <strong>every</strong> selected archive/instrument</label>
        <label><input type="radio" name="match" value="pairs"{{ " checked" if overlap_match == "pairs" else "" }}>
          Stars in <strong>any two or more</strong> of them (any matching pair)</label>
      </fieldset>
    </details>
    <div class="overlap-buttons">
      <button type="submit">Find overlap</button>
      <button type="submit" name="format" value="csv">Download CSV</button>
    </div>
  </form>
  <script>
    (function() {
      var form = document.getElementById('overlap-form');
      var details = document.getElementById('overlap-advanced');
      var rows = document.getElementById('overlap-rows');
      var addButton = document.getElementById('overlap-add-row');
      var maxSides = {{ overlap_max_sides }};
      if (!form) return;
      function syncAddButton() { addButton.disabled = rows.children.length >= maxSides; }
      details.addEventListener('toggle', function() { form.classList.toggle('advanced', details.open); });
      addButton.addEventListener('click', function() {
        if (rows.children.length >= maxSides) return;
        var row = rows.children[0].cloneNode(true);
        row.classList.add('overlap-extra');
        var select = row.querySelector('select');
        select.value = '';
        select.setAttribute('aria-label', 'Archive or instrument ' + (rows.children.length + 1));
        rows.appendChild(row);
        syncAddButton();
      });
      // With Advanced closed the search is the plain two-way one, whatever
      // was left in the hidden extra rows or the match-mode radios.
      form.addEventListener('submit', function() {
        if (details.open) return;
        form.querySelectorAll('.overlap-extra select').forEach(function(s) { s.disabled = true; });
        var all = form.querySelector('input[name="match"][value="all"]');
        if (all) all.checked = true;
      });
      window.addEventListener('pageshow', function() {
        form.querySelectorAll('.overlap-extra select').forEach(function(s) { s.disabled = false; });
      });
      syncAddButton();
    })();
  </script>

  {% if overlap_error %}
    <p class="error">Error: {{ overlap_error }}</p>
  {% endif %}

  {% if overlap_result %}
    {% set r = overlap_result %}
    {% set qs = r.query_string %}
    {% if r.total is not none %}
      <p><strong>{{ "{:,}".format(r.total) }}</strong> star{{ "" if r.total == 1 else "s" }} with matched holdings in
        {% if r.sides|length == 2 %}both <strong>{{ r.sides[0].label }}</strong> and <strong>{{ r.sides[1].label }}</strong>.
        {% else %}{{ "all" if r.match == "all" else "at least two" }} of:
          {% for s in r.sides %}<strong>{{ s.label }}</strong>{{ ", " if not loop.last else "." }}{% endfor %}
        {% endif %}
        {% if r.total %}Sorted by {% if r.match == "pairs" and r.sides|length > 2 %}how many of them each star is in, then {% endif %}combined observation count.
          <a href="/overlap?{{ qs }}&amp;format=csv">Download all as CSV</a>{% endif %}</p>
    {% else %}
      <p>No results on this page. <a href="/overlap?{{ qs }}">Back to the first page</a>.</p>
    {% endif %}
    {% if r.rows %}
    <p>{{ coord_toggle() }}</p>
    <table>
      <tr><th>Star</th><th>source_id</th><th>RA</th><th>Dec</th><th>G</th>
        {% if r.match == "pairs" and r.sides|length > 2 %}<th>In</th>{% endif %}
        {% for s in r.sides %}<th>Obs. in {{ s.label }}</th>{% endfor %}</tr>
      {% for row in r.rows %}
      <tr>
        <td><a href="/?{{ row.search_q }}">{{ row.known_as }}</a></td>
        <td>{{ row.gaia_source_id if row.gaia_source_id is not none else "—" }}</td>
        <td>{{ ra_cell(row.ra) }}</td>
        <td>{{ dec_cell(row.dec) }}</td>
        <td>{{ "%.2f"|format(row.phot_g_mean_mag) if row.phot_g_mean_mag is not none else "—" }}</td>
        {% if r.match == "pairs" and r.sides|length > 2 %}<td>{{ row.n_sides }} of {{ r.sides|length }}</td>{% endif %}
        {% for n in row.counts %}<td>{{ "{:,}".format(n) if n else "—" }}</td>{% endfor %}
      </tr>
      {% endfor %}
    </table>
    {% endif %}
    {% if r.total is not none and r.n_pages > 1 %}
      <p>Page {{ r.page }} of {{ r.n_pages }}
        {% if r.page > 1 %} &middot; <a href="/overlap?{{ qs }}&amp;page={{ r.page - 1 }}">&larr; previous</a>{% endif %}
        {% if r.page < r.n_pages %} &middot; <a href="/overlap?{{ qs }}&amp;page={{ r.page + 1 }}">next &rarr;</a>{% endif %}
      </p>
    {% endif %}
  {% endif %}
  </div>

  <script>
    (function() {
      var buttons = document.querySelectorAll('nav.subtabs button');
      var panels = { star: document.getElementById('tab-star'), batch: document.getElementById('tab-batch'),
                     instrument: document.getElementById('tab-instrument'),
                     overlap: document.getElementById('tab-overlap') };
      buttons.forEach(function(btn) {
        btn.addEventListener('click', function() {
          var target = btn.getAttribute('data-tab');
          buttons.forEach(function(b) { b.classList.toggle('active', b === btn); });
          Object.keys(panels).forEach(function(key) {
            if (panels[key]) { panels[key].hidden = key !== target; }
          });
          // Carry the shared advanced-search panel along (see advanced_panel).
          var advPanel = document.getElementById('advanced-search');
          var slot = document.querySelector('[data-adv-slot="' + target + '"]');
          if (advPanel && slot && advPanel.parentNode !== slot) { slot.appendChild(advPanel); }
        });
      });
    })();
    (function() {
      // Archive/instrument picker: the <select> lists every archive (as
      // "all instruments") and each of its instruments, grouped by archive;
      // the filter box narrows it; "Add to list" appends the pick to the
      // list below as a removable entry carrying its own adv_source field.
      var filterBox = document.getElementById('adv-source-filter');
      var select = document.getElementById('adv-source-select');
      var addBtn = document.getElementById('adv-source-add');
      var list = document.getElementById('adv-source-list');
      var empty = document.getElementById('adv-source-empty');
      if (!filterBox || !select || !addBtn || !list) return;
      var placeholder = select.options[0];
      var groups = Array.prototype.map.call(select.querySelectorAll('optgroup'), function(g) {
        return { el: g, options: Array.prototype.slice.call(g.querySelectorAll('option')) };
      });
      function applyFilter() {
        var terms = filterBox.value.toLowerCase().split(/\\s+/).filter(Boolean);
        select.innerHTML = '';
        select.appendChild(placeholder);
        var firstMatch = null;
        groups.forEach(function(g) {
          g.el.innerHTML = '';
          g.options.forEach(function(opt) {
            var text = opt.textContent.toLowerCase();
            if (terms.every(function(t) { return text.indexOf(t) !== -1; })) {
              g.el.appendChild(opt);
              if (!firstMatch) firstMatch = opt;
            }
          });
          if (g.el.children.length) select.appendChild(g.el);
        });
        select.value = terms.length && firstMatch ? firstMatch.value : '';
      }
      function syncEmpty() { if (empty) empty.hidden = list.children.length > 0; }
      function addPick() {
        var opt = select.options[select.selectedIndex];
        if (!opt || !opt.value) return;
        var already = Array.prototype.some.call(list.querySelectorAll('input[name="adv_source"]'),
                                                function(i) { return i.value === opt.value; });
        if (already) return;
        var li = document.createElement('li');
        var label = document.createElement('span');
        label.textContent = opt.textContent;
        var input = document.createElement('input');
        input.type = 'hidden';
        input.name = 'adv_source';
        input.value = opt.value;
        input.setAttribute('form', 'star-form');
        var remove = document.createElement('button');
        remove.type = 'button';
        remove.className = 'adv-source-remove';
        remove.setAttribute('aria-label', 'Remove');
        remove.innerHTML = '&times;';
        li.appendChild(label);
        li.appendChild(input);
        li.appendChild(remove);
        list.appendChild(li);
        syncEmpty();
      }
      filterBox.addEventListener('input', applyFilter);
      filterBox.addEventListener('keydown', function(e) {
        // Enter adds the top match instead of submitting whichever form
        // the panel currently sits in.
        if (e.key === 'Enter') { e.preventDefault(); addPick(); }
      });
      addBtn.addEventListener('click', addPick);
      select.addEventListener('dblclick', addPick);
      list.addEventListener('click', function(e) {
        var btn = e.target.closest('.adv-source-remove');
        if (btn) { btn.closest('li').remove(); syncEmpty(); }
      });
    })();
  </script>

""" + FOOTER_HTML + """
</body>
</html>
"""


def _blank(query=None, error=None, resolved_source_id=None, error_ra=None, error_dec=None):
    return render_template_string(
        PAGE_TEMPLATE, query=query, star=None, holdings=None, wavelength_chart=None,
        error=error, resolved_source_id=resolved_source_id, error_ra=error_ra, error_dec=error_dec,
        max_name_lookups=MAX_NAME_LOOKUPS,
        batch_error=None, batch_note=None, batch_results=None,
        active_tab="search", active_search_tab="star",
        **_advanced_search_context(),
    )


def _not_found_error(source_id) -> tuple[str, float | None, float | None]:
    """Error text for a source_id this project doesn't track, plus its
    Gaia DR3 position when Gaia itself still has it -- so a "no tracked
    star" result can hand the user a coordinate to fall back to a radial
    search on, instead of a dead end. Position is best-effort: if Gaia's
    TAP service is unreachable, the error still renders, just without it.
    """
    error = f"No tracked star with source_id {source_id}."
    try:
        position = resolve_gaia_position(int(source_id), deadline_s=GAIA_POSITION_DEADLINE_S)
    except GaiaTimeout:
        what = "its position couldn't be looked up for a radius search"
        return f"{error} {_gaia_timeout_message(what, GAIA_POSITION_DEADLINE_S)}", None, None
    except Exception:
        return error, None, None
    if position is None:
        return error, None, None
    ra, dec = position
    return error, ra, dec


def _blank_batch(batch_error=None, batch_note=None, batch_results=None, adv_active=False, batch_entries=(),
                 batch_release=None, **extra):
    return render_template_string(
        PAGE_TEMPLATE, query=None, star=None, holdings=None, wavelength_chart=None,
        error=None, resolved_source_id=None,
        max_name_lookups=MAX_NAME_LOOKUPS,
        batch_error=batch_error, batch_note=batch_note, batch_results=batch_results,
        batch_names_text="\n".join(batch_entries), batch_release=batch_release,
        active_tab="search", active_search_tab="batch",
        adv_active=adv_active, **extra,
        **_advanced_search_context(),
    )


# SIMBAD's own "ids" field -- what a source_catalog='bsc5' star added via
# add_bsc_star gets its name_aliases from verbatim (see ingest.add_star) --
# doesn't use bare common names: Arcturus shows up as "NAME Arcturus", its
# Bayer designation as "* alf Boo", variable stars like RR Lyr as "V* RR
# Lyr", cluster members as "Cl* ...". It's also inconsistently spaced --
# "HR  5340", two spaces, not "HR 5340" -- unlike the Gaia-path seeding in
# scripts/seed_bright_star_catalog.py, which does add an exact "HR <n>"
# alias but only for stars resolved to a gaia_source_id. Observed:
# without this normalization, searching "Arcturus" (a real production BSC5
# star) fell through to external SIMBAD/Gaia resolution and 404'd, because
# neither of its cached aliases match that string exactly.
#
# Must be kept equivalent to sync/matcher.py's _normalize_name (same prefix
# set and Gl/GJ handling, on the archive-cross-match side) and to
# scripts/export_to_parquet.py's STAR_NAME_INDEX_NORMALIZE_SQL (which builds
# star_name_index -- what normalized_query is actually looked up against
# below). These three drifted once already: PR #108 taught matcher.py to
# strip "V*"/"Cl*" prefixes so variable stars and cluster members
# cross-match archive records correctly during sync, but this function and
# the export SQL were never updated, so those same stars stayed unfindable
# by manual search (e.g. searching "RR Lyr" for a star whose only alias is
# "V* RR Lyr") even after sync started matching them correctly. Same story
# for "Gl 169.1A" vs SIMBAD's "GJ 169.1 A" -- handled in matcher.py, absent
# here until now.
_NAME_PREFIX_RE = re.compile(r"^(NAME|V\*|Cl\*|\*)\s+", re.IGNORECASE)


def _normalize_star_name(s: str) -> str:
    name = re.sub(r"\s+", "", _NAME_PREFIX_RE.sub("", s.strip())).upper()
    if name.startswith("GL"):
        name = "GJ" + name[2:]
    return name


def _star_by_ids(cur: duckdb.DuckDBPyConnection, gaia_source_id, bsc_hr_number, gaia_dr4_source_id=None) -> dict | None:
    """The `stars` row for an index hit: by DR3 id (pruning-friendly, see
    _lookup_local_star), else HR number, else -- a DR4-only star, which has
    neither -- by DR4 id."""
    if gaia_source_id is not None:
        cur.execute("SELECT * FROM stars WHERE gaia_source_id = ?", [gaia_source_id])
    elif bsc_hr_number is not None:
        cur.execute("SELECT * FROM stars WHERE bsc_hr_number = ?", [bsc_hr_number])
    elif gaia_dr4_source_id is not None:
        cur.execute("SELECT * FROM stars WHERE gaia_source_id IS NULL AND gaia_dr4_source_id = ?", [gaia_dr4_source_id])
    else:
        return None
    rows = _rows_as_dicts(cur)
    return rows[0] if rows else None


def _lookup_local_star(cur: duckdb.DuckDBPyConnection, query: str, release: str = "dr3") -> dict | None:
    """Match `query` against a star already tracked locally -- by
    gaia_source_id/bsc_hr_number for a numeric query, or by any cached name
    alias (case- and formatting-insensitive, see _normalize_star_name)
    otherwise -- before ever going out to SIMBAD.

    release='dr4' reads a numeric query as a Gaia DR4 source_id instead,
    resolved through star_dr4_index; no HR-number or name fallback then,
    since a DR4 id that isn't ours is simply not tracked.

    This is the only way to find a source_catalog='bsc5' star by name at
    all: those have no gaia_source_id for resolve_gaia_source_id to resolve
    to (see db/migrations/0001_star_id_surrogate_key.sql), and for the ~18
    with zero Gaia sources within 30" (e.g. Arcturus), the external
    resolution path fails outright rather than just returning a different
    star.
    """
    if release == "dr4" and query.isdigit():
        cur.execute(
            "SELECT gaia_source_id, bsc_hr_number FROM star_dr4_index WHERE gaia_dr4_source_id = ? LIMIT 1",
            [int(query)],
        )
        idx_row = cur.fetchone()
        if idx_row is None:
            return None
        gaia_source_id, bsc_hr_number = idx_row
        return _star_by_ids(cur, gaia_source_id, bsc_hr_number, int(query))

    if query.isdigit():
        # Two separate single-column queries, not one `OR`-joined query --
        # observed that combining them defeats DuckDB's Parquet
        # predicate pushdown entirely (bsc_hr_number has no usable row-group
        # stats, being NULL for all but a handful of bsc5 rows, so the
        # planner can't rule either branch out per row group and falls back
        # to scanning the whole file). Splitting them lets the
        # gaia_source_id lookup -- the overwhelmingly common case -- use the
        # export's sort order for row-group pruning (see
        # scripts/export_to_parquet.py's `stars` ORDER BY) instead of
        # pulling the entire multi-hundred-MB file into memory and OOMing
        # the web process.
        n = int(query)
        cur.execute("SELECT * FROM stars WHERE gaia_source_id = ?", [n])
        rows = _rows_as_dicts(cur)
        if not rows:
            cur.execute("SELECT * FROM stars WHERE bsc_hr_number = ?", [n])
            rows = _rows_as_dicts(cur)
        if not rows:
            # No bsc5 row carries this HR number -- either it never had one,
            # or it was merged into its Gaia counterpart (see
            # scripts/seed_bright_star_catalog.py's proper-motion fix), which
            # keeps "HR <n>" as a cached alias instead of a bsc_hr_number.
            # Try it as a name.
            cur.execute(
                f"SELECT gaia_source_id, bsc_hr_number, {_dr4_id_col('star_name_index')} FROM star_name_index "
                "WHERE normalized_name = ? LIMIT 1",
                [f"hr {n}"],
            )
            idx_row = cur.fetchone()
            if idx_row is not None:
                found = _star_by_ids(cur, *idx_row)
                rows = [found] if found else []
        if rows:
            return rows[0]

    # Goes through star_name_index (a precomputed normalized-name ->
    # identifier table, see scripts/export_to_parquet.py's
    # STAR_NAME_INDEX_QUERY) rather than filtering `stars` directly on
    # normalize(input_name)/name_aliases -- observed that wrapping the
    # filtered columns in a function defeats Parquet's row-group pruning
    # entirely, so *every* name search (i.e. nearly every real query) pulled
    # nearly the entire multi-hundred-MB stars.parquet over HTTP. The index
    # is small enough that a full scan of it is cheap regardless of
    # pruning; this just resolves the name to an identifier, then reuses
    # the numeric branch's already-pruning-friendly lookup above.
    normalized_query = _normalize_star_name(query)
    cur.execute(
        f"SELECT gaia_source_id, bsc_hr_number, {_dr4_id_col('star_name_index')} FROM star_name_index "
        "WHERE normalized_name = ? LIMIT 1",
        [normalized_query],
    )
    idx_row = cur.fetchone()
    if idx_row is None:
        return None
    found = _star_by_ids(cur, *idx_row)
    rows = [found] if found else []
    return rows[0] if rows else None


@app.route("/")
def search():
    query = request.args.get("q", "").strip()
    export_csv = request.args.get("format", "").strip().lower() == "csv"
    adv_filters = _parse_advanced_filters()

    ra_str = request.args.get("ra", "").strip()
    dec_str = request.args.get("dec", "").strip()
    # mode reflects which submit button was actually clicked (see the two
    # buttons in PAGE_TEMPLATE's <form>) -- without it, a name/ID query left
    # over in the box from a previous search would silently win over a
    # freshly-clicked "Search radius", since both buttons share one <form>
    # and the browser submits every field regardless of which button fired.
    # Links that only ever set ra/dec (radial pagination, CSV download, old
    # bookmarks) never carry `mode`, so the pre-existing query-empty
    # heuristic remains the fallback for those.
    mode = request.args.get("mode", "").strip()
    if mode == "radius" or (mode != "name" and not query and (ra_str or dec_str)):
        search_unmatched = bool(request.args.get("search_unmatched"))
        return _radial_search(ra_str, dec_str, request.args.get("radius", "").strip(), export_csv, adv_filters,
                               search_unmatched=search_unmatched)

    if not query:
        return _blank()

    resolve_only = bool(request.args.get("resolve_only")) and not export_csv

    cur = get_cursor()
    resolved_source_id = None
    lookup_query, release = _split_gaia_designation(query, _requested_gaia_release())
    explicit_designation = lookup_query != query  # "Gaia DR3 <id>" / "Gaia DR4 <id>"
    lookup_note = None
    if release == "dr4" and not DR4_SEARCH_AVAILABLE:
        return _blank(query=query, error="Gaia DR4 source_id search isn't available yet.")
    if explicit_designation and release == "dr3":
        # An explicit "Gaia DR3 <id>" is a DR3 source_id only -- not also
        # an HR number, as a bare number can be.
        cur.execute("SELECT * FROM stars WHERE gaia_source_id = ?", [int(lookup_query)])
        rows = _rows_as_dicts(cur)
        star = rows[0] if rows else None
    else:
        star = _lookup_local_star(cur, lookup_query, release)
    if star is None and release == "dr4" and lookup_query.isdigit():
        # DR4 is the default, so a bare number that isn't a tracked DR4 id
        # (an old DR3 link or bookmark, a DR3 id from a paper, an HR number)
        # is tried as DR3 next -- unless the query named DR4 explicitly.
        if not explicit_designation:
            star = _lookup_local_star(cur, lookup_query, "dr3")
        if star is None:
            also = "" if explicit_designation else " (or Gaia DR3 source_id / HR number)"
            return _blank(query=query, error=f"No tracked star with Gaia DR4 source_id {lookup_query}{also}.")
        what = ("Gaia DR3 source_id" if star.get("gaia_source_id") == int(lookup_query)
                else "Bright Star Catalogue HR number" if star.get("bsc_hr_number") == int(lookup_query)
                else "catalogue number")
        lookup_note = (f"No tracked star has Gaia DR4 source_id {lookup_query}; "
                       f"showing the star with {what} {lookup_query} instead.")
    if star is None and lookup_query.isdigit():
        error, ra, dec = _not_found_error(lookup_query)
        return _blank(query=query, error=error, error_ra=ra, error_dec=dec)
    if star is None:
        # SIMBAD's TAP service goes down periodically; Sesame is the last
        # resort (see _resolve_name_to_gaia). With both down, say so plainly
        # rather than a generic error or (worse) a misleading "not found".
        try:
            source_id = _resolve_name_to_gaia(query)
        except GaiaTimeout:
            what = f"{query!r} couldn't be matched to a Gaia DR3 source"
            return _blank(query=query, error=_gaia_timeout_message(what, GAIA_SEARCH_DEADLINE_S))
        except (DALServiceError, requests.RequestException):
            return _blank(query=query, error=SIMBAD_UNAVAILABLE_MESSAGE)
        except ValueError as e:
            return _blank(query=query, error=str(e))
        resolved_source_id = source_id

        cur.execute("SELECT * FROM stars WHERE gaia_source_id = ?", [source_id])
        rows = _rows_as_dicts(cur)
        star = rows[0] if rows else None
        if star is None:
            error, ra, dec = _not_found_error(source_id)
            return _blank(
                query=query,
                error=error,
                resolved_source_id=resolved_source_id,
                error_ra=ra,
                error_dec=dec,
            )

    # gaia_source_id is purely a display value from here on -- it can
    # legitimately be NULL for a source_catalog='bsc5' star (same reasoning
    # as leaderboard's, see 751327c). Links back to this star go through
    # search_q(star) in the template (DR4 id, else DR3 id, else HR number).
    source_id = star["gaia_source_id"]

    if resolve_only:
        # Skips the holdings query and wavelength-coverage computation
        # entirely -- the point of this mode is a cheap coordinate/metadata
        # lookup, not a scan of spectroscopy_holdings.
        return render_template_string(
            PAGE_TEMPLATE, query=query, star=star, holdings=[], lookup_note=lookup_note,
            wavelength_chart=None,
            error=None, resolved_source_id=resolved_source_id,
            max_name_lookups=MAX_NAME_LOOKUPS,
            batch_error=None, batch_note=None, batch_results=None,
            active_tab="search", active_search_tab="star",
            holdings_total=0, holdings_shown=0, adv_active=False, resolve_only=True,
            **_advanced_search_context(),
        )

    cur.execute(
        """
        SELECT h.*, a.display_name
        FROM spectroscopy_holdings h
        JOIN archives a ON a.archive_code = h.archive_code
        WHERE h.star_id = ?
        ORDER BY a.display_name, h.instrument, h.obs_date
        """,
        [star["star_id"]],
    )
    raw_holdings = _rows_as_dicts(cur)
    holdings_total = len(raw_holdings)
    # Only archives in SUPPORTED_ARCHIVES have a confirmed direct
    # reduced-spectrum file with a known wavelength/flux/uncertainty shape
    # (see webapp.spectrum_viewer's module docstring) -- gate the "view
    # spectrum" link on that rather than showing a link that 404s for
    # every other archive_code. Heavy archives (see is_heavy) get a size
    # hint on the link itself, not just after clicking through.
    for h in raw_holdings:
        h["spectrum_viewable"] = is_spectrum_viewable(h)
        h["spectrum_size_hint"] = size_hint_label(h["archive_code"]) if is_heavy(h["archive_code"]) else None
        h["direct_download"] = _direct_download_label(h["archive_code"], h["archive_url"])
    if adv_filters:
        raw_holdings = [h for h in raw_holdings if _holding_matches_advanced_filters(h, adv_filters)]

    if export_csv:
        known_as = ", ".join(star["name_aliases"]) if star["name_aliases"] else star["input_name"]
        for h in raw_holdings:
            h["query"] = query
            h["source_id"] = source_id  # Gaia DR3 (the column predates DR4; kept for existing users)
            h["gaia_dr4_source_id"] = star.get("gaia_dr4_source_id")
            h["status"] = "tracked"
            h["known_as"] = known_as
            h["archive"] = h["display_name"]
        return _csv_response(
            ["query", "source_id", "gaia_dr4_source_id", "status", "known_as",
             "archive", "instrument", "obs_date", "program_id", "match_status", "match_method",
             "reduction_status", "direct_download", "archive_url"],
            raw_holdings,
            f"spectra_pointer_holdings_{source_id if source_id is not None else star['star_id']}.csv",
        )

    holdings = _group_holdings(raw_holdings)
    wavelength_chart = _wavelength_coverage_bars(holdings)
    # Pre-filtered to just the viewable groups/holdings, in a plain,
    # gap-free list -- the instrument <select>'s option values are indices
    # into THIS list, not into `holdings` (which also carries archives with
    # no spectrum support), so JS lookups by index can't land on a
    # non-viewable group. A well-observed archive (e.g. CFHT/CADC ESPaDOnS
    # can run 2000+ epochs) still gets a full per-epoch list here -- the
    # two-step instrument-then-epoch UI is what keeps that navigable, not
    # trimming the data.
    spectrum_groups = [
        {
            "label": archive_instrument_label(g["display_name"], g["instrument"]),
            # Short form for the plot legend -- the full "label" above is
            # right for the dropdown, but repeated per trace it's the kind
            # of clutter that made the legend eat most of the plot's width
            # (confirmed live: "Ondrejov Observatory (CCD700) — COUDE700 —
            # 2003-07-25"). Just the instrument name is usually enough to
            # tell traces apart at a glance; archives with no distinct
            # instrument field fall back to display_name instead of "—".
            "short_label": g["instrument"] or g["display_name"],
            "options": _spectrum_epoch_options(g["observations"]),
        }
        for g in holdings
        if any(h["spectrum_viewable"] for h in g["observations"])
    ]

    return render_template_string(
        PAGE_TEMPLATE, query=query, star=star, holdings=holdings, lookup_note=lookup_note,
        wavelength_chart=wavelength_chart, spectrum_groups=spectrum_groups,
        error=None, resolved_source_id=resolved_source_id,
        max_name_lookups=MAX_NAME_LOOKUPS,
        batch_error=None, batch_note=None, batch_results=None,
        active_tab="search", active_search_tab="star",
        holdings_total=holdings_total, holdings_shown=len(raw_holdings), adv_active=bool(adv_filters),
        resolve_only=False,
        **_advanced_search_context(),
    )


SPECTRUM_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer — Spectrum</title>
  <style>""" + SHARED_STYLE + """
    #spectrum-plot { width: 100%; height: 500px; margin-top: 1rem; }
  </style>
  {% if result %}<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>{% endif %}
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>""" + NAV_HTML + """
  <p><a href="/?{{ star_search_q }}">&larr; back to {{ known_as }}</a></p>
  <h2>{{ known_as }} — {{ archive_instrument_label(holding.display_name, holding.instrument, "") }}</h2>
  <p class="note">{{ holding.obs_date or "no observation date recorded" }} &middot; reduction: {{ holding.reduction_status }}
    &middot; <a href="{{ holding.archive_url }}" target="_blank" rel="noopener">archive file</a></p>
  {% if error %}
    <p>Could not display this spectrum: {{ error }}</p>
  {% elif needs_confirm %}
    <p>This archive's spectrum files run large{% if size_hint %} (typically {{ size_hint }}){% endif %} --
      loading it will fetch the full file from the archive.</p>
    <p><a href="?confirm=1{% if request.args.get('continuum') == '1' %}&continuum=1{% endif %}">Load spectrum anyway</a></p>
  {% elif result %}
    <div id="spectrum-plot"></div>
    <p class="note">Wavelength in {{ result.wavelength_unit }}.
      {% if result.continuum_normalized %}
        Flux is divided by a fitted continuum (alpha-hull + local regression, experimental, via
        <a href="https://github.com/imedan/mdwarf_contin" target="_blank" rel="noopener">Ilija Medan’s
        mdwarf_contin</a>) -- values near 1 are the continuum, dips/bumps are real spectral features
        relative to it, not an absolute scale.
        <a href="?{% if request.args.get('confirm') == '1' %}confirm=1{% endif %}">Back to scaled flux</a>.
      {% elif request.args.get('continuum') == '1' %}
        The continuum fit was requested but failed for this spectrum (it needs a long, stellar-continuum
        spectrum and fails on short or non-stellar ones such as Spitzer/IRS orders), so flux is shown
        divided by its own median (×{{ "%.3g"|format(result.flux_scale_factor) }}, originally
        {{ result.flux_unit }}) instead -- not a continuum fit and not a physical calibration.
        <a href="?{% if request.args.get('confirm') == '1' %}confirm=1{% endif %}">Back to scaled flux</a>.
      {% else %}
        Flux is normalized by this spectrum's own median (×{{ "%.3g"|format(result.flux_scale_factor) }},
        originally {{ result.flux_unit }}) so it plots on a comparable scale to other archives -- not a
        physical calibration.
        <a href="?continuum=1{% if request.args.get('confirm') == '1' %}&confirm=1{% endif %}">Show continuum-normalized flux (experimental)</a>.
      {% endif %}
      Shaded band is the per-pixel uncertainty, where the archive provides one. Long spectra are
      downsampled for display.
    </p>
    <script>
      const segments = {{ result.segments | tojson }};
      const continuumNormalized = {{ result.continuum_normalized | tojson }};
      const Y_RANGE_CAP = continuumNormalized ? 3 : 5; // continuum-normalized flux is dimensionless, ~1
      function yRangeCapped(traces) {
        let lo = Infinity, hi = -Infinity;
        traces.forEach(function(t) {
          (t.y || []).forEach(function(v) {
            if (typeof v === 'number' && isFinite(v)) {
              if (v < lo) lo = v;
              if (v > hi) hi = v;
            }
          });
        });
        if (!isFinite(lo) || !isFinite(hi)) { return [-Y_RANGE_CAP, Y_RANGE_CAP]; }
        lo = Math.max(lo, -Y_RANGE_CAP);
        hi = Math.min(hi, Y_RANGE_CAP);
        const pad = Math.max((hi - lo) * 0.08, 0.05);
        return [Math.max(lo - pad, -Y_RANGE_CAP), Math.min(hi + pad, Y_RANGE_CAP)];
      }
      const palette = ['#2a78d6', '#eb6834', '#1baf7a', '#c0392b'];
      const traces = [];
      segments.forEach(function(seg, i) {
        const color = palette[i % palette.length];
        if (seg.uncertainty) {
          const lower = seg.flux.map(function(f, j) { const u = seg.uncertainty[j]; return (f === null || u === null) ? null : f - u; });
          const upper = seg.flux.map(function(f, j) { const u = seg.uncertainty[j]; return (f === null || u === null) ? null : f + u; });
          traces.push({ x: seg.wavelength, y: lower, mode: 'lines', line: { width: 0 },
                        showlegend: false, hoverinfo: 'skip' });
          traces.push({ x: seg.wavelength, y: upper, mode: 'lines', line: { width: 0 }, fill: 'tonexty',
                        fillcolor: color + '22', showlegend: false, hoverinfo: 'skip' });
        }
        traces.push({ x: seg.wavelength, y: seg.flux, mode: 'lines', name: seg.label,
                      line: { color: color, width: 1.2 } });
      });
      if (continuumNormalized) {
        const allX = [].concat(...segments.map(function(s) { return s.wavelength; }));
        traces.push({ x: [Math.min.apply(null, allX), Math.max.apply(null, allX)], y: [1, 1],
                      mode: 'lines', name: 'continuum', showlegend: false,
                      line: { color: '#888', width: 1, dash: 'dash' }, hoverinfo: 'skip' });
      }
      Plotly.newPlot('spectrum-plot', traces, {
        xaxis: { title: 'Wavelength (' + {{ result.wavelength_unit | tojson }} + ')' },
        yaxis: { title: continuumNormalized ? 'Continuum-Normalized Flux' : 'Scaled Flux',
                 range: yRangeCapped(traces) },
        hovermode: 'closest',
        margin: { t: 20 },
      }, { responsive: true });
    </script>
  {% endif %}
""" + FOOTER_HTML + """
</body>
</html>
"""


def _get_holding_or_404(holding_id: int) -> dict:
    cur = get_cursor()
    cur.execute(
        "SELECT h.*, a.display_name FROM spectroscopy_holdings h "
        "JOIN archives a ON a.archive_code = h.archive_code WHERE h.id = ?",
        [holding_id],
    )
    rows = _rows_as_dicts(cur)
    if not rows:
        abort(404)
    return rows[0]


def _resolve_spectrum(holding: dict) -> dict:
    """Shared by the HTML page and the JSON data endpoint below -- exactly
    one place decides "implemented? heavy-and-unconfirmed? rate-limited?
    fetch it", so the two routes can't drift into different behavior.
    Returns one of:
      {"ok": True, "result": {...}}
      {"ok": False, "needs_confirm": True, "size_hint": str | None}
      {"ok": False, "error": str}
    """
    if not is_spectrum_viewable(holding):
        return {"ok": False, "error": f"Spectrum display isn't implemented for {holding['display_name']} yet."}
    if is_heavy(holding["archive_code"]) and request.args.get("confirm") != "1":
        # Ask before fetching rather than after -- a plain <a href> is
        # exactly the shape a crawler/link-preview bot follows automatically,
        # and even a real user shouldn't trigger a many-MB archive fetch by
        # accident. MAX_DOWNLOAD_BYTES in spectrum_viewer.py is still the
        # real enforcement; this is just informed consent before it's tried.
        return {"ok": False, "needs_confirm": True, "size_hint": size_hint_label(holding["archive_code"])}
    try:
        check_rate_limit(request.remote_addr)
        result = fetch_spectrum(holding, continuum_normalize=request.args.get("continuum") == "1")
    except SpectrumUnavailable as exc:
        return {"ok": False, "error": str(exc)}
    return {"ok": True, "result": result}


@app.route("/spectrum/<int:holding_id>")
def spectrum(holding_id: int):
    """Fetches and plots one holding's actual spectrum file -- gated to
    SUPPORTED_ARCHIVES (see webapp.spectrum_viewer), the only archives with a
    confirmed direct file + known column shape. The fetch/parse/downsample
    all happen per-request, on demand -- nothing here is precomputed or
    cached, matching the fetch-only-on-click discipline the whole feature was
    scoped around (a star's holdings list never triggers this on its own).

    Kept as a standalone page (direct-link/shareable) alongside the embedded
    multi-spectrum panel on the search page (see spectrum_data below) --
    the two share _resolve_spectrum so they can't drift apart."""
    holding = _get_holding_or_404(holding_id)

    cur = get_cursor()
    cur.execute(
        "SELECT gaia_source_id, gaia_dr4_source_id, bsc_hr_number, name_aliases, input_name FROM stars WHERE star_id = ?",
        [holding["star_id"]],
    )
    star_rows = _rows_as_dicts(cur)
    star = star_rows[0] if star_rows else None
    known_as = _known_as(star) if star else "this star"
    star_search_q = "" if star is None else _search_q(star)

    resolved = _resolve_spectrum(holding)
    result = resolved.get("result")
    error = resolved.get("error")
    needs_confirm = resolved.get("needs_confirm", False)
    size_hint = resolved.get("size_hint")

    return render_template_string(
        SPECTRUM_TEMPLATE, holding=holding, known_as=known_as, star_search_q=star_search_q,
        result=result, error=error, needs_confirm=needs_confirm, size_hint=size_hint, active_tab=None,
    )


@app.route("/spectrum/<int:holding_id>/data")
def spectrum_data(holding_id: int):
    """JSON version of _resolve_spectrum for the embedded multi-spectrum
    panel on the search page -- fetched client-side via JS so a user can
    add several holdings' spectra to one plot without a full page reload
    per fetch. Same gating (SUPPORTED_ARCHIVES/is_heavy/rate limit) as the
    standalone /spectrum/<id> page, just JSON instead of HTML."""
    holding = _get_holding_or_404(holding_id)
    return _resolve_spectrum(holding)


CMD_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer — Spectroscopy CMD</title>
  <style>""" + SHARED_STYLE + """
    /* Controls and notes in a left column, the plot on the right; one
       column on a narrow screen. */
    .cmd-layout { display: grid; grid-template-columns: minmax(260px, 340px) minmax(0, 1fr); gap: 1.5rem; align-items: start; margin-top: 1rem; }
    @media (max-width: 800px) { .cmd-layout { grid-template-columns: minmax(0, 1fr); } }
    .cmd-side > p:first-of-type { margin-top: 1rem; }
    #cmd-plot { width: 100%; height: 700px; }
    .cmd-form { display: flex; flex-direction: column; gap: 0.6rem; align-items: stretch; }
    .cmd-form label { display: block; }
    .cmd-form label[hidden] { display: none; }
    .cmd-form select { font-family: monospace; padding: 0.3rem; width: 100%; box-sizing: border-box; margin-top: 0.2rem; }
    .cmd-form button { align-self: flex-start; }
    .cmd-filter-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 0.5rem 0.8rem; margin-top: 0.5rem; }
    .cmd-filter-grid input { width: 100%; box-sizing: border-box; }
  </style>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>""" + NAV_HTML + """
  <div class="cmd-layout">
  <div class="cmd-side">
  <form method="get" action="/cmd" class="cmd-form">
    <label>Stars with matched spectra from
      <select name="preset" id="cmd-preset">
        <optgroup label="By resolution and wavelength">
          {% for p in class_presets %}
          <option value="{{ p.preset_key }}"{{ " selected" if p.preset_key == picked_key else "" }}>{{ p.label }}</option>
          {% endfor %}
        </optgroup>
        <optgroup label="By archive">
          {% for p in archive_presets %}
          <option value="{{ p.preset_key }}"{{ " selected" if p.preset_key == picked_key else "" }}>{{ p.label }}</option>
          {% endfor %}
        </optgroup>
      </select>
    </label>
    <label id="cmd-inst-row"{{ "" if instruments_by_archive.get(picked_key) else " hidden" }}>Instrument
      <select name="inst" id="cmd-inst">
        <option value="">All instruments</option>
        {% for o in instruments_by_archive.get(picked_key, []) %}
        <option value="{{ o.key }}"{{ " selected" if o.key == preset.preset_key else "" }}>{{ o.label }}</option>
        {% endfor %}
      </select>
    </label>
    <label>View
      <select name="view">
        <option value="cmd"{{ " selected" if view == "cmd" else "" }}>Colour–magnitude (BP−RP vs. absolute G)</option>
        <option value="kiel"{{ " selected" if view == "kiel" else "" }}>Teff–log g (Gaia GSP-Phot)</option>
      </select>
    </label>
    <details{{ " open" if filters_active else "" }}>
      <summary>Filter by Gaia parameters</summary>
      <div class="cmd-filter-grid">
        {% for f in filter_fields %}
        <label>{{ f.label }} min <input type="number" step="any" name="{{ f.name }}_min" value="{{ f.min }}"></label>
        <label>{{ f.label }} max <input type="number" step="any" name="{{ f.name }}_max" value="{{ f.max }}"></label>
        {% endfor %}
      </div>
      <p class="note">Limits are inclusive; blank means no limit. Stars missing a filtered value are left out.</p>
    </details>
    <button type="submit">Show</button>
  </form>
  <script>
    // Choosing an archive refills the instrument list with that archive's
    // instruments; anything that isn't an archive hides it.
    (function () {
      const instruments = {{ instruments_by_archive | tojson }};
      const preset = document.getElementById('cmd-preset');
      const inst = document.getElementById('cmd-inst');
      const row = document.getElementById('cmd-inst-row');
      preset.addEventListener('change', function () {
        const options = instruments[preset.value] || [];
        inst.length = 1;
        inst.value = '';
        for (const o of options) inst.add(new Option(o.label, o.key));
        row.hidden = options.length === 0;
      });
    })();
    // Submitting reloads the page; put the reader back where they were
    // instead of at the top. sessionStorage can be unavailable (private
    // windows), in which case the page just loads at the top as before.
    (function () {
      const key = 'cmd-scroll-y';
      try {
        const saved = sessionStorage.getItem(key);
        if (saved !== null) {
          sessionStorage.removeItem(key);
          const restore = function () { window.scrollTo(0, parseInt(saved, 10) || 0); };
          // Once when the page is laid out, and again after the header
          // image has loaded and pushed everything down.
          document.addEventListener('DOMContentLoaded', restore);
          window.addEventListener('load', restore);
        }
        document.querySelector('.cmd-form').addEventListener('submit', function () {
          sessionStorage.setItem(key, String(window.scrollY));
        });
      } catch (e) {}
    })();
  </script>
  <p><strong>{{ preset.label }}:</strong>
    {{ "{:,}".format(preset.n_stars) }} star{{ "s" if preset.n_stars != 1 else "" }} with matched spectra{% if preset.n_plottable != preset.n_stars %},
    {{ "{:,}".format(preset.n_plottable) }} plottable{% endif %}.
    {% if truncated %}Only the {{ "{:,}".format(max_stars) }} most-observed are kept; filters, counts and CSV cover just those.{% endif %}
    {% if filters_active %}{{ "{:,}".format(n_match) }} match your filters.{% endif %}
    {% if n_match %}<a href="?{{ csv_query }}">Download CSV</a> ({{ "{:,}".format(n_match) }} star{{ "s" if n_match != 1 else "" }}).{% endif %}
  </p>
  {% if n_in_view > search_qs|length %}
  <p class="note">Showing the {{ "{:,}".format(sample_size) }} most-observed of {{ "{:,}".format(n_in_view) }}; the CSV has them all.
    Click a point for that star's holdings.</p>
  {% elif search_qs %}
  <p class="note">Showing {{ "{:,}".format(search_qs|length) }} star{{ "s" if search_qs|length != 1 else "" }}{% if n_in_view != n_match %}
    ({{ "{:,}".format(n_match - n_in_view) }} more lack the values this view needs){% endif %}. Click a point for that star's holdings.</p>
  {% endif %}
  <p class="note">T<sub>eff</sub>, log g and [M/H] are Gaia DR3 GSP-Phot values as published, with no quality
    cuts. Many stars have none.</p>
  <p class="note">Resolution and wavelength selections include any instrument whose published range overlaps
    them, so one instrument can count in several. Ranges are on the <a href="/instruments">Instruments</a> tab.</p>
  </div>
  <div class="cmd-main">
  {% if search_qs and view == "kiel" %}
    <div id="cmd-plot"></div>
    <script>
      const teff = {{ xs | tojson }};
      const logg = {{ ys | tojson }};
      const mh = {{ colors | tojson }};
      const searchQs = {{ search_qs | tojson }};
      const labels = {{ labels | tojson }};
      Plotly.newPlot('cmd-plot', [
        {
          x: teff,
          y: logg,
          text: labels,
          hovertemplate: '%{text}<br>Teff %{x:.0f} K, log g %{y:.2f}<extra></extra>',
          mode: 'markers',
          type: 'scattergl',
          marker: {
            size: 5, opacity: 0.75, color: mh, colorscale: 'Viridis', cmin: -2, cmax: 0.5,
            colorbar: { title: '[M/H] (GSP-Phot)' },
            line: { width: 0.3, color: 'rgba(0,0,0,0.4)' },
          },
        },
      ], {
        xaxis: { title: 'Teff (K, Gaia GSP-Phot)', autorange: 'reversed' },
        yaxis: { title: 'log g (Gaia GSP-Phot)', autorange: 'reversed' },
        hovermode: 'closest',
      }, { responsive: true });
      document.getElementById('cmd-plot').on('plotly_click', function(data) {
        window.location.href = '/?' + searchQs[data.points[0].pointIndex];
      });
    </script>
  {% elif search_qs %}
    <div id="cmd-plot"></div>
    <script>
      const bpRp = {{ xs | tojson }};
      const absGMag = {{ ys | tojson }};
      // Gaia source_ids are 19-digit integers, well past JS's 53-bit safe-
      // integer range — serialized as strings (never as JSON numbers) so
      // they can't get silently rounded by the browser.
      const searchQs = {{ search_qs | tojson }};
      const labels = {{ labels | tojson }};

      // Spectral-class boundaries (Bp-Rp) from Mamajek's dwarf color/Teff
      // table -- https://github.com/emamajek/SpectralType/blob/master/EEM_dwarf_UBVIJHK_colors_Teff.txt,
      // 2024.05.15. O5V (not a true class start -- Gaia BP/RP has no
      // earlier calibration, same reasoning as before) and B0V (no
      // tabulated Bp-Rp for any B0-B8 dwarf) are extrapolated from the
      // B9V-F0V rows via a linear B-V -> Bp-Rp fit (slope 1.36, intercept
      // -0.028); A0V/F0V/G0V/K0V/M0V/M9V are read straight from the table.
      const SPECTRAL_TYPE_BOUNDS = [-0.47, -0.44, -0.037, 0.377, 0.784, 0.983, 1.84, 4.78];

      // Maps a raw Bp-Rp value to a position in [0, 1] with each of the 7
      // classes above (the gaps between consecutive bounds) getting an
      // equal 1/7 share, linearly interpolated within its own real Bp-Rp
      // span -- rather than the whole colormap being spent proportionally
      // to raw Bp-Rp, which is what a plain cmin/cmax mapping does and
      // which starved O-B-A-F (barely 1.3 mag wide combined) of almost all
      // visible color change while K-M (nearly 3 mag wide) ate most of the
      // ramp. Bp-Rp outside this domain clamps to the nearest end rather
      // than inventing color for spectral types this table doesn't
      // usefully cover (see the CMD colorscale PR history for why L/T/Y
      // aren't included).
      function stretchBpRpBySpectralType(bpRp) {
        const n = SPECTRAL_TYPE_BOUNDS.length - 1;
        if (bpRp <= SPECTRAL_TYPE_BOUNDS[0]) return 0;
        if (bpRp >= SPECTRAL_TYPE_BOUNDS[n]) return 1;
        for (let i = 0; i < n; i++) {
          const lo = SPECTRAL_TYPE_BOUNDS[i], hi = SPECTRAL_TYPE_BOUNDS[i + 1];
          if (bpRp <= hi) return (i + (bpRp - lo) / (hi - lo)) / n;
        }
        return 1;
      }
      const stretchedColor = bpRp.map(stretchBpRpBySpectralType);

      Plotly.newPlot('cmd-plot', [
        {
          x: bpRp,
          y: absGMag,
          text: labels,
          hovertemplate: '%{text}<extra></extra>',
          mode: 'markers',
          type: 'scattergl',
          marker: {
            size: 5, opacity: 0.75, color: stretchedColor,
            // ColorBrewer "Spectral" reversed (violet/blue -> red) -- a
            // smooth, continuous rainbow rather than a handful of
            // hand-picked anchor colors, applied to stretchedColor (see
            // above) rather than raw bpRp so the smoothness is spent where
            // spectral types actually are instead of where raw Bp-Rp
            // magnitude happens to be.
            colorscale: [
              [0, '#5e4fa2'], [0.1, '#3288bd'], [0.2, '#66c2a5'], [0.3, '#abdda4'],
              [0.4, '#e6f598'], [0.5, '#ffffbf'], [0.6, '#fee08b'], [0.7, '#fdae61'],
              [0.8, '#f46d43'], [0.9, '#d53e4f'], [1, '#9e0142'],
            ],
            cmin: 0, cmax: 1,
            line: { width: 0.3, color: 'rgba(0,0,0,0.4)' },
          },
        },
        {
          // Invisible dummy trace bound to xaxis2 -- Plotly never draws an
          // axis that no trace references, even one declared purely for its
          // tick labels. x/y values are irrelevant since xaxis2's `matches:
          // 'x'` below pins its range to the primary axis regardless of
          // what this trace itself would otherwise autorange to.
          x: [0], y: [0], xaxis: 'x2', yaxis: 'y',
          mode: 'markers', marker: { opacity: 0 }, showlegend: false, hoverinfo: 'skip',
        },
      ], {
        xaxis: { title: 'BP - RP (mag)' },
        // Top axis shows each class as a Bp-Rp *range*, from the same
        // SPECTRAL_TYPE_BOUNDS as the marker colorscale: a tick mark and a
        // dotted line at every class boundary (the minor ticks), and the
        // letter centered between its two boundaries with no tick mark of
        // its own (the major ticks). A lone tick per class at its *5V color
        // -- what this used to be -- read as "M starts at Bp-Rp 3.35", when
        // M0V is 1.84 and most M dwarfs plotted sit well blueward of M5V.
        // The O5V bound gets no boundary tick since it isn't a class start.
        xaxis2: {
          overlaying: 'x', matches: 'x', side: 'top',
          tickmode: 'array',
          tickvals: SPECTRAL_TYPE_BOUNDS.slice(1).map((hi, i) => (SPECTRAL_TYPE_BOUNDS[i] + hi) / 2),
          ticktext: ['O', 'B', 'A', 'F', 'G', 'K', 'M'],
          ticks: '', showgrid: false,
          minor: {
            tickmode: 'array', tickvals: SPECTRAL_TYPE_BOUNDS.slice(1),
            ticks: 'outside', ticklen: 8,
            showgrid: true, griddash: 'dot', gridcolor: 'rgba(0,0,0,0.25)',
          },
          title: 'Spectral type (dwarfs, Mamajek)',
        },
        yaxis: { title: 'Absolute G magnitude', autorange: 'reversed' },
        hovermode: 'closest',
      }, { responsive: true });
      document.getElementById('cmd-plot').on('plotly_click', function(data) {
        if (data.points[0].curveNumber !== 0) return;
        const idx = data.points[0].pointIndex;
        window.location.href = '/?' + searchQs[idx];
      });
    </script>
  {% elif view == "kiel" %}
    <p>No stars in this selection have both a GSP-Phot T<sub>eff</sub> and log g{{ " within your filters" if filters_active else "" }}.</p>
  {% else %}
    <p>No stars in this selection have both BP/RP photometry and a positive parallax{{ " within your filters" if filters_active else "" }}.</p>
  {% endif %}
  </div>
  </div>
""" + FOOTER_HTML + """
</body>
</html>
"""


# The CMD page's Gaia-parameter filters: (form field prefix, cmd_preset_stars
# column, label). Each gets an inclusive <prefix>_min / <prefix>_max pair.
CMD_FILTER_FIELDS = (
    ("g", "phot_g_mean_mag", "G mag"),
    ("teff", "teff_gspphot", "Teff (K)"),
    ("logg", "logg_gspphot", "log g"),
    ("mh", "mh_gspphot", "[M/H]"),
)
# view -> (x column, y column) a star needs both of to be drawn in it.
CMD_VIEWS = {"cmd": ("bp_rp", "abs_g_mag"), "kiel": ("teff_gspphot", "logg_gspphot")}
CMD_EXPORT_FIELDNAMES = [
    "gaia_source_id", "gaia_dr4_source_id", "known_as", "phot_g_mean_mag", "bp_rp", "abs_g_mag",
    "teff_gspphot", "logg_gspphot", "mh_gspphot", "n_obs",
]

# Same snapshot-lifetime caching as _advanced_search_options.
_cmd_presets_cache: dict[str, dict] | None = None


def _cmd_presets() -> dict[str, dict]:
    """Every preset in the snapshot by preset_key, in display order."""
    global _cmd_presets_cache
    if _cmd_presets_cache is None:
        cur = get_cursor()
        cur.execute("SELECT preset_key, kind, label, n_stars, n_plottable FROM cmd_presets")
        _cmd_presets_cache = {r["preset_key"]: r for r in _rows_as_dicts(cur)}
    return _cmd_presets_cache


def _cmd_instrument_archive_key(preset_key: str) -> str:
    """The archive preset an instrument preset belongs to."""
    return "archive:" + preset_key.removeprefix("inst:").split(OVERLAP_SIDE_SEPARATOR, 1)[0]


def _cmd_archive_picker(presets: dict[str, dict]) -> tuple[list[dict], dict[str, list[dict]]]:
    """The two-step picker's contents: archive presets by name, and each
    archive's instrument presets by name, keyed by the archive's preset_key.
    One flat list of every instrument was unusable once an archive with
    hundreds of them (BeSS) was in it."""
    archives = sorted((p for p in presets.values() if p["kind"] == "archive"), key=lambda p: p["label"].lower())
    instruments: dict[str, list[dict]] = {}
    for p in presets.values():
        if p["kind"] == "instrument":
            name = p["preset_key"].removeprefix("inst:").split(OVERLAP_SIDE_SEPARATOR, 1)[-1]
            instruments.setdefault(_cmd_instrument_archive_key(p["preset_key"]), []).append(
                {"key": p["preset_key"], "label": name or "(unnamed)"}
            )
    for options in instruments.values():
        options.sort(key=lambda o: o["label"].lower())
    return archives, instruments


@app.route("/cmd")
def cmd():
    # Everything here reads cmd_presets / cmd_preset_stars, precomputed by
    # scripts.export_to_parquet -- working out which stars have spectra
    # from a given archive/instrument/resolution class needs a pass over
    # the whole holdings table, which shouldn't happen per request (same
    # reasoning as the Leaderboard). A request only ever filters one
    # preset's already-bounded star list.
    presets = _cmd_presets()
    preset = presets.get(request.args.get("preset", "").strip()) or presets.get("all")
    # Archive first, then (optionally) one of its instruments: `inst` only
    # counts when it belongs to the archive chosen in `preset`, so a stale
    # value left over from another archive falls back to the whole archive.
    instrument = presets.get(request.args.get("inst", "").strip())
    if (
        instrument is not None and instrument["kind"] == "instrument" and preset is not None
        and _cmd_instrument_archive_key(instrument["preset_key"]) == preset["preset_key"]
    ):
        preset = instrument
    view = request.args.get("view", "").strip()
    if view not in CMD_VIEWS:
        view = "cmd"
    if preset is None:
        preset = {"preset_key": "all", "kind": "class", "label": "All stars with matched spectra",
                  "n_stars": 0, "n_plottable": 0}

    where, params = ["preset_key = ?"], [preset["preset_key"]]
    filter_fields, query_pairs = [], [("preset", preset["preset_key"]), ("view", view)]
    for name, column, label in CMD_FILTER_FIELDS:
        shown = {"name": name, "label": label, "min": "", "max": ""}
        for bound, op in (("min", ">="), ("max", "<=")):
            raw = request.args.get(f"{name}_{bound}", "").strip()
            try:
                value = float(raw) if raw else None
            except ValueError:
                value = None
            if value is not None and math.isfinite(value):
                where.append(f"{column} {op} ?")
                params.append(value)
                shown[bound] = raw
                query_pairs.append((f"{name}_{bound}", raw))
        filter_fields.append(shown)
    filters_active = len(where) > 1
    where_sql = " AND ".join(where)
    x_col, y_col = CMD_VIEWS[view]
    in_view_sql = f"{x_col} IS NOT NULL AND {y_col} IS NOT NULL"

    cur = get_cursor()
    if request.args.get("format", "").strip().lower() == "csv":
        cur.execute(
            f"SELECT gaia_source_id, {_dr4_id_col('cmd_preset_stars')}, label AS known_as, phot_g_mean_mag, bp_rp, abs_g_mag, "
            f"teff_gspphot, logg_gspphot, mh_gspphot, n_obs FROM cmd_preset_stars WHERE {where_sql} ORDER BY obs_rank",
            params,
        )
        slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", preset["preset_key"])[:150]
        return _csv_response(CMD_EXPORT_FIELDNAMES, _rows_as_dicts(cur), f"spectra_pointer_cmd_{slug}.csv")

    cur.execute(
        f"SELECT count(*), count(*) FILTER (WHERE {in_view_sql}) FROM cmd_preset_stars WHERE {where_sql}", params
    )
    n_match, n_in_view = cur.fetchone()
    cur.execute(
        f"SELECT gaia_source_id, {_dr4_id_col('cmd_preset_stars')}, label, {x_col} AS x, {y_col} AS y, mh_gspphot "
        f"FROM cmd_preset_stars "
        f"WHERE {where_sql} AND {in_view_sql} ORDER BY obs_rank LIMIT {CMD_SAMPLE_SIZE}",
        params,
    )
    rows = _rows_as_dicts(cur)
    archive_presets, instruments_by_archive = _cmd_archive_picker(presets)
    picked_key = (
        _cmd_instrument_archive_key(preset["preset_key"]) if preset["kind"] == "instrument" else preset["preset_key"]
    )
    return render_template_string(
        CMD_TEMPLATE,
        xs=[r["x"] for r in rows],
        ys=[r["y"] for r in rows],
        colors=[r["mh_gspphot"] for r in rows],
        search_qs=[_search_q(r) for r in rows],
        labels=[r["label"] for r in rows],
        sample_size=CMD_SAMPLE_SIZE,
        max_stars=CMD_PRESET_MAX_STARS,
        preset=preset,
        class_presets=[p for p in presets.values() if p["kind"] == "class"],
        archive_presets=archive_presets,
        instruments_by_archive=instruments_by_archive,
        # What the first dropdown shows: an instrument preset shows its archive.
        picked_key=picked_key,
        view=view,
        filter_fields=filter_fields,
        filters_active=filters_active,
        truncated=preset["n_plottable"] > CMD_PRESET_MAX_STARS,
        n_match=n_match,
        n_in_view=n_in_view,
        csv_query=urlencode(query_pairs + [("format", "csv")]),
        active_tab="cmd",
    )


SKY_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer — Sky Map</title>
  <style>""" + SHARED_STYLE + """
    #sky-plot { width: 100%; height: 700px; margin-top: 1rem; }
  </style>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>""" + NAV_HTML + """
  <p class="note">An Aitoff-projection all-sky map of a random sample of up to {{ "{:,}".format(sample_size) }} tracked stars — brighter stars (lower G mag) drawn larger, like a real star chart. The gray band is the Galactic plane (computed, not a photograph — see the note in the page source). Scroll to zoom, click a point to see that star's holdings.</p>
  {% if x %}
    <div id="sky-plot"></div>
    <script>
      const x = {{ x | tojson }};
      const y = {{ y | tojson }};
      const sizes = {{ sizes | tojson }};
      const searchQs = {{ search_qs | tojson }};
      const labels = {{ labels | tojson }};
      const galX = {{ galactic_x | tojson }};
      const galY = {{ galactic_y | tojson }};
      Plotly.newPlot('sky-plot', [
        {
          x: galX, y: galY,
          mode: 'lines',
          line: { color: 'rgba(120,120,120,0.5)', width: 14 },
          hoverinfo: 'skip',
          showlegend: false,
        },
        {
          x: x, y: y,
          text: labels,
          hovertemplate: '%{text}<extra></extra>',
          mode: 'markers',
          type: 'scattergl',
          marker: { size: sizes, opacity: 0.85, color: '#000' },
        },
      ], {
        xaxis: { showticklabels: false, zeroline: false, title: 'Right Ascension', scaleanchor: 'y' },
        yaxis: { showticklabels: false, zeroline: false, title: 'Declination' },
        hovermode: 'closest',
      }, { responsive: true, scrollZoom: true });
      document.getElementById('sky-plot').on('plotly_click', function(data) {
        const idx = data.points[0].pointIndex;
        if (data.points[0].curveNumber !== 1) return;
        window.location.href = '/?' + searchQs[idx];
      });
    </script>
  {% else %}
    <p>No stars with position and G magnitude yet.</p>
  {% endif %}
""" + FOOTER_HTML + """
</body>
</html>
"""


@app.route("/sky")
def sky():
    cur = get_cursor()
    cur.execute(f"SELECT gaia_source_id, {_dr4_id_col('sky_sample')}, ra, dec, phot_g_mean_mag, known_as FROM sky_sample")
    rows = _rows_as_dicts(cur)
    x, y = _aitoff_project([r["ra"] for r in rows], [r["dec"] for r in rows])
    # Brighter (lower mag) stars drawn bigger, clipped to a sane pixel range.
    sizes = [max(1.5, min(10.0, 12.0 - r["phot_g_mean_mag"])) for r in rows]
    galactic_x, galactic_y = _galactic_plane_xy()
    return render_template_string(
        SKY_TEMPLATE,
        x=x, y=y, sizes=sizes,
        search_qs=[_search_q(r) for r in rows],
        labels=[r["known_as"] for r in rows],
        galactic_x=galactic_x, galactic_y=galactic_y,
        sample_size=SKY_SAMPLE_SIZE,
        active_tab="sky",
    )


LEADERBOARD_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer — Leaderboard</title>
  <style>""" + SHARED_STYLE + """
    #cumulative-plot, #period-plot, #loglam-plot, #instrument-count-plot { width: 100%; height: 500px; margin-top: 1rem; }
  </style>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>""" + NAV_HTML + """
  <p class="note">Fixed 6-month periods. Each period computes two top-10 lists: most cumulative (all-time) observations, and most observations within that period alone. Any star that ever made either list gets a line below, appearing only for the periods it qualified — not dragged across the whole timeline. Only dated holdings count; DESI and APOGEE's DR17 combined (apStar) spectra report no per-observation dates, so a star's true total (see Stats below) can be higher. Log scale: zero observations in a period shows as a gap, not a dip to zero.</p>
  <h2>Cumulative observations</h2>
  {% if cumulative_traces %}
    <div id="cumulative-plot"></div>
    <script>
      const periodLabels = {{ period_labels | tojson }};
      const cumulativeSearchQs = {{ cumulative_traces | tojson }}.map(t => t.search_q);
      const cumulativeTraces = {{ cumulative_traces | tojson }}.map(t => ({
        x: periodLabels, y: t.counts, name: t.label,
        mode: 'lines+markers', line: { shape: 'spline' }, marker: { size: 4 }, type: 'scatter',
        connectgaps: false,
        hovertemplate: '%{fullData.name}<extra></extra>',
      }));
      Plotly.newPlot('cumulative-plot', cumulativeTraces, {
        xaxis: { title: 'Period' },
        yaxis: { title: 'Cumulative observations (log scale)', type: 'log' },
        hovermode: 'closest',
        showlegend: false,
      }, { responsive: true });
      document.getElementById('cumulative-plot').on('plotly_click', function(data) {
        const idx = data.points[0].curveNumber;
        window.location.href = '/?' + cumulativeSearchQs[idx];
      });
    </script>
  {% else %}
    <p>No dated observations yet.</p>
  {% endif %}

  <hr>
  <h2>Observations within each 6-month period</h2>
  {% if period_traces %}
    <div id="period-plot"></div>
    <script>
      const periodSearchQs = {{ period_traces | tojson }}.map(t => t.search_q);
      const periodTracesData = {{ period_traces | tojson }}.map(t => ({
        x: periodLabels, y: t.counts, name: t.label,
        mode: 'lines+markers', line: { shape: 'spline' }, marker: { size: 4 }, type: 'scatter',
        connectgaps: false,
        hovertemplate: '%{fullData.name}<extra></extra>',
      }));
      Plotly.newPlot('period-plot', periodTracesData, {
        xaxis: { title: 'Period' },
        yaxis: { title: 'Observations in period (log scale)', type: 'log' },
        hovermode: 'closest',
        showlegend: false,
      }, { responsive: true });
      document.getElementById('period-plot').on('plotly_click', function(data) {
        const idx = data.points[0].curveNumber;
        window.location.href = '/?' + periodSearchQs[idx];
      });
    </script>
  {% else %}
    <p>No dated observations yet.</p>
  {% endif %}

  <hr>
  <h2>Most diversely observed — cumulative wavelength coverage</h2>
  <p class="note">For each star, every distinct instrument it's ever been observed with (repeat observations from the same instrument don't count twice) contributes its own published wavelength range's width in dex (log₁₀ of max/min wavelength) — summed, not merged, so overlapping ranges between two instruments both count in full and a star seen only in disjoint bands (e.g. an X-ray grating and an optical echelle) can still rank high. Today's top stars by either this metric or the instrument-count one below are shown; a line holds flat between new instruments, not dips to zero. Only instruments with a known published range (see <a href="/instruments">Instruments</a>) contribute — an unrecognized instrument still counts toward the instrument-count chart below, just not this one.</p>
  {% if loglam_traces %}
    <div id="loglam-plot"></div>
    <script>
      const diversityPeriodLabels = {{ diversity_period_labels | tojson }};
      const loglamSearchQs = {{ loglam_traces | tojson }}.map(t => t.search_q);
      const loglamTraces = {{ loglam_traces | tojson }}.map(t => ({
        x: diversityPeriodLabels, y: t.counts, name: t.label,
        mode: 'lines+markers', line: { shape: 'hv' }, marker: { size: 4 }, type: 'scatter',
        connectgaps: false,
        hovertemplate: '%{fullData.name}<extra></extra>',
      }));
      Plotly.newPlot('loglam-plot', loglamTraces, {
        xaxis: { title: 'Period' },
        yaxis: { title: 'Cumulative wavelength coverage (dex)' },
        hovermode: 'closest',
        showlegend: false,
      }, { responsive: true });
      document.getElementById('loglam-plot').on('plotly_click', function(data) {
        const idx = data.points[0].curveNumber;
        window.location.href = '/?' + loglamSearchQs[idx];
      });
    </script>
  {% else %}
    <p>No dated, instrument-tagged observations yet.</p>
  {% endif %}

  <hr>
  <h2>Most popular — cumulative distinct instruments</h2>
  <p class="note">Same underlying instrument history as the coverage chart above, just counted rather than weighted by wavelength range — how many different instruments have ever been pointed at each star, over time. A proxy for "most sought-after target" independent of any one instrument's own observing cadence.</p>
  {% if instrument_count_traces %}
    <div id="instrument-count-plot"></div>
    <script>
      const instrumentCountSearchQs = {{ instrument_count_traces | tojson }}.map(t => t.search_q);
      const instrumentCountTraces = {{ instrument_count_traces | tojson }}.map(t => ({
        x: diversityPeriodLabels, y: t.counts, name: t.label,
        mode: 'lines+markers', line: { shape: 'hv' }, marker: { size: 4 }, type: 'scatter',
        connectgaps: false,
        hovertemplate: '%{fullData.name}<extra></extra>',
      }));
      Plotly.newPlot('instrument-count-plot', instrumentCountTraces, {
        xaxis: { title: 'Period' },
        yaxis: { title: 'Cumulative distinct instruments' },
        hovermode: 'closest',
        showlegend: false,
      }, { responsive: true });
      document.getElementById('instrument-count-plot').on('plotly_click', function(data) {
        const idx = data.points[0].curveNumber;
        window.location.href = '/?' + instrumentCountSearchQs[idx];
      });
    </script>
  {% else %}
    <p>No dated, instrument-tagged observations yet.</p>
  {% endif %}

  <hr>
  <h2>Stats</h2>
  <dl>
    <dt>Tracked stars</dt><dd>{{ "{:,}".format(total_stars) }}</dd>
    <dt>Spectroscopy holdings</dt><dd>{{ "{:,}".format(total_holdings) }}</dd>
  </dl>

  <h3>Most observed stars</h3>
  <table>
    <tr><th>Star</th><th>Observations</th></tr>
    {% for r in most_observed %}
    <tr><td><a href="/?{{ search_q(r) }}">{{ r.known_as }}</a></td><td>{{ r.n }}</td></tr>
    {% endfor %}
  </table>

  <h3>Trending — most observed in the last {{ trending_years }} years</h3>
  {% if trending %}
    <table>
      <tr><th>Star</th><th>Observations</th></tr>
      {% for r in trending %}
      <tr><td><a href="/?{{ search_q(r) }}">{{ r.known_as }}</a></td><td>{{ r.n }}</td></tr>
      {% endfor %}
    </table>
  {% else %}
    <p class="note">Nothing in the last {{ trending_years }} years yet — most holdings are decades-old archival spectra, and DESI and APOGEE's DR17 combined spectra carry no per-observation dates.</p>
  {% endif %}

  <h3>Holdings by archive</h3>
  <table>
    <tr><th>Archive</th><th>Holdings</th></tr>
    {% for r in by_archive %}
    <tr><td>{{ r.display_name }}</td><td>{{ "{:,}".format(r.n) }}</td></tr>
    {% endfor %}
  </table>

  <h3>Matches by method</h3>
  <p class="note">shitty_positional_match counts are tentative, needs-review assignments, not confirmed matches. See More Info.</p>
  <table>
    <tr><th>Method</th><th>Count</th></tr>
    {% for r in by_method %}
    <tr><td>{{ r.match_method }}</td><td>{{ "{:,}".format(r.n) }}</td></tr>
    {% endfor %}
  </table>

  <h3>Nearest tracked stars</h3>
  <p class="note">By parallax (distance = 1000 / parallax_mas, no error cut applied — treat as approximate).</p>
  <table>
    <tr><th>Star</th><th>Distance (pc)</th></tr>
    {% for r in nearest %}
    <tr><td><a href="/?{{ search_q(r) }}">{{ r.known_as }}</a></td><td>{{ "%.2f"|format(r.distance_pc) }}</td></tr>
    {% endfor %}
  </table>

  <h3>Fastest movers</h3>
  <p class="note">By total proper motion. For reference, Barnard's Star (the fastest known) moves ~10,358 mas/yr.</p>
  <table>
    <tr><th>Star</th><th>Proper motion (mas/yr)</th></tr>
    {% for r in fastest_movers %}
    <tr><td><a href="/?{{ search_q(r) }}">{{ r.known_as }}</a></td><td>{{ "%.1f"|format(r.total_pm) }}</td></tr>
    {% endfor %}
  </table>

  <h3>Rough spectral-type distribution</h3>
  <p class="note">A simple BP-RP color bucketing, not real spectral classification — that needs actual spectroscopy, not one color index. Illustrative only.</p>
  <table>
    {% for r in spectral_types %}
    <tr>
      <td style="width: 4rem;">{{ r.bucket }}</td>
      <td><div style="background: #000; height: 1rem; width: {{ r.pct }}%;"></div></td>
      <td style="width: 6rem; text-align: right;">{{ "{:,}".format(r.n) }}</td>
    </tr>
    {% endfor %}
  </table>
""" + FOOTER_HTML + """
</body>
</html>
"""


# Shared shape for every /leaderboard chart: each source row is one (star,
# period) cell carrying one or more numeric value_fields, already nulled out
# by scripts.export_to_parquet for periods a star isn't "cast" in (see
# LEADERBOARD_FINAL_QUERY/DIVERSITY_FINAL_QUERY) -- this just regroups those
# rows into one Plotly trace list per value_field. Used for both the
# `leaderboard` table (within_n/cumulative_n) and the `diversity` table
# (cum_instrument_count/cum_loglam_covered) below, which are two independent
# precomputed tables with their own period sets and cast-star selections, not
# a single shared one -- each call gets its own period_labels back.
def _period_traces_by_star(rows: list[dict], value_fields: list[str]) -> tuple[list[str], dict[str, list[dict]]]:
    if not rows:
        return [], {f: [] for f in value_fields}

    period_keys = sorted({(r["yr"], r["half"]) for r in rows})
    period_labels = [f"{yr} H{half}" for yr, half in period_keys]

    # Grouped by star_id, not gaia_source_id: a small number of BSC5-
    # sourced stars (bright naked-eye stars with no credible Gaia
    # counterpart -- see db/migrations/0001_star_id_surrogate_key.sql)
    # have a NULL gaia_source_id, which broke both of these -- sorted()
    # can't order None against int (observed, 500ing every request
    # once one such star cracked a top-N list), and even fixed up, every
    # NULL-gaia_source_id star would collide on the same dict key and
    # stomp each other's data. star_id is the one identifier every
    # tracked star always has.
    by_star: dict[int, dict] = defaultdict(dict)
    labels_by_id: dict[int, str] = {}
    id_row_by_star: dict[int, dict] = {}
    for r in rows:
        by_star[r["star_id"]][(r["yr"], r["half"])] = r
        labels_by_id[r["star_id"]] = r["label"]
        id_row_by_star[r["star_id"]] = r

    traces_by_field: dict[str, list[dict]] = {f: [] for f in value_fields}
    for sid in sorted(by_star):
        by_period = by_star[sid]
        # Gaia source_ids are 19-digit integers, well past JS's 53-bit
        # safe-integer range — serialized as a string so a click-through
        # can't get silently rounded by the browser (same issue fixed
        # for the CMD/Sky Map click-throughs). BSC5 stars have no
        # gaia_source_id at all, so their click-through source_id falls
        # back to bsc_hr_number -- the same fallback the "Most observed"/
        # "Trending"/"Nearest"/"Fastest movers" tables and the `/` search
        # route itself (star_search_id) already use -- rather than
        # str(None), which used to send the click-through to a literal
        # "/?q=None" search.
        # A query string, not a bare id: 19-digit ids are past JS's safe
        # integer range, and the link must name its release (DR4 id where
        # the star has one, else DR3, else HR number -- see _search_q).
        search_q = _search_q(id_row_by_star[sid])
        for field in value_fields:
            traces_by_field[field].append(
                {
                    "label": labels_by_id[sid],
                    "search_q": search_q,
                    "counts": [by_period[k][field] if k in by_period else None for k in period_keys],
                }
            )
    return period_labels, traces_by_field


@app.route("/leaderboard")
def leaderboard():
    cur = get_cursor()

    # scripts.export_to_parquet precomputes the full top-5-per-period
    # selection (not just the raw counts) against live Postgres on morgan —
    # this table is already just "cast" stars x all periods, with within/
    # cumulative values already nulled out for periods a star isn't top-5
    # in. See that module for why: an earlier version of this route did the
    # top-5 selection here in Python, which meant sorted() over the full
    # (multi-million-star) population once per period — observed as
    # what was actually OOMing the web process, not the raw GROUP BY.
    cur.execute(f"SELECT star_id, gaia_source_id, bsc_hr_number, {_dr4_id_col('leaderboard')}, label, yr, half, "
                "within_n, cumulative_n FROM leaderboard ORDER BY star_id, yr, half")
    rows = _rows_as_dicts(cur)
    period_labels, leaderboard_traces = _period_traces_by_star(rows, ["within_n", "cumulative_n"])
    period_traces = leaderboard_traces["within_n"]
    cumulative_traces = leaderboard_traces["cumulative_n"]

    # Same precomputed-table shape as `leaderboard` above, but for the two
    # "diversity" metrics -- see scripts.export_to_parquet._export_diversity
    # for how these are built (today's top-DIVERSITY_TOP_N stars by either
    # metric, each one's own cumulative trajectory over time, forward-filled
    # across periods with no new instrument). A separate table/query rather
    # than folded into `leaderboard` since it has its own cast-star selection
    # and, because DESI/SDSS-V/etc. report no per-observation instrument on
    # every row, potentially a different period span.
    cur.execute(f"SELECT star_id, gaia_source_id, bsc_hr_number, {_dr4_id_col('diversity')}, label, yr, half, "
                "cum_instrument_count, cum_loglam_covered FROM diversity ORDER BY star_id, yr, half")
    diversity_rows = _rows_as_dicts(cur)
    diversity_period_labels, diversity_traces = _period_traces_by_star(
        diversity_rows, ["cum_instrument_count", "cum_loglam_covered"]
    )
    instrument_count_traces = diversity_traces["cum_instrument_count"]
    loglam_traces = diversity_traces["cum_loglam_covered"]

    # stats_summary is precomputed by scripts.export_to_parquet — most-
    # observed, trending, total_holdings, by-archive, by-method, nearest,
    # fastest-movers and spectral-type-histogram all used to be separate live
    # queries here, each scanning some or all of the ever-growing
    # spectroscopy_holdings/stars tables on every request. See that module
    # for the full reasoning (same OOM/full-scan-per-request risk as the
    # top-5-per-period selection above; nearest/fastest-movers/spectral-types
    # specifically observed at multiple seconds each against `stars`
    # over HTTP, since ORDER BY/GROUP BY over an unfiltered remote Parquet
    # table can't skip any row groups).
    cur.execute("SELECT * FROM stats_summary")
    summary = _rows_as_dicts(cur)[0]
    most_observed = summary["most_observed"]
    trending = summary["trending"]
    total_stars = summary["total_stars"]
    total_holdings = summary["total_holdings"]
    by_archive = summary["by_archive"]
    by_method = summary["by_method"]
    trending_years = summary["trending_years"]
    nearest = summary["nearest"]
    fastest_movers = summary["fastest_movers"]

    counts_by_bucket = {r["bucket"]: r["n"] for r in summary["spectral_types"]}
    max_bucket_n = max(counts_by_bucket.values()) if counts_by_bucket else 0
    spectral_types = [
        {
            "bucket": b,
            "n": counts_by_bucket.get(b, 0),
            "pct": (counts_by_bucket.get(b, 0) / max_bucket_n * 100) if max_bucket_n else 0,
        }
        for b in SPECTRAL_BUCKETS
    ]

    return render_template_string(
        LEADERBOARD_TEMPLATE,
        period_labels=period_labels,
        cumulative_traces=cumulative_traces,
        period_traces=period_traces,
        diversity_period_labels=diversity_period_labels,
        instrument_count_traces=instrument_count_traces,
        loglam_traces=loglam_traces,
        most_observed=most_observed, trending=trending, trending_years=trending_years,
        total_stars=total_stars, total_holdings=total_holdings,
        by_archive=by_archive, by_method=by_method,
        nearest=nearest, fastest_movers=fastest_movers, spectral_types=spectral_types,
        active_tab="leaderboard",
    )


@app.route("/timeplots")
def timeplots_redirect():
    # /leaderboard's old route name, kept as a redirect for anyone with a
    # bookmarked or inbound /timeplots link -- same pattern as /stats below.
    return redirect("/leaderboard")


# Natural OBAFGKM order — GROUP BY doesn't preserve it, so the display order
# is applied in Python after querying.
SPECTRAL_BUCKETS = ["O/B (hot)", "A", "F", "G", "K", "M (cool)"]


def _known_as(row: dict) -> str:
    if row.get("name_aliases"):
        return row["name_aliases"][0]
    return row.get("input_name") or str(row["gaia_source_id"])


# Must match scripts.export_to_parquet's INSTRUMENT_HEALPIX_NSIDE -- the bin
# size skyplothelper's add_healpix_sparse renders here has to agree with the
# nside the counts in instrument_healpix were binned at (same "duplicated
# constant" pattern as CMD_SAMPLE_SIZE above; app.py can't import
# scripts.export_to_parquet since that module talks to live Postgres).
INSTRUMENT_HEALPIX_NSIDE = 32

# Hand-maintained per-(archive, instrument) resolving power -- moved to its
# own module (webapp/instrument_resolving_power.py), along with the parser
# that turns its display strings into numeric ranges, so
# scripts/export_to_parquet.py can import both too, for the CMD page's
# resolution presets -- see that module's own docstring.

# Hand-maintained per-(archive, instrument) published wavelength range --
# moved to its own module (webapp/instrument_wavelengths.py) so
# scripts/export_to_parquet.py can import it too, for the leaderboard's
# diversity/coverage metrics -- see that module's own docstring.

# The search page's advanced-search panel: filter by archive, instrument,
# resolving-power range, wavelength range, and/or reduction status, layered
# on top of whichever primary search (name/ID or sky position) the user
# already ran. reduction_status's own choices mirror spectroscopy_holdings'
# CHECK constraint (db/schema.sql) -- there's no parquet-side enum to read
# them from at runtime.
REDUCTION_STATUS_CHOICES = ("raw", "reduced", "unknown")

# _parse_resolving_power_range (imported above) turns an
# INSTRUMENT_RESOLVING_POWER string into the numeric range these filters
# compare against.


def _ranges_overlap(a: tuple[float, float], b: tuple[float, float]) -> bool:
    return a[0] <= b[1] and b[0] <= a[1]


def _optional_range(min_str: str, max_str: str) -> tuple[float, float] | None:
    """Turn a pair of optional min/max form fields into a (lo, hi) range for
    _ranges_overlap, defaulting whichever bound is blank to +/-infinity --
    not to the other bound's value, so a max-only query still matches
    everything below it rather than nothing. None if both are blank."""
    def _f(s: str) -> float | None:
        try:
            return float(s) if s.strip() else None
        except ValueError:
            return None
    lo, hi = _f(min_str), _f(max_str)
    if lo is None and hi is None:
        return None
    return (lo if lo is not None else 0.0, hi if hi is not None else math.inf)


# The advanced-search panel's archive/instrument picker builds a list, one
# repeatable adv_source field per entry, each either a whole archive
# ("<archive_code>") or one instrument within it ("<archive_code>::<instrument>")
# -- the same values (and the same validating lookup) as the Overlap tab's
# sides, see OVERLAP_SIDE_SEPARATOR. A holding passes if it matches ANY
# listed entry. Values not in that lookup are dropped rather than erroring,
# so a stale link just filters on whatever's still valid.
ADV_SCALAR_FIELDS = ("adv_reduction", "adv_res_min", "adv_res_max", "adv_wave_min", "adv_wave_max")


def _adv_sources() -> list[dict]:
    """The request's valid adv_source entries, de-duplicated, in submission
    order, as _overlap_side_options sides (value/archive_code/instrument/label)."""
    _, sides = _overlap_side_options()
    picked: dict[str, dict] = {}
    for v in request.values.getlist("adv_source"):
        side = sides.get(v.strip())
        if side is not None:
            picked.setdefault(side["value"], side)
    return list(picked.values())


def _parse_advanced_filters() -> dict | None:
    """Read the adv_* fields (the advanced-search panel's fields) off the
    current request into a filter dict, or None if none were supplied --
    lets every caller skip the extra holdings filtering/queries below on an
    ordinary search. request.values (not request.args) so this also picks up
    the adv_* fields the batch-lookup form POSTs alongside its own name
    list -- the panel is shared by the star and batch tabs, and its current
    values need to reach the POST /batch route too."""
    sources = _adv_sources()
    reduction_status = request.values.get("adv_reduction", "").strip()
    res_range = _optional_range(request.values.get("adv_res_min", ""), request.values.get("adv_res_max", ""))
    wave_range = _optional_range(request.values.get("adv_wave_min", ""), request.values.get("adv_wave_max", ""))
    if not (sources or reduction_status or res_range or wave_range):
        return None
    return {
        "archive_codes": {s["archive_code"] for s in sources if s["instrument"] is None},
        "instrument_pairs": {(s["archive_code"], s["instrument"]) for s in sources if s["instrument"] is not None},
        "reduction_status": reduction_status or None,
        "res_range": res_range,
        "wave_range": wave_range,
    }


def _holding_matches_advanced_filters(h: dict, filters: dict) -> bool:
    """h needs archive_code, display_name, instrument, reduction_status --
    true of both a spectroscopy_holdings row (joined to archives) and the
    rows _advanced_matches_for_star_ids below builds for the same purpose."""
    if filters["archive_codes"] or filters["instrument_pairs"]:
        if not (h["archive_code"] in filters["archive_codes"]
                or (h["archive_code"], h["instrument"]) in filters["instrument_pairs"]):
            return False
    if filters["reduction_status"] and h["reduction_status"] != filters["reduction_status"]:
        return False
    if filters["res_range"] is not None:
        r = _parse_resolving_power_range(INSTRUMENT_RESOLVING_POWER.get((h["display_name"], h["instrument"] or ""), ""))
        if r is None or not _ranges_overlap(r, filters["res_range"]):
            return False
    if filters["wave_range"] is not None:
        w = INSTRUMENT_WAVELENGTH_RANGE_NM.get((h["display_name"], h["instrument"] or ""))
        if w is None or not _ranges_overlap(w, filters["wave_range"]):
            return False
    return True


def _advanced_matches_for_star_ids(cur: duckdb.DuckDBPyConnection, star_ids: list[int], filters: dict) -> dict[int, list[str]]:
    """For each of the given star_ids -- a small, already-bounded candidate
    set (a radial search's page, capped at RADIAL_SEARCH_MAX_RESULTS) --
    which of its holdings satisfy `filters`, labelled "display_name —
    instrument" for display. Restricted to an explicit star_id IN-list
    rather than a live archive_code/instrument filter over the whole
    spectroscopy_holdings table: the Parquet export is sorted by star_id
    (see scripts.export_to_parquet), not archive/instrument, so an unbounded
    filter on those columns gets none of that sort order's row-group pruning
    and would force a full scan of a many-million-row table on every
    request -- the same OOM/slowness shape this project has already hit and
    fixed for /sky and the Leaderboard (see webapp/app.py's module
    docstring and export_to_parquet's own comments). Keying off a bounded
    star_id list keeps this cheap regardless of which archive/instrument the
    user picks.
    """
    if not star_ids:
        return {}
    placeholders = ",".join("?" * len(star_ids))
    cur.execute(
        f"""
        SELECT h.star_id, a.archive_code, a.display_name, h.instrument, h.reduction_status
        FROM spectroscopy_holdings h
        JOIN archives a ON a.archive_code = h.archive_code
        WHERE h.star_id IN ({placeholders})
        """,
        star_ids,
    )
    matches: dict[int, list[str]] = defaultdict(list)
    for r in _rows_as_dicts(cur):
        if _holding_matches_advanced_filters(r, filters):
            label = archive_instrument_label(r["display_name"], r["instrument"])
            if label not in matches[r["star_id"]]:
                matches[r["star_id"]].append(label)
    return matches


# Archive/instrument dropdown options for the advanced-search panel, cached
# after the first request -- both come from `archives` and `instruments`
# (a few dozen and a few hundred rows respectively), which are only as fresh
# as the Parquet snapshot loaded once at process startup anyway (see
# _make_connection), so re-querying them per request buys nothing.
_advanced_search_options_cache: tuple[list[dict], list[dict]] | None = None


def _advanced_search_options() -> tuple[list[dict], list[dict]]:
    global _advanced_search_options_cache
    if _advanced_search_options_cache is None:
        cur = get_cursor()
        cur.execute("SELECT archive_code, display_name FROM archives ORDER BY display_name")
        archive_options = _rows_as_dicts(cur)
        archive_code_by_display = {a["display_name"]: a["archive_code"] for a in archive_options}
        cur.execute(
            "SELECT display_name, instrument FROM instruments "
            "WHERE instrument IS NOT NULL AND instrument != '' ORDER BY display_name, instrument"
        )
        instrument_options = [
            {**r, "archive_code": archive_code_by_display.get(r["display_name"], "")}
            for r in _rows_as_dicts(cur)
        ]
        _advanced_search_options_cache = (archive_options, instrument_options)
    return _advanced_search_options_cache


# Same caching rationale as _advanced_search_options -- archive-level
# holdings counts only change when a fresh Parquet snapshot loads at
# process startup, so there's nothing to gain re-querying per request.
_instrument_search_options_cache: list[dict] | None = None


def _instrument_search_options() -> list[dict]:
    global _instrument_search_options_cache
    if _instrument_search_options_cache is None:
        cur = get_cursor()
        cur.execute(
            "SELECT h.archive_code, a.display_name, COUNT(*) AS holdings_count "
            "FROM spectroscopy_holdings h JOIN archives a ON a.archive_code = h.archive_code "
            "GROUP BY h.archive_code, a.display_name HAVING COUNT(*) > 0 ORDER BY a.display_name"
        )
        _instrument_search_options_cache = _rows_as_dicts(cur)
    return _instrument_search_options_cache


INSTRUMENT_EXPORT_FIELDNAMES = [
    "archive_code", "archive_obs_id", "instrument", "obs_date", "program_id",
    "match_status", "match_method", "reduction_status", "direct_download", "archive_url", "star_id",
]
INSTRUMENT_EXPORT_CHUNK_SIZE = 5_000


@app.route("/instrument_holdings.csv")
def instrument_holdings_csv():
    """Streams every spectroscopy_holdings row for one archive as CSV --
    the Instrument search tab's "download all holdings" feature. The
    biggest archives run into the millions of rows (sdss_legacy_optical
    alone is 4.5M+), so this is a real streamed response (Response wrapped
    in stream_with_context, DuckDB read via fetchmany in a loop) rather than
    _csv_response's build-the-whole-string-in-memory-then-return approach
    used elsewhere in this file for much smaller result sets -- constant
    memory regardless of archive size, matching this project's general
    memory-discipline stance. No join against `stars` (e.g. for
    gaia_source_id) -- a single-table scan+filter is dramatically cheaper
    at this scale than a join across two multi-million-row tables, and
    star_id is still exported as the cross-reference key."""
    archive_code = request.args.get("archive_code", "").strip()
    if not archive_code:
        abort(400)
    cur = get_cursor()
    cur.execute("SELECT 1 FROM archives WHERE archive_code = ?", [archive_code])
    if cur.fetchone() is None:
        abort(404)

    def generate():
        export_cur = get_cursor()
        export_cur.execute(
            "SELECT archive_code, archive_obs_id, instrument, obs_date, program_id, "
            "match_status, match_method, reduction_status, archive_url, star_id "
            "FROM spectroscopy_holdings WHERE archive_code = ?",
            [archive_code],
        )
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(INSTRUMENT_EXPORT_FIELDNAMES)
        yield buf.getvalue()
        while True:
            rows = export_cur.fetchmany(INSTRUMENT_EXPORT_CHUNK_SIZE)
            if not rows:
                break
            buf.seek(0)
            buf.truncate(0)
            # direct_download slots in just ahead of archive_url (row[8]),
            # matching INSTRUMENT_EXPORT_FIELDNAMES.
            writer.writerows(
                row[:8] + (_direct_download_label(row[0], row[8]),) + row[8:] for row in rows
            )
            yield buf.getvalue()

    return Response(
        stream_with_context(generate()),
        mimetype="text/csv",
        headers={"Content-Disposition": f'attachment; filename="spectra_pointer_{archive_code}_holdings.csv"'},
    )


def _advanced_search_context() -> dict:
    """Common template kwargs for the advanced-search panel -- dropdown
    options plus each field's current value (so the panel keeps showing your
    filters after a GET, or after a batch-lookup POST that carried them as
    hidden fields -- see _parse_advanced_filters) -- spread into every
    render of PAGE_TEMPLATE so the panel behaves the same regardless of
    which search path rendered the page. instrument_search_options rides
    along here too rather than needing its own kwarg at every call site."""
    return {
        "instrument_search_options": _instrument_search_options(),
        "reduction_status_choices": REDUCTION_STATUS_CHOICES,
        "adv_sources": _adv_sources(),
        "adv_reduction": request.values.get("adv_reduction", "").strip(),
        "adv_res_min": request.values.get("adv_res_min", "").strip(),
        "adv_res_max": request.values.get("adv_res_max", "").strip(),
        "adv_wave_min": request.values.get("adv_wave_min", "").strip(),
        "adv_wave_max": request.values.get("adv_wave_max", "").strip(),
        # Every current adv_* (name, value) pair, adv_source repeated -- for
        # the CSV download links (adv_query) and the batch results'
        # resubmit-as-CSV form (adv_pairs), so a download always carries
        # exactly the filters the page on screen was built with.
        "adv_pairs": _advanced_pairs(),
        "adv_query": urlencode(_advanced_pairs()),
        "overlap_side_options": _overlap_side_options()[0],
        **_overlap_form_state(),
    }


def _advanced_pairs() -> list[tuple[str, str]]:
    pairs = [("adv_source", s["value"]) for s in _adv_sources()]
    for name in ADV_SCALAR_FIELDS:
        v = request.values.get(name, "").strip()
        if v:
            pairs.append((name, v))
    return pairs


# Overlap search tab: stars with matched holdings in several "sides", where
# a side is a whole archive ("<archive_code>") or one instrument within it
# ("<archive_code>::<instrument>"). Instruments are scoped to their archive
# rather than matched by bare name (unlike the precomputed
# instrument_overlap table behind /instruments' heatmap) since a few names
# collide across archives -- see INSTRUMENT_RESOLVING_POWER's comment on
# "OSIRIS" at Keck vs. GTC.
#
# Two sides by default; the tab's "Advanced" panel allows up to
# OVERLAP_MAX_SIDES, with a match mode: "all" (star is in every side) or
# "pairs" (star is in at least two of them -- i.e. in any matching pair).
# With exactly two sides the modes are the same thing.
#
# Unlike /instruments' overlap counts, the star list itself can't be
# precomputed -- that's one row per (star, combination) across every
# archive/instrument combination, far bigger than the holdings table
# itself. So this runs live, as one filtered GROUP BY pass over
# spectroscopy_holdings (the same single-table-scan cost
# /instrument_holdings.csv already pays), not a self-join: each matched row
# counts toward whichever sides it falls in, and HAVING keeps stars whose
# number of nonzero sides reaches the mode's threshold. The Parquet file is
# sorted by star_id, so the archive/instrument filter can't prune row groups
# -- this always reads the archive_code/instrument/match_status/star_id
# columns in full, hence the timeout on the HTML path.
OVERLAP_SIDE_SEPARATOR = "::"
OVERLAP_MAX_SIDES = 8
OVERLAP_MATCH_MODES = ("all", "pairs")
OVERLAP_PAGE_SIZE = 200
OVERLAP_TIMEOUT_SECONDS = 120.0
OVERLAP_EXPORT_BASE_FIELDNAMES = [
    "star_id", "gaia_source_id", "bsc_hr_number", "known_as", "ra", "dec", "phot_g_mean_mag", "n_sides_matched",
]

_overlap_side_options_cache: tuple[list[dict], dict[str, dict]] | None = None


def _overlap_side_options() -> tuple[list[dict], dict[str, dict]]:
    """(per-archive option groups for the side <select>s, lookup from each
    option's value to its parsed side) -- same snapshot-lifetime caching as
    _advanced_search_options. The lookup doubles as the whitelist submitted
    side values are validated against."""
    global _overlap_side_options_cache
    if _overlap_side_options_cache is None:
        _, instrument_options = _advanced_search_options()
        instruments_by_code: dict[str, list[str]] = defaultdict(list)
        for i in instrument_options:
            instruments_by_code[i["archive_code"]].append(i["instrument"])
        groups, sides = [], {}
        for a in _instrument_search_options():
            code, name = a["archive_code"], a["display_name"]
            insts = sorted(instruments_by_code.get(code, []))
            groups.append({"archive_code": code, "display_name": name, "instruments": insts})
            sides[code] = {"value": code, "archive_code": code, "instrument": None, "label": name}
            for inst in insts:
                value = f"{code}{OVERLAP_SIDE_SEPARATOR}{inst}"
                sides[value] = {"value": value, "archive_code": code, "instrument": inst, "label": archive_instrument_label(name, inst)}
        _overlap_side_options_cache = (groups, sides)
    return _overlap_side_options_cache


def _overlap_form_state() -> dict:
    """The side values and match mode as submitted -- blank rows kept, so
    the form re-renders exactly what was picked (always at least two rows).
    Repeated ?s= params, in order; the original two-side ?a=&b= links
    (bookmarks from before the N-side version) still parse as two sides."""
    values = [v.strip() for v in request.args.getlist("s")]
    if not values and (request.args.get("a") or request.args.get("b")):
        values = [request.args.get("a", "").strip(), request.args.get("b", "").strip()]
    values = values[:OVERLAP_MAX_SIDES]
    while len(values) < 2:
        values.append("")
    match = request.args.get("match", "all").strip()
    if match not in OVERLAP_MATCH_MODES:
        match = "all"
    return {
        "overlap_values": values,
        "overlap_match": match,
        # Opens the Advanced panel on re-render whenever what was submitted
        # needs it to be seen.
        "overlap_advanced": len(values) > 2 or match != "all",
        "overlap_max_sides": OVERLAP_MAX_SIDES,
    }


def _overlap_side_sql(side: dict) -> tuple[str, list]:
    if side["instrument"] is None:
        return "(archive_code = ?)", [side["archive_code"]]
    return "(archive_code = ? AND instrument = ?)", [side["archive_code"], side["instrument"]]


def _overlap_star_counts_sql(sides: list[dict], min_sides: int) -> tuple[str, list]:
    """SELECT star_id, n_0..n_{k-1} (matched holdings per side), n_sides
    (how many sides are nonzero) for every star in at least min_sides of
    the given sides -- see the comment above OVERLAP_SIDE_SEPARATOR for why
    this is one pass rather than an INTERSECT/self-join."""
    conds = [_overlap_side_sql(s) for s in sides]
    counts = ",\n".join(f"count(*) FILTER (WHERE {c}) AS n_{i}" for i, (c, _) in enumerate(conds))
    n_sides = " + ".join(f"(count(*) FILTER (WHERE {c}) > 0)::INTEGER" for c, _ in conds)
    any_side = " OR ".join(c for c, _ in conds)
    params = [p for _, ps in conds for p in ps]
    sql = f"""
        SELECT star_id, {counts}, {n_sides} AS n_sides
        FROM spectroscopy_holdings
        WHERE match_status = 'matched' AND star_id IS NOT NULL AND ({any_side})
        GROUP BY star_id
        HAVING n_sides >= ?
    """
    return sql, params + params + params + [min_sides]


def _render_overlap(overlap_error=None, overlap_result=None):
    return render_template_string(
        PAGE_TEMPLATE, query=None, star=None, holdings=None, wavelength_chart=None,
        error=None, resolved_source_id=None,
        max_name_lookups=MAX_NAME_LOOKUPS,
        batch_error=None, batch_note=None, batch_results=None,
        active_tab="search", active_search_tab="overlap",
        overlap_error=overlap_error, overlap_result=overlap_result,
        **_advanced_search_context(),
    )


@app.route("/overlap")
def overlap_search():
    state = _overlap_form_state()
    values = [v for v in state["overlap_values"] if v]
    match = state["overlap_match"]
    if not values:
        return _render_overlap()
    _, side_lookup = _overlap_side_options()
    if len(values) < 2:
        return _render_overlap(overlap_error="Pick at least two archives or instruments.")
    if any(v not in side_lookup for v in values):
        return _render_overlap(overlap_error="Unknown archive or instrument -- pick one from the lists.")
    if len(set(values)) != len(values):
        return _render_overlap(overlap_error="Each archive or instrument can only be picked once.")
    sides = [side_lookup[v] for v in values]
    min_sides = len(sides) if match == "all" else 2

    counts_sql, params = _overlap_star_counts_sql(sides, min_sides)
    n_cols = [f"n_{i}" for i in range(len(sides))]
    total_obs = " + ".join(f"o.{c}" for c in n_cols)
    query_pairs = [("s", v) for v in values] + [("match", match)]

    if request.args.get("format", "").strip().lower() == "csv":
        # Full list, streamed the same way /instrument_holdings.csv is --
        # the overlap between big surveys can run to hundreds of thousands
        # of stars.
        def generate():
            export_cur = get_cursor()
            export_cur.execute(
                f"""
                WITH o AS ({counts_sql})
                SELECT s.star_id, s.gaia_source_id, s.bsc_hr_number, s.input_name, s.name_aliases,
                       s.ra, s.dec, s.phot_g_mean_mag, o.n_sides, {", ".join(f"o.{c}" for c in n_cols)}
                FROM o JOIN stars s ON s.star_id = o.star_id
                ORDER BY o.n_sides DESC, {total_obs} DESC, s.star_id
                """,
                params,
            )
            columns = [c[0] for c in export_cur.description]
            buf = io.StringIO()
            writer = csv.writer(buf)
            writer.writerow(OVERLAP_EXPORT_BASE_FIELDNAMES + [f"n_obs_{v}" for v in values])
            yield buf.getvalue()
            while True:
                rows = export_cur.fetchmany(INSTRUMENT_EXPORT_CHUNK_SIZE)
                if not rows:
                    break
                buf.seek(0)
                buf.truncate(0)
                for row in rows:
                    d = dict(zip(columns, row))
                    writer.writerow([
                        d["star_id"], d["gaia_source_id"], d["bsc_hr_number"], _star_display_name(d),
                        d["ra"], d["dec"], d["phot_g_mean_mag"], d["n_sides"],
                    ] + [d[c] for c in n_cols])
                yield buf.getvalue()

        slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", "_vs_".join(values))[:150]
        return Response(
            stream_with_context(generate()),
            mimetype="text/csv",
            headers={"Content-Disposition": f'attachment; filename="spectra_pointer_overlap_{slug}.csv"'},
        )

    try:
        page = max(1, int(request.args.get("page", "1")))
    except ValueError:
        page = 1
    cur = get_cursor()
    try:
        # count(*) OVER () rides along on the page query so the total needs
        # no second scan -- the price is that an out-of-range page returns
        # no rows and so no total either (the template handles that).
        _execute_with_timeout(
            cur,
            f"""
            WITH o AS ({counts_sql})
            SELECT o.*, count(*) OVER () AS total
            FROM o
            ORDER BY o.n_sides DESC, {total_obs} DESC, o.star_id
            LIMIT ? OFFSET ?
            """,
            params + [OVERLAP_PAGE_SIZE, (page - 1) * OVERLAP_PAGE_SIZE],
            OVERLAP_TIMEOUT_SECONDS,
        )
    except TimeoutError:
        return _render_overlap(
            overlap_error=f"This search took too long (over {OVERLAP_TIMEOUT_SECONDS:g}s) and was cancelled -- "
                          "try the CSV download instead, which isn't time-limited."
        )
    page_rows = _rows_as_dicts(cur)
    total = page_rows[0]["total"] if page_rows else (0 if page == 1 else None)

    rows = []
    if page_rows:
        star_ids = [r["star_id"] for r in page_rows]
        cur.execute(
            "SELECT star_id, gaia_source_id, gaia_dr4_source_id, bsc_hr_number, input_name, name_aliases, ra, dec, "
            f"phot_g_mean_mag FROM stars WHERE star_id IN ({', '.join('?' for _ in star_ids)})",
            star_ids,
        )
        stars_by_id = {s["star_id"]: s for s in _rows_as_dicts(cur)}
        for r in page_rows:
            s = stars_by_id.get(r["star_id"])
            if s is None:
                continue
            rows.append({
                **s,
                "known_as": _star_display_name(s),
                "search_q": _search_q(s),
                "counts": [r[c] for c in n_cols],
                "n_sides": r["n_sides"],
            })

    return _render_overlap(overlap_result={
        "sides": sides, "match": match, "min_sides": min_sides,
        "query_string": urlencode(query_pairs),
        "total": total, "rows": rows,
        "page": page, "page_size": OVERLAP_PAGE_SIZE,
        "n_pages": max(1, math.ceil((total or 0) / OVERLAP_PAGE_SIZE)),
    })


def _star_display_name(star: dict) -> str:
    """_known_as, but also safe for a source_catalog='bsc5' star with no
    aliases/input_name and a NULL gaia_source_id."""
    if star.get("name_aliases") or star.get("input_name") or star.get("gaia_source_id") is not None:
        return _known_as(star)
    return f"HR {star['bsc_hr_number']}"


# Public homepage per archive display_name -- same hand-maintained shape as
# INSTRUMENT_RESOLVING_POWER/INSTRUMENT_WAVELENGTH_RANGE_NM above (not
# derivable from the database; archive_url elsewhere in this file is a
# per-observation deep link, not a homepage). Points at the archive's own
# host wherever that host also serves a human-browsable landing page
# (observed for every entry below, each with a plain GET); a few
# multi-instrument archives (Gemini, MAST, the two IRTF/IRSA entries, the
# two NAOJ/JVO entries, the two CADC-only entries, the two GAVO/DaCHS
# entries) share one URL since they're really one archive split into
# several archive_codes for sync purposes. Chandra links to
# cxc.harvard.edu/cda/ rather than cda.harvard.edu directly -- the latter
# is the TAP/API host and 403s a plain browser GET at its root. Powers the
# /instruments archive map.
ARCHIVE_HOMEPAGE_URL: dict[str, str] = {
    'Gemini Observatory Archive': 'https://archive.gemini.edu/',
    'Gemini Observatory Archive — GHOST': 'https://archive.gemini.edu/',
    'Gemini Observatory Archive — IGRINS': 'https://archive.gemini.edu/',
    'MAST': 'https://mast.stsci.edu/',
    'MAST — JWST': 'https://mast.stsci.edu/',
    'NOIRLab Astro Data Archive': 'https://astroarchive.noirlab.edu/',
    'ESO Science Archive': 'https://archive.eso.org/',
    'ESO Archive (Raw)': 'https://archive.eso.org/',
    'Gaia RVS': 'https://www.cosmos.esa.int/web/gaia/dr3',
    'GALAH': 'https://datacentral.org.au/',
    'DESI': 'https://data.desi.lbl.gov/',
    'SDSS-V — APOGEE': 'https://www.sdss.org/',
    'SDSS-V — Optical': 'https://www.sdss.org/',
    'SDSS Legacy Optical': 'https://www.sdss.org/',
    'LAMOST': 'https://www.lamost.org/',
    'LAMOST — MRS': 'https://www.lamost.org/',
    'Keck Observatory Archive': 'https://koa.ipac.caltech.edu/',
    'CFHT / CADC': 'https://www.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/',
    'DAO (Dominion Astrophysical Observatory)': 'https://www.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/',
    'WEAVE': 'https://www.ing.iac.es/weave/',
    '4MOST': 'https://www.4most.eu/',
    'RAVE': 'https://www.rave-survey.org/',
    'CARMENES': 'http://carmenes.cab.inta-csic.es/',
    'CARMENES (CAHA archive)': 'https://caha.sdc.cab.inta-csic.es/',
    'LBT Archive': 'https://archive.lbto.org/',
    'Lick Observatory (Mt. Hamilton)': 'https://mthamilton.ucolick.org/',
    'FEROS Public Spectra (GAVO)': 'https://dc.g-vo.org/',
    'Flash/Heros Public Spectra (GAVO)': 'https://dc.g-vo.org/',
    'Asiago Observatory — Echelle': 'http://archives.ia2.inaf.it/',
    'HARPS-N (TNG)': 'http://archives.ia2.inaf.it/',
    'ELODIE (OHP)': 'http://atlas.obs-hp.fr/elodie/',
    'SOPHIE (OHP)': 'http://atlas.obs-hp.fr/sophie/',
    'SALT HRS (SAAO SSDA)': 'https://ssda.saao.ac.za/',
    'ING Archive': 'http://casu.ast.cam.ac.uk/casuadc/ingarch',
    'NAOJ — Subaru HDS (via JVO)': 'https://jvo.nao.ac.jp/',
    'NEID (WIYN, Kitt Peak)': 'https://neid.ipac.caltech.edu/',
    'NOT (Nordic Optical Telescope) — FIES': 'https://www.not.iac.es/',
    'OIRSA (CfA)': 'http://oirsa.cfa.harvard.edu/',
    'GTC (Gran Telescopio CANARIAS)': 'https://gtc.sdc.cab.inta-csic.es/',
    'HERMES (Mercator Telescope, KU Leuven)': 'https://mercatorvo.ster.kuleuven.be/',
    'BeSS (Be Star Spectra, Observatoire de Paris/OHP)': 'http://basebe.obspm.fr/',
    'Chandra X-ray Observatory': 'https://cxc.harvard.edu/cda/',
    'IRTF SpeX (via IRSA)': 'https://irsa.ipac.caltech.edu/',
    'IRTF iSHELL (via IRSA)': 'https://irsa.ipac.caltech.edu/',
    'IRTF Legacy Archive': 'https://irtfdata.ifa.hawaii.edu/',
    'Las Cumbres Observatory — FLOYDS': 'https://lco.global/',
    'Las Cumbres Observatory — NRES': 'https://lco.global/',
    'Ondrejov Observatory — CCD700': 'http://voarchive.asu.cas.cz/',
    'PolarBase (spectropolarimetry)': 'https://www.polarbase.ovgso.fr/',
    'NAOJ — Subaru MOIRCS (via JVO)': 'https://jvo.nao.ac.jp/',
    'IACOB Spectroscopic Database (IAC)': 'http://research.iac.es/proyecto/iacob/',
    'SVO CAB Stellar Libraries': 'http://svo2.cab.inta-csic.es/',
    'IRSA Space-Mission Stellar Collections': 'https://irsa.ipac.caltech.edu/',
    'Spitzer Heritage Archive': 'https://sha.ipac.caltech.edu/applications/Spitzer/SHA/',
    'Anglo-Australian Telescope Archive': 'https://archives.datacentral.org.au/',
    'Anglo-Australian Telescope Archive — AAOmega (2dF)': 'https://archives.datacentral.org.au/',
    'XMM-Newton RGS': 'https://nxsa.esac.esa.int/',
    'HEROS at Ondrejov': 'http://vos2.asu.cas.cz/',
    'HPOL (Wisconsin H-alpha/HPOL spectropolarimeter, STScI)': 'https://archive.stsci.edu/hpol/',
    'Ritter Observatory (PREST)': 'https://astro1.panet.utoledo.edu/~wwritter/archive/',
    'Fesenkov Astrophysical Institute (Kazakhstan VO)': 'https://dachs.fai.kz/',
    'NOVA (Argentine Virtual Observatory)': 'http://nova.fcaglp.unlp.edu.ar/',
    'IRTF Spectral Libraries (via IRSA)': 'https://irsa.ipac.caltech.edu/data/IRTF_Extra/SpectralLibrary/',
    'Lick/IDS Stellar Library (Worthey)': 'http://astro.wsu.edu/worthey/html/sdr.html',
}

# Whether an archive's archive_url hands back the spectrum itself (True) or
# lands on something a person has to click through on the archive's own
# site first -- a dataset page, a search form, a DataLink link list, a
# directory listing, a plot image (False). Keyed by archive_code, one entry
# per row seeded into `archives` in db/schema.sql (pinned by a test so a
# new archive can't silently fall through). Verified 2026-09-30 by sampling
# every distinct archive_url shape per archive from the live export and
# doing a real ranged GET on each, checking the leading bytes rather than
# trusting the extension or Content-Type. Notes on the less obvious ones:
#   - gaia_rvs / hermes_mercator: the file is an IVOA SDM VOTable, but it
#     *is* the spectrum (flux arrays), not a link list.
#   - polarbase: JSON flux arrays from the site's plot API -- the actual
#     data, just not FITS (see sync/archives/polarbase.py).
#   - rave: CDS puts a bot check in front of browsers, but curl/wget get
#     the FITS straight back.
#   - gemini_ghost / gemini_igrins: file-shaped archive.gemini.edu/file/
#     URLs, but the Gemini archive wants a session cookie -- most GHOST
#     *_calibrated files 400 without one -- so not a plain fetch.
#   - cfht_cadc / gemini: CADC DataLink VOTable -- one more hop to reach
#     the file. (dao used to be too; see the rewrite note below.)
#   - lco_floyds / lco_nres: JSON frame metadata carrying a short-lived
#     signed download URL, not the file.
#   - subaru_moircs: JVO requestData.do answers with an error page.
#   - eso / eso_raw / dao / xmm: direct since 2026-09-30, when their sync
#     modules switched to file URLs and scripts/backfill_direct_archive_urls.py
#     rewrote existing rows. Records still in a proprietary period 401/403
#     until release -- expected, same as other archives.
#   - aat / aat_2df: the AAT archive's results page for that night's
#     frames -- it has no per-frame URL, only a POST download endpoint.
#   - 4most: nothing synced yet; will ride eso.py, but its ESO products
#     aren't public, so left as not direct until something is synced.
#   - weave: no public data or access path yet -- genuinely unknown (None).
ARCHIVE_URL_IS_DIRECT_DOWNLOAD: dict[str, bool | None] = {
    'asiago': True, 'carmenes': True, 'carmenes_caha': True,
    'carmenes_reiners2018': True, 'carmenes_tac': True, 'desi': True,
    'elodie': True, 'feros_gavo': True, 'flashheros_gavo': True,
    'gaia_rvs': True, 'galah': True, 'gtc': True, 'harpsn_tng': True,
    'hermes_mercator': True, 'heros_ondrejov': True, 'hpol': True,
    'iacob': True, 'irsa_missions': True, 'irtf_legacy': True, 'koa': True,
    'lamost': True, 'lamost_mrs': True, 'lick': True, 'mast': True,
    'eso': True, 'eso_raw': True, 'dao': True, 'xmm': True,
    'mast_jwst': True, 'naoj': True, 'noirlab': True, 'oirsa': True,
    'ondrejov': True, 'polarbase': True, 'rave': True, 'ritter_prest': True,
    'salt_hrs': True, 'sdss_legacy_optical': True, 'sdss_v_apogee': True,
    'sdss_v_optical': True, 'sophie': True, 'svo_cab': True,
    'vizier_assocdata': True, 'fai_kz': True, 'nova_ar': True,
    'irtf_library': True, 'lick_ids': True,
    '4most': False, 'aat': False, 'aat_2df': False, 'bess': False,
    'cfht_cadc': False, 'chandra': False,
    'gemini': False,
    'gemini_ghost': False, 'gemini_igrins': False,
    'ing': False, 'irtf_ishell': False, 'irtf_spex': False, 'lbt': False,
    'lco_floyds': False, 'lco_nres': False, 'neid': False, 'not_fies': False,
    'spitzer_sha': False, 'subaru_moircs': False,
    'weave': None,
}

# Per-URL exceptions inside an otherwise-direct archive, checked first --
# the link shapes those archives used before scripts/
# backfill_direct_archive_urls.py (2026-09-30), so a row that hasn't been
# rewritten yet (mid-backfill, or an older parquet export) is still
# labeled truthfully: irsa_missions' stale /data/SWS/ links redirect to an
# index page, sdss_legacy_optical's old SkyServer rows are explore pages,
# and ESO dataset pages / CADC DataLink / the nxsa-web UI aren't files.
_NOT_DIRECT_URL_PREFIXES = (
    "https://irsa.ipac.caltech.edu/data/SWS/",
    "https://skyserver.sdss.org/",
    "https://archive.eso.org/dataset/",
    "https://ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/caom2ops/datalink",
    "https://nxsa.esac.esa.int/nxsa-web/",
)


def archive_url_is_direct_download(archive_code: str, archive_url: str | None) -> bool | None:
    """True if archive_url downloads the spectrum itself, False if it goes
    through a page on the archive's site first, None if there's no URL or
    the archive's behavior isn't known."""
    if not archive_url:
        return None
    if archive_url.startswith(_NOT_DIRECT_URL_PREFIXES):
        return False
    return ARCHIVE_URL_IS_DIRECT_DOWNLOAD.get(archive_code)


def _direct_download_label(archive_code: str, archive_url: str | None) -> str:
    """CSV value for the direct_download column: yes / no / blank."""
    return {True: "yes", False: "no", None: ""}[archive_url_is_direct_download(archive_code, archive_url)]

INSTRUMENTS_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer — Instruments</title>
  <style>""" + SHARED_STYLE + """
    #instrument-treemap, #instrument-sky, #all-instrument-wavelength-plot { width: 100%; height: 700px; margin-top: 1rem; }
    .instrument-two-col { display: flex; gap: 1.5rem; flex-wrap: wrap; align-items: flex-start; }
    /* min-width: 0 overrides flex items' default "auto" minimum, which is
       otherwise driven by their widest descendant -- the Plotly SVG inside,
       which can carry a stale, too-wide pixel size left over from a resize
       that ran before its final column width was settled (see the
       Plotly.Plots.resize() call below). Without this, that descendant's
       width becomes a floor the column can't shrink below, pushing its
       sibling column past the viewport instead of the column wrapping/
       shrinking to fit. overflow: hidden is a belt-and-suspenders clamp so
       any leftover oversized frame is clipped rather than spilling out. */
    .instrument-two-col > div { min-width: 0; overflow: hidden; }
    .instrument-two-col > div:first-child { flex: 2 1 420px; }
    .instrument-two-col > div:last-child { flex: 1 1 320px; }
    #overlap-heatmap { width: 100%; height: 650px; margin-top: 1rem; }
    .overlap-controls { display: flex; gap: 1rem; align-items: center; flex-wrap: wrap; margin: 1rem 0; }
    .overlap-controls select { font-family: monospace; padding: 0.3rem; }
    .granularity-btn { font-family: monospace; padding: 0.3rem 0.8rem; border: 1px solid #000; background: #fff; cursor: pointer; }
    .granularity-btn.active { background: #000; color: #fff; }
    #venn-svg-wrap svg { max-width: 100%; height: auto; }
    #venn-legend { margin-top: 0.8rem; }
    #venn-legend table { width: auto; }
  </style>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>""" + NAV_HTML + """
  <div class="instrument-two-col">
    <div>
      <h2>Holdings by archive and instrument</h2>
      <p class="note">Size = number of holdings, log-scaled so smaller instruments stay visible next to the largest archives. Click a box to zoom into an archive's instruments.</p>
      {% if treemap_labels %}
        <div id="instrument-treemap"></div>
        <script>
          Plotly.newPlot('instrument-treemap', [{
            type: 'treemap',
            branchvalues: 'total',
            labels: {{ treemap_labels | tojson }},
            parents: {{ treemap_parents | tojson }},
            values: {{ treemap_values | tojson }},
            customdata: {{ treemap_counts | tojson }},
            marker: { colors: {{ treemap_colors | tojson }} },
            texttemplate: '%{label}<br>%{customdata:,}',
            hovertemplate: '%{label}<br>%{customdata:,} holdings<extra></extra>',
          }], { margin: { t: 10, l: 10, r: 10, b: 10 } }, { responsive: true });
        </script>
      {% else %}
        <p>No instrument data yet.</p>
      {% endif %}
    </div>

    {% if wavelength_chart %}
    <div>
      <h2>Wavelength coverage, every instrument</h2>
      <p class="note">One bar per instrument's published wavelength range, packed onto as few rows as possible -- hover a bar for its name and resolving power. The same physical instrument synced under more than one archive_code (e.g. HARPS via both ESO's Phase 3 and raw archives) is drawn once.</p>
      <div id="all-instrument-wavelength-plot"></div>
      <script>
        (function() {
          var bars = {{ wavelength_chart.bars | tojson }};
          var nRows = {{ wavelength_chart.n_rows }};
          var trace = {
            type: 'bar',
            orientation: 'h',
            base: bars.map(function(b) { return b.wave_min; }),
            x: bars.map(function(b) { return b.wave_max - b.wave_min; }),
            y: bars.map(function(b) { return b.row; }),
            width: 0.85,
            marker: { color: bars.map(function(b) { return b.color; }) },
            hovertext: bars.map(function(b) {
              return b.label + '<br>' + b.resolving_power + '<br>' +
                b.wave_min + '–' + b.wave_max + ' nm';
            }),
            hoverinfo: 'text',
            showlegend: false,
          };
          Plotly.newPlot('all-instrument-wavelength-plot', [trace], {
            barmode: 'overlay',
            margin: { l: 8, r: 8, t: 4, b: 48 },
            xaxis: { title: { text: 'Wavelength (nm)', standoff: 12 }, type: 'log', automargin: true },
            yaxis: { visible: false, range: [-0.7, nRows - 0.3] },
          }, { responsive: true, displayModeBar: false });
        })();
      </script>
    </div>
    {% endif %}
  </div>
  <script>
    (function() {
      // The treemap mounts before its flex sibling (the wavelength chart,
      // below) exists in the DOM, so Plotly sizes it to the *whole* row's
      // width -- there's no sibling yet to share it with. Once the second
      // column is parsed in, both columns' CSS boxes settle to their true
      // ~2:1 share, but neither chart's already-drawn SVG shrinks on its
      // own to match (this app's Plotly build only re-autosizes on a
      // window resize event, not on a plain DOM/layout change). Resize
      // both now that the full row -- and each column's real width --
      // exists, so each measures against its actual final box instead of
      // whatever it saw at its own mount time.
      ['instrument-treemap', 'all-instrument-wavelength-plot'].forEach(function(id) {
        var gd = document.getElementById(id);
        if (gd && window.Plotly) { Plotly.Plots.resize(gd); }
      });
    })();
  </script>

  <hr>
  <h2>Tracked instruments</h2>
  <p class="note">Every instrument seen in current holdings, grouped by archive, with an approximate resolving power (R = &lambda;/&Delta;&lambda;) and wavelength coverage hand-maintained from published specs, not derived from the database. This says the instrument is covered by the sync, not that every star has data from it. A range is shown where R varies by grating/mode. "n/a" marks imagers; "&mdash;" marks ones not yet looked up.</p>
  {% for a in instruments %}
  <details>
    <summary class="summary-row">
      <span>{% if a.homepage_url %}<a href="{{ a.homepage_url }}" target="_blank" rel="noopener" onclick="event.stopPropagation()">{{ a.display_name }}</a>{% else %}{{ a.display_name }}{% endif %}</span>
      <span class="summary-count">{{ a.instruments|length }} instrument{{ "s" if a.instruments|length != 1 else "" }}</span>
    </summary>
    <table>
      <tr><th>Instrument</th><th>Holdings</th><th>Resolving power</th><th>Wavelength coverage</th></tr>
      {% for i in a.instruments %}
      <tr><td>{{ i.instrument }}</td><td>{{ "{:,}".format(i.n) }}</td><td>{{ i.resolving_power }}</td><td>{{ i.wave_range }}</td></tr>
      {% endfor %}
    </table>
  </details>
  {% endfor %}

  <hr>
  <h2>Where each instrument points</h2>
  <p class="note">HEALPix-binned density (nside={{ instrument_healpix_nside }}) of position-tagged observations for the selected instrument, Aitoff-projected -- a fingerprint of that instrument's sky coverage.</p>
  {% if instrument_sky_options %}
    <div class="overlap-controls">
      <select id="instrument-sky-select">
        {% for opt in instrument_sky_options %}
          <option value="{{ opt.instrument }}"{{ " selected" if opt.instrument == selected_instrument else "" }}>{{ opt.instrument }} ({{ "{:,}".format(opt.total) }}{{ ", " + opt.wave_range if opt.wave_range else "" }})</option>
        {% endfor %}
      </select>
    </div>
  {% endif %}
  {% if instrument_sky_fig %}
    <div id="instrument-sky"></div>
    <script>
      const instrumentSkyFig = {{ instrument_sky_fig | tojson }};
      Plotly.newPlot('instrument-sky', instrumentSkyFig.data, instrumentSkyFig.layout, { responsive: true, scrollZoom: true });
      // Switching instruments re-fetches just this figure and updates the
      // existing plot in place (Plotly.react) instead of reloading the
      // whole page -- /instruments/sky-data serves the same figure
      // instruments_page() builds for the initial instrument.
      document.getElementById('instrument-sky-select').addEventListener('change', function () {
        const instrument = this.value;
        fetch('/instruments/sky-data?instrument=' + encodeURIComponent(instrument))
          .then(function (r) { return r.json(); })
          .then(function (fig) {
            Plotly.react('instrument-sky', fig.data, fig.layout);
            const url = new URL(window.location);
            url.searchParams.set('instrument', instrument);
            history.replaceState(null, '', url);
          });
      });
    </script>
  {% else %}
    <p>No position-tagged instrument data yet.</p>
  {% endif %}

  <hr>
  <h2>Star overlap between archives</h2>
  {% if archive_items|length >= 2 %}
  <p class="note">How many stars have spectra from more than one source. "Archives" is the coarse view; "Instruments" splits multi-instrument archives apart (e.g. HARPS vs. HARPS-N vs. ELODIE). The heatmap shows every pair at once (color = shared stars; the diagonal is each set's own total). Pick 2-3 sets below for a proportional Venn diagram.</p>
  <div class="overlap-controls">
    <button type="button" class="granularity-btn active" id="granularity-archives" onclick="setOverlapGranularity('archives')">Archives</button>
    <button type="button" class="granularity-btn" id="granularity-instruments" onclick="setOverlapGranularity('instruments')">Instruments</button>
  </div>
  <div id="overlap-heatmap"></div>

  <h3>Venn diagram</h3>
  <div class="overlap-controls">
    <select id="venn-select-a"></select>
    <select id="venn-select-b"></select>
    <label><input type="checkbox" id="venn-add-third" onchange="onVennThirdToggle()"> add a third set</label>
    <select id="venn-select-c" disabled></select>
  </div>
  <div id="venn-svg-wrap"></div>
  <div id="venn-legend"></div>

  <script>
    const overlapData = {
      archives: { items: {{ archive_items | tojson }}, pairs: {{ archive_pairs | tojson }}, triples: {{ archive_triples | tojson }} },
      instruments: { items: {{ instrument_items | tojson }}, pairs: {{ instrument_pairs | tojson }}, triples: {{ instrument_triples | tojson }} },
    };
    const INSTRUMENT_HEATMAP_TOP_N = {{ instrument_heatmap_top_n }};
    let overlapGranularity = 'archives';
    const VENN_COLORS = ['#2a78d6', '#eb6834', '#1baf7a'];

    function pairKey(a, b) { return [a, b].sort().join('\\u0000'); }
    function tripleKey(a, b, c) { return [a, b, c].sort().join('\\u0000'); }
    function pairMap(pairs) {
      const m = new Map();
      pairs.forEach(p => m.set(pairKey(p.a, p.b), p.n));
      return m;
    }
    function tripleMap(triples) {
      const m = new Map();
      triples.forEach(t => m.set(tripleKey(t.a, t.b, t.c), t.n));
      return m;
    }
    function itemByCode(code) {
      return overlapData[overlapGranularity].items.find(it => it.code === code);
    }
    function pairOverlap(sets, i, j) {
      return pairMap(overlapData[overlapGranularity].pairs).get(pairKey(sets[i].code, sets[j].code)) || 0;
    }

    function renderHeatmap() {
      const data = overlapData[overlapGranularity];
      const topN = overlapGranularity === 'archives' ? data.items.length : INSTRUMENT_HEATMAP_TOP_N;
      const items = data.items.slice(0, topN);
      const pmap = pairMap(data.pairs);
      const labels = items.map(it => it.display_name);
      const z = [], customdata = [];
      const annotations = [];
      let maxOverlap = 0;
      for (let i = 0; i < items.length; i++) {
        const zRow = [], cdRow = [];
        for (let j = 0; j < items.length; j++) {
          if (i === j) {
            zRow.push(null);
            cdRow.push(null);
            annotations.push({ x: labels[j], y: labels[i], text: items[i].n.toLocaleString(), showarrow: false, font: { size: 10, color: '#52514e' } });
          } else {
            const n = pmap.get(pairKey(items[i].code, items[j].code)) || 0;
            maxOverlap = Math.max(maxOverlap, n);
            zRow.push(Math.log10(n + 1));
            cdRow.push(n);
          }
        }
        z.push(zRow);
        customdata.push(cdRow);
      }

      // Real shared-star counts between pairs span orders of magnitude too
      // (a handful up to hundreds of thousands) -- same reasoning as the
      // Venn circle sizing above. A linear color scale makes every cell but
      // the brightest few look the same near-white shade, so cells are
      // colored by log10(n+1) instead; the colorbar's ticks are remapped
      // back to real counts (powers of ten, plus the true max so the scale's
      // top isn't a rounded-off lie) since the underlying log values aren't
      // meaningful to a reader on their own. hovertemplate reads customdata
      // (the real count) rather than z (the log-transformed color value).
      const tickVals = [], tickText = [];
      for (let t = 1; t <= maxOverlap; t *= 10) {
        tickVals.push(Math.log10(t + 1));
        tickText.push(t.toLocaleString());
      }
      if (maxOverlap > 0 && tickVals[tickVals.length - 1] < Math.log10(maxOverlap + 1)) {
        tickVals.push(Math.log10(maxOverlap + 1));
        tickText.push(maxOverlap.toLocaleString());
      }
      const colorbar = { title: { text: 'shared stars' } };
      if (tickVals.length > 0) {
        colorbar.tickvals = tickVals;
        colorbar.ticktext = tickText;
      }

      Plotly.newPlot('overlap-heatmap', [{
        type: 'heatmap', x: labels, y: labels, z: z, customdata: customdata,
        colorscale: [[0, '#cde2fb'], [0.25, '#6da7ec'], [0.5, '#2a78d6'], [0.75, '#1c5cab'], [1, '#0d366b']],
        hoverongaps: false,
        hovertemplate: '%{y} \\u2229 %{x}: %{customdata:,} stars<extra></extra>',
        colorbar: colorbar,
      }], {
        margin: { t: 10, l: 150, r: 20, b: 150 },
        xaxis: { tickangle: -45, automargin: true },
        yaxis: { automargin: true },
        annotations: annotations,
      }, { responsive: true });
    }

    function populateSelects() {
      const items = overlapData[overlapGranularity].items;
      const selects = ['venn-select-a', 'venn-select-b', 'venn-select-c'].map(id => document.getElementById(id));
      selects.forEach((sel, idx) => {
        sel.innerHTML = '';
        items.forEach(it => {
          const opt = document.createElement('option');
          opt.value = it.code;
          opt.textContent = it.display_name + ' (' + it.n.toLocaleString() + ')';
          sel.appendChild(opt);
        });
        sel.selectedIndex = Math.min(idx, items.length - 1);
      });
    }

    // Solves for the center-to-center distance between two circles that
    // makes their overlap (lens) area equal targetArea -- lens area shrinks
    // monotonically as distance grows (from full containment down to 0 at
    // r1+r2 apart), so a plain bisection over that range converges cleanly.
    // Same approach matplotlib_venn uses for its 2/3-circle proportional
    // Venn diagrams: fit each pairwise distance independently from that
    // pair's own overlap area, then triangulate the third circle's position
    // from the three (independently-fit) distances -- the resulting middle
    // region is usually close to, but not exactly, the true triple-overlap
    // count, so the actual count is always shown as text rather than relied
        // on to fall out of the geometry.
    function lensArea(r1, r2, d) {
      if (d >= r1 + r2) return 0;
      if (d <= Math.abs(r1 - r2)) return Math.PI * Math.min(r1, r2) ** 2;
      const clamp = (v) => Math.max(-1, Math.min(1, v));
      const alpha = Math.acos(clamp((d * d + r1 * r1 - r2 * r2) / (2 * d * r1)));
      const beta = Math.acos(clamp((d * d + r2 * r2 - r1 * r1) / (2 * d * r2)));
      const tri = 0.5 * Math.sqrt(Math.max(0, (-d + r1 + r2) * (d + r1 - r2) * (d - r1 + r2) * (d + r1 + r2)));
      return r1 * r1 * alpha + r2 * r2 * beta - tri;
    }
    function solveDistance(r1, r2, targetArea) {
      const maxArea = Math.PI * Math.min(r1, r2) ** 2;
      if (targetArea <= 0) return r1 + r2;
      if (targetArea >= maxArea) return Math.abs(r1 - r2);
      let lo = Math.abs(r1 - r2), hi = r1 + r2;
      for (let i = 0; i < 60; i++) {
        const mid = (lo + hi) / 2;
        if (lensArea(r1, r2, mid) > targetArea) lo = mid; else hi = mid;
      }
      return (lo + hi) / 2;
    }

    // Real archive/instrument totals span several orders of magnitude
    // (LAMOST: millions: ELODIE: tens of thousands) -- sizing circles so
    // area is exactly proportional to count (radius ~ sqrt(n)) makes the
    // smallest set collapse to a sub-pixel sliver next to the largest one,
    // observed once this ran against real production data instead of
    // the small synthetic test set used during development. log10(n+1)
    // compresses that range so every set stays visible; it's a legibility
    // choice, not a correctness one -- the geometry no longer represents
    // true proportions, which is why renderVenn always labels every region
    // with its real count (never relies on the drawn area to convey it).
    function sizeMetric(n) { return Math.log10(n + 1); }

    function computeVennLayout(sets) {
      const pmap = pairMap(overlapData[overlapGranularity].pairs);
      const tmap = tripleMap(overlapData[overlapGranularity].triples);
      const maxMetric = Math.max(...sets.map(s => sizeMetric(s.n)));
      const R_MAX = 150;
      const scale = R_MAX / Math.sqrt(maxMetric);
      const radii = sets.map(s => scale * Math.sqrt(sizeMetric(s.n)));
      const areaPerMetric = Math.PI * scale * scale;
      const overlapN = (i, j) => i === j ? sets[i].n : (pmap.get(pairKey(sets[i].code, sets[j].code)) || 0);
      const overlapArea = (i, j) => sizeMetric(overlapN(i, j)) * areaPerMetric;

      if (sets.length === 2) {
        const d = solveDistance(radii[0], radii[1], overlapArea(0, 1));
        return { centers: [{ x: 0, y: 0 }, { x: d, y: 0 }], radii, tripleN: null };
      }

      const dAB = solveDistance(radii[0], radii[1], overlapArea(0, 1));
      const dAC = solveDistance(radii[0], radii[2], overlapArea(0, 2));
      const dBC = solveDistance(radii[1], radii[2], overlapArea(1, 2));
      const cx = (dAC * dAC - dBC * dBC + dAB * dAB) / (2 * dAB);
      const cy = Math.sqrt(Math.max(0, dAC * dAC - cx * cx));
      const tripleN = tmap.get(tripleKey(sets[0].code, sets[1].code, sets[2].code)) || 0;
      return { centers: [{ x: 0, y: 0 }, { x: dAB, y: 0 }, { x: cx, y: cy }], radii, tripleN };
    }

    // Every region's count used to be drawn as text inside the SVG, positioned
    // by an approximate geometric heuristic (near each region's rough
    // centroid). That works for modestly-sized, well-separated circles, but
    // observed twice against real production archive sizes: once
    // circles are large and heavily mutually overlapping (common once real
    // archives share most of their stars, not just a synthetic test slice),
    // their centers end up close together, so *any* "offset in some
    // direction" heuristic -- for singles, pairs, or the triple -- crowds
    // multiple labels into the same small area and renders overlapping,
    // unreadable text. There's no in-diagram position guaranteed clear of
    // every other label once circles can overlap arbitrarily, so every
    // count now lists in a breakdown table below the diagram instead (color
    // swatches tie each row back to which set(s) it's the intersection of)
    // -- legible regardless of how squeezed the real geometry gets. The SVG
    // itself only needs to convey the visual impression of overlap now, not
    // carry any text.
    function swatchesHtml(colorIndices) {
      return colorIndices.map(ci =>
        '<span style="display:inline-block;width:10px;height:10px;margin-right:2px;' +
        'border-radius:2px;background:' + VENN_COLORS[ci] + ';"></span>'
      ).join('');
    }

    function regionLabel(sets, cis) {
      const names = cis.map(ci => sets[ci].display_name);
      return names.join(' ∩ ') + (names.length === 1 ? ' only' : '');
    }

    function renderVenn() {
      const selA = document.getElementById('venn-select-a').value;
      const selB = document.getElementById('venn-select-b').value;
      const thirdEnabled = document.getElementById('venn-add-third').checked;
      const selC = thirdEnabled ? document.getElementById('venn-select-c').value : null;
      const codes = [selA, selB].concat(selC ? [selC] : []);

      if (new Set(codes).size !== codes.length || codes.some(c => !c)) {
        document.getElementById('venn-svg-wrap').innerHTML = '<p class="note">Pick distinct sets.</p>';
        document.getElementById('venn-legend').innerHTML = '';
        return;
      }
      const sets = codes.map(itemByCode);
      if (sets.some(s => !s)) return;

      const layout = computeVennLayout(sets);
      let minX = Infinity, maxX = -Infinity, minY = Infinity, maxY = -Infinity;
      layout.centers.forEach((c, i) => {
        minX = Math.min(minX, c.x - layout.radii[i]);
        maxX = Math.max(maxX, c.x + layout.radii[i]);
        minY = Math.min(minY, c.y - layout.radii[i]);
        maxY = Math.max(maxY, c.y + layout.radii[i]);
      });
      const pad = 40;
      minX -= pad; maxX += pad; minY -= pad; maxY += pad;

      let svg = '<svg viewBox="' + minX + ' ' + minY + ' ' + (maxX - minX) + ' ' + (maxY - minY) +
        '" xmlns="http://www.w3.org/2000/svg">';
      layout.centers.forEach((c, i) => {
        svg += '<circle cx="' + c.x + '" cy="' + c.y + '" r="' + layout.radii[i] + '" fill="' + VENN_COLORS[i] +
          '" fill-opacity="0.5" stroke="' + VENN_COLORS[i] + '" stroke-width="2" />';
      });
      svg += '</svg>';
      document.getElementById('venn-svg-wrap').innerHTML = svg;

      let breakdown;
      if (sets.length === 2) {
        const n01 = pairOverlap(sets, 0, 1);
        breakdown = [
          { cis: [0], val: sets[0].n - n01 },
          { cis: [1], val: sets[1].n - n01 },
          { cis: [0, 1], val: n01 },
        ];
      } else {
        const n01 = pairOverlap(sets, 0, 1), n02 = pairOverlap(sets, 0, 2), n12 = pairOverlap(sets, 1, 2);
        const n012 = layout.tripleN;
        breakdown = [
          { cis: [0], val: sets[0].n - n01 - n02 + n012 },
          { cis: [1], val: sets[1].n - n01 - n12 + n012 },
          { cis: [2], val: sets[2].n - n02 - n12 + n012 },
          { cis: [0, 1], val: n01 - n012 },
          { cis: [0, 2], val: n02 - n012 },
          { cis: [1, 2], val: n12 - n012 },
          { cis: [0, 1, 2], val: n012 },
        ];
      }

      let legend = '<table><tr><th></th><th>Region</th><th>Stars</th></tr>';
      breakdown.forEach(row => {
        legend += '<tr><td>' + swatchesHtml(row.cis) + '</td><td>' + regionLabel(sets, row.cis) +
          '</td><td>' + row.val.toLocaleString() + '</td></tr>';
      });
      legend += '</table>';
      document.getElementById('venn-legend').innerHTML = legend;
    }

    function setOverlapGranularity(g) {
      overlapGranularity = g;
      document.getElementById('granularity-archives').classList.toggle('active', g === 'archives');
      document.getElementById('granularity-instruments').classList.toggle('active', g === 'instruments');
      document.getElementById('venn-add-third').checked = false;
      document.getElementById('venn-select-c').disabled = true;
      populateSelects();
      renderHeatmap();
      renderVenn();
    }
    function onVennThirdToggle() {
      document.getElementById('venn-select-c').disabled = !document.getElementById('venn-add-third').checked;
      renderVenn();
    }

    populateSelects();
    renderHeatmap();
    ['venn-select-a', 'venn-select-b', 'venn-select-c'].forEach(id =>
      document.getElementById(id).addEventListener('change', renderVenn)
    );
    renderVenn();
  </script>
  {% else %}
    <p>Not enough archives with matched holdings yet to compute overlap.</p>
  {% endif %}
""" + FOOTER_HTML + """
</body>
</html>
"""


INSTRUMENT_OVERLAP_HEATMAP_TOP_N = 20


def _split_overlap_rows(rows: list[dict], a_key: str, b_key: str, display_key: str | None = None):
    """archive_overlap/instrument_overlap rows are a<=b pairs including the
    a==b self-pair (see export_to_parquet's comment on why) -- split that
    into per-item totals (from the self-pairs) and strict a<b pairs (the
    actual overlaps), the two things the heatmap and Venn picker need
    separately."""
    totals: dict[str, dict] = {}
    pairs: list[dict] = []
    for r in rows:
        a, b, n = r[a_key], r[b_key], r["n_overlap"]
        if a == b:
            totals[a] = {"code": a, "display_name": r[display_key] if display_key else a, "n": n}
        else:
            pairs.append({"a": a, "b": b, "n": n})
    items = sorted(totals.values(), key=lambda x: -x["n"])
    return items, pairs


# Shared by instruments_page() (the initial server-rendered figure) and
# instrument_sky_data() (the JSON the page's dropdown fetches on change, so
# switching instruments doesn't need a full page reload). Built with
# skyplothelper (github.com/pjcigan/skyplothelper) rather than the
# hand-rolled Aitoff formula this page used to use -- that formula turned
# out to drift from a true Aitoff projection at high |dec| (~10% off at
# RA=180, Dec=60 when checked against this library), and this also gets us
# real gridlines/tick labels and a galactic-plane overlay (matching /sky's
# own, hand-rolled separately there) for free. add_healpix_sparse renders
# one tile polygon per populated cell for the single selected instrument --
# a density histogram, replacing the earlier per-instrument random-sample
# scatter (which showed an arbitrary subset of points rather than where an
# instrument actually concentrates, and needed a legend click to isolate
# one instrument at a time instead of a real selector).
def _instrument_sky_fig(cur: duckdb.DuckDBPyConnection, instrument: str | None) -> dict | None:
    if not instrument:
        return None
    cur.execute(
        "SELECT healpix_pixel, n FROM instrument_healpix WHERE instrument = ?",
        [instrument],
    )
    cells = _rows_as_dicts(cur)
    if not cells:
        return None

    # Color by log10(n), not n -- per-cell counts span orders of magnitude
    # (e.g. SDSS/BOSS ranges from single digits up to thousands per cell), so
    # a linear scale left almost every cell reading as the same dim color
    # next to a handful of saturated ones. add_healpix_sparse has no built-in
    # log option, so the values passed in are pre-transformed here; the
    # colorbar ticks/hover text are mapped back to real observation counts
    # (via counts_by_pixel, an exact lookup -- not 10**log_value, which would
    # be lossy) so nothing about log10 leaks into what's actually displayed.
    counts_by_pixel = {c["healpix_pixel"]: c["n"] for c in cells}
    min_n, max_n = min(counts_by_pixel.values()), max(counts_by_pixel.values())
    tick_powers = range(math.floor(math.log10(min_n)), math.floor(math.log10(max_n)) + 1)

    fig = sph_plotly.make_figure(projection="AIT", show_grid=True, theme="light", width=900, height=700)
    sph_plotly.add_plane_overlay(fig, plane="galactic", color="#999999", opacity=0.4, width=1, name="Galactic plane")
    sph_plotly.add_healpix_sparse(
        fig,
        [c["healpix_pixel"] for c in cells],
        [math.log10(c["n"]) for c in cells],
        nside=INSTRUMENT_HEALPIX_NSIDE,
        colorscale="Viridis",
        add_colorbar=True,
        cbar_title="observations",
        colorbar_kwargs={"tickvals": list(tick_powers), "ticktext": [f"{10**p:,.0f}" for p in tick_powers]},
        hover_format=lambda lon, lat, value, ipix: f"{counts_by_pixel[ipix]:,} observations<br>{lon:.1f}°, {lat:.1f}°",
    )
    sph_plotly.add_coord_labels(fig)
    fig.update_layout(hovermode="closest", margin={"t": 10, "l": 10, "r": 10, "b": 10})
    return json.loads(fig.to_json())


@app.route("/instruments")
def instruments_page():
    # instruments (display_name, instrument, n) is precomputed by
    # scripts.export_to_parquet -- see INSTRUMENTS_QUERY there.
    cur = get_cursor()
    cur.execute("SELECT display_name, instrument, n FROM instruments ORDER BY display_name, n DESC")
    rows = _rows_as_dicts(cur)

    # Treemap: one root-level node per archive, one leaf per (archive,
    # instrument). Box area is driven by log10(n+1) rather than raw n --
    # holdings counts span orders of magnitude, and a linear area scale
    # makes the long tail of small instruments render as invisible slivers.
    # Real counts are carried separately in treemap_counts for the
    # label/hover text so the log transform never reaches the reader.
    #
    # Each archive node gets its own explicit log10(archive_total+1) value,
    # and the trace uses branchvalues:'total' (see the JS below) rather than
    # the default 'remainder' mode with a value of 0. Under 'remainder', an
    # archive's box size is the *sum of its children's log values*, which is
    # not the same as the log of the archive's total (log(a)+log(b) !=
    # log(a+b)) -- that made an archive's box size track its instrument
    # *count* almost as much as its holdings total, so an archive with many
    # small instruments could out-size one dominated by a single huge
    # instrument.
    #
    # 'total' mode requires each node's declared value to equal the sum of
    # its children's declared values -- Plotly doesn't renormalize a
    # mismatch itself, it just breaks the layout (an archive with a lot of
    # small instruments can have its children's raw log10(n+1) values sum to
    # many times the archive's own log10(total+1), which blanked the whole
    # chart). So each instrument leaf's value is its log10(n+1) weight
    # rescaled to its share of the archive's own value -- this keeps
    # instruments' relative sizes within an archive exactly as before
    # (still log-scaled, so small ones stay visible next to big ones) while
    # making the leaves sum to precisely the archive's true-total value.
    archive_totals: dict[str, int] = defaultdict(int)
    for r in rows:
        archive_totals[r["display_name"]] += r["n"]
    leaf_weights_by_archive: dict[str, list[float]] = defaultdict(list)
    for r in rows:
        leaf_weights_by_archive[r["display_name"]].append(math.log10(r["n"] + 1))
    weight_sum_by_archive = {a: sum(ws) for a, ws in leaf_weights_by_archive.items()}

    # Shared with the wavelength-coverage chart below (_all_instrument_
    # wavelength_bars) so the same archive is the same color in both.
    archive_color_map = _archive_color_map([r["display_name"] for r in rows])

    treemap_labels, treemap_parents, treemap_values, treemap_counts, treemap_colors = [], [], [], [], []
    seen_archives = set()
    for r in rows:
        archive = r["display_name"]
        archive_value = math.log10(archive_totals[archive] + 1)
        if archive not in seen_archives:
            treemap_labels.append(archive)
            treemap_parents.append("")
            treemap_values.append(archive_value)
            treemap_counts.append(archive_totals[archive])
            treemap_colors.append(archive_color_map[archive])
            seen_archives.add(archive)
        weight_sum = weight_sum_by_archive[archive]
        leaf_weight = math.log10(r["n"] + 1)
        leaf_value = archive_value * leaf_weight / weight_sum if weight_sum > 0 else 0
        treemap_labels.append(f"{archive} / {r['instrument']}")
        treemap_parents.append(archive)
        treemap_values.append(leaf_value)
        treemap_counts.append(r["n"])
        treemap_colors.append(archive_color_map[archive])

    instruments_by_archive: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        coverage = INSTRUMENT_WAVELENGTH_RANGE_NM.get((r["display_name"], r["instrument"]))
        instruments_by_archive[r["display_name"]].append({
            "instrument": r["instrument"],
            "n": r["n"],
            "resolving_power": INSTRUMENT_RESOLVING_POWER.get((r["display_name"], r["instrument"]), "—"),
            "wave_range": f"{coverage[0]:g}–{coverage[1]:g} nm" if coverage else "—",
        })
    instruments = [
        {
            "display_name": name,
            "instruments": insts,
            "homepage_url": ARCHIVE_HOMEPAGE_URL.get(name),
        }
        for name, insts in instruments_by_archive.items()
    ]

    # instrument_healpix (instrument, healpix_pixel, n) is precomputed by
    # scripts.export_to_parquet -- see _export_instrument_healpix there for
    # why (DuckDB has no native HEALPix binning, and a live per-request
    # ang2pix pass over the full holdings table has the same OOM-shaped risk
    # documented for the Leaderboard elsewhere in this file). The table
    # itself is small (one row per populated cell per instrument), so the
    # two queries below -- totals for the dropdown, cells for whichever
    # instrument is selected -- run live against it on every request, same
    # as the other small precomputed tables on this page (e.g. instruments,
    # archive_overlap).
    cur.execute("SELECT instrument, sum(n) AS total FROM instrument_healpix WHERE instrument != '' GROUP BY instrument ORDER BY total DESC, instrument")
    instrument_sky_options = _rows_as_dicts(cur)

    # Same INSTRUMENT_WAVELENGTH_RANGE_NM the chart above draws from, but
    # keyed down to instrument name alone (first (display_name, instrument)
    # match wins, same collapse-by-instrument-name assumption
    # _all_instrument_wavelength_bars makes) so the dropdown can show it too
    # without a second archive-aware lookup -- instrument_healpix itself has
    # no display_name column to join on.
    instrument_wavelength_nm: dict[str, tuple[float, float]] = {}
    for r in rows:
        coverage = INSTRUMENT_WAVELENGTH_RANGE_NM.get((r["display_name"], r["instrument"]))
        if coverage is not None:
            instrument_wavelength_nm.setdefault(r["instrument"], coverage)
    for opt in instrument_sky_options:
        coverage = instrument_wavelength_nm.get(opt["instrument"])
        opt["wave_range"] = f"{coverage[0]:g}–{coverage[1]:g} nm" if coverage else None

    # request.args.get(..., "") -- rather than the no-default form -- would
    # make an absent ?instrument= param indistinguishable from an explicit
    # ?instrument= (empty value), and *that* used to be indistinguishable
    # from a real but degenerate instrument_healpix row whose instrument
    # itself was '' (see scripts.export_to_parquet's INSTRUMENT_POSITIONS_
    # QUERY comment -- confirmed live, 43 ESO rows). That collision made the
    # "fall back to the top instrument" branch below never trigger on a
    # plain page load, since '' looked like a deliberately-selected valid
    # option. Excluded at the source now too, but kept here as well since an
    # absent selection has to normalize to something no real instrument name
    # can ever equal.
    selected_instrument = request.args.get("instrument") or None
    valid_instruments = {r["instrument"] for r in instrument_sky_options}
    if selected_instrument not in valid_instruments:
        selected_instrument = instrument_sky_options[0]["instrument"] if instrument_sky_options else None

    # Figure is built server-side and shipped as Plotly JSON for the
    # client's existing Plotly.js (from CDN) to render. Switching instruments
    # client-side re-fetches this same figure from instrument_sky_data()
    # below instead of reloading the page -- see the <select> handler in the
    # template.
    instrument_sky_fig = _instrument_sky_fig(cur, selected_instrument)

    # Star overlap between archives/instruments -- archive_overlap(_triple)
    # and instrument_overlap(_triple) are precomputed by
    # scripts.export_to_parquet (see the queries there for why: this needs
    # a per-star array_agg + self-cross rather than a live self-join over
    # the full, ever-growing holdings table). Backs the overlap heatmap and
    # the 2/3-set Venn picker below.
    cur.execute("SELECT archive_a, display_a, archive_b, display_b, n_overlap FROM archive_overlap")
    archive_items, archive_pairs = _split_overlap_rows(
        _rows_as_dicts(cur), "archive_a", "archive_b", "display_a"
    )

    # Self-triples (a==b==c) duplicate archive_overlap's diagonal -- not
    # needed here, only the genuine 3-distinct-set combinations the Venn
    # picker looks up.
    cur.execute(
        "SELECT archive_a, archive_b, archive_c, n_overlap FROM archive_overlap_triple "
        "WHERE archive_a != archive_b AND archive_b != archive_c"
    )
    archive_triples = [
        {"a": r["archive_a"], "b": r["archive_b"], "c": r["archive_c"], "n": r["n_overlap"]}
        for r in _rows_as_dicts(cur)
    ]

    cur.execute("SELECT instrument_a, instrument_b, n_overlap FROM instrument_overlap")
    instrument_items, instrument_pairs = _split_overlap_rows(
        _rows_as_dicts(cur), "instrument_a", "instrument_b"
    )

    cur.execute(
        "SELECT instrument_a, instrument_b, instrument_c, n_overlap FROM instrument_overlap_triple "
        "WHERE instrument_a != instrument_b AND instrument_b != instrument_c"
    )
    instrument_triples = [
        {"a": r["instrument_a"], "b": r["instrument_b"], "c": r["instrument_c"], "n": r["n_overlap"]}
        for r in _rows_as_dicts(cur)
    ]

    wavelength_chart = _all_instrument_wavelength_bars(rows, archive_color_map)

    return render_template_string(
        INSTRUMENTS_TEMPLATE,
        treemap_labels=treemap_labels, treemap_parents=treemap_parents, treemap_values=treemap_values,
        treemap_counts=treemap_counts, treemap_colors=treemap_colors,
        instruments=instruments,
        wavelength_chart=wavelength_chart,
        instrument_sky_fig=instrument_sky_fig,
        instrument_sky_options=instrument_sky_options, selected_instrument=selected_instrument,
        instrument_healpix_nside=INSTRUMENT_HEALPIX_NSIDE,
        archive_items=archive_items, archive_pairs=archive_pairs, archive_triples=archive_triples,
        instrument_items=instrument_items, instrument_pairs=instrument_pairs, instrument_triples=instrument_triples,
        instrument_heatmap_top_n=INSTRUMENT_OVERLAP_HEATMAP_TOP_N,
        active_tab="instruments",
    )


@app.route("/instruments/sky-data")
def instrument_sky_data():
    # Fetched client-side by /instruments' dropdown handler (Plotly.react,
    # not a page navigation) -- see _instrument_sky_fig's docstring-comment
    # for the figure itself. 404 rather than an empty figure for an unknown
    # instrument -- request.args.get() input, not something a valid
    # dropdown selection can produce.
    fig = _instrument_sky_fig(get_cursor(), request.args.get("instrument", ""))
    if fig is None:
        abort(404)
    return Response(json.dumps(fig), mimetype="application/json")


@app.route("/stats")
def stats():
    return redirect("/leaderboard")


# (category db value, display label) -- fixed order so every archive's row
# lines up under the same columns regardless of which categories it
# actually has rows in. Matches the match-method/status names described on
# the /info page.
ARCHIVE_STATUS_CATEGORIES = [
    ("direct_gaia_column", "Direct Gaia"),
    ("name_resolved", "Name resolved"),
    ("positional_easy_match", "Positional"),
    ("needs_review", "Needs review"),
    ("skipped", "Skipped"),
]

# Survey data release each archive module is pinned to, shown next to the
# archive name on /status. Only archives that sync a versioned release
# belong here -- everything else is a live archive with no release number.
# Hand-maintained like NOT_YET_TRACKED; tests/test_webapp_routes.py checks
# each release string still appears in its sync/archives/ module, so
# repointing a module at a new release without updating this fails loudly.
ARCHIVE_DATA_RELEASES = {
    "carmenes": "DR1",
    "desi": "DR1",
    "gaia_rvs": "DR3",
    "galah": "DR4",
    "lamost": "DR11",
    "lamost_mrs": "DR11",
    "rave": "DR6",
    "sdss_legacy_optical": "DR20",
    "sdss_v_apogee": "DR20",
    "sdss_v_optical": "DR20",
}

# Known instrument-coverage gaps -- unlike everything else on this page,
# this can't be derived from the database (by definition, nothing not
# tracked shows up in holdings), so it's hand-maintained here rather than
# precomputed. Kept in sync with each archive module's docstring; update
# both when a gap gets closed. (archive display_name, what's missing, why)
NOT_YET_TRACKED = [
    ("CARMENES", "co-added template library (TAC)", "carmenes_caha.py covers per-observation raw spectra, both channels; the co-added templates are a separate product"),
    ("—", "ARIES DOT (3.6m Devasthal)", "no public archive; the one data endpoint is PI-login only"),
    ("—", "WEAVE, 4MOST", "surveys not yet public"),
    ("—", "JUST (Lenghu, China)", "not yet public -- site's own Data page still reads \"Coming soon\""),
    ("—", "GALEX (via MAST)", "found live (1.5M+ grism-spectroscopy rows) but not ingested -- primary mission was UV imaging, so slitless grism spectra in crowded fields are often low-S/N/blended; needs a data-quality pass before treating it as a clean win like its MAST siblings EUVE/HUT/TUES/BEFS/WUPPE"),
    ("—", "HEASARC X-ray mission catalogs (XRISM, Suzaku, Hitomi, Swift XRT, RXTE and others)", "registered as VO spectral services and found in the 2026-10-08 registry-wide SSA sweep, but they are whole-mission observation logs of CCD/calorimeter spectra across every source class, not stellar collections -- unlike the Chandra/XMM grating archives already tracked; needs a scope decision before ingesting"),
    ("—", "Euclid", "faint limit will go past Gaia's own, breaking the Gaia-source_id-first cross-match this whole project is built on -- tracked for eventual incorporation, not a quick add"),
    ("—", "Login-gated or no scriptable query tool (STELLA, Mount John/HERCULES, Bosscha, Kottamia, Athens/Kryoneri, MMT, Pico dos Dias, Wise, VATT, TRES, McDonald/HPF, Las Campanas/Magellan, INAOE, Kiso/SMOKA, IAO Hanle, SAO RAS BTA/SCORPIO, OAN-SPM)", "confirmed via direct site checks, not just an undocumented API -- either explicit login required or genuinely no bulk/query interface exists"),
    ("—", "Palomar (Hale 200-inch: DBSP, TripleSpec, WIRC, PARVI)", "no centrally hosted archive with a public query interface -- checked RegTAP, IRSA, NExScI (PARVI has no archive page at all), and KOA (Keck-only); data stays with individual PIs/programs, unlike Keck/ESO"),
    ("—", "APO ARC 3.5m (DIS, ARCES, TripleSpec)", "distinct from SDSS, which runs on APO's 2.5m and is already fully tracked -- ARC 3.5m data is auto-deleted after 9-12 months and access is PI/institutional-credential only via TUI/scp/sftp, no public query tool"),
    ("—", "Digitized plate archives, not dispersed spectra (Boyden, Harvard DASCH, Hamburg APPLAUSE, Yerkes)", "real, live, scriptable archives -- but photometric/astrometric plates or light curves, wrong data product for this project"),
    ("—", "Konkoly Observatory (Hungary)", "has a real TAP service, but it only serves Solar System small-bodies data, not stellar spectra"),
    ("—", "BOAO/KADC (Korea), Crimean Astrophysical Observatory", "archives existed but are now unreachable -- HTTP 410 Gone / site down, not just hard to find"),
    ("—", "ELODIE library v3.1 (Prugniel & Soubiran), LickX (Worthey et al. 2014)", "per-spectrum FITS on VizieR (III/251, J/A+A/561/A36), unreachable while CDS is down; the ELODIE archive itself (elodie) is tracked, and its OHP host is offline until a replacement archive in early 2027"),
    ("—", "Indo-US coudé feed library (Valdes et al. 2004)", "the NOIRLab host times out; the only working copy is a Google Drive folder, not a stable per-spectrum URL"),
    ("—", "sMILES (Knowles et al. 2021)", "semi-empirical: MILES stars corrected with theoretical differential spectra, not observations (MILES itself is tracked via svo_cab)"),
    ("—", "Tartu Observatory (Estonia), Girawali Observatory/IGO (India)", "inconclusive -- site unreachable during checks, not fully ruled out; worth a retry later"),
]

ARCHIVE_STATUS_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer — Archive Status</title>
  <style>""" + SHARED_STYLE + """</style>
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>""" + NAV_HTML + """
  <p class="note">Per-archive sync status, date coverage, and match breakdown, precomputed at export time -- refreshed with each snapshot publish, not live. "Last synced" is when the sync last completed a page, not when the data was observed; an archive mid-resync should be read as a work in progress. "Needs review" and "Skipped" aren't dropped -- see More Info for what those mean. See Instruments for the per-archive resolving-power breakdown.</p>
  <table class="compact">
    <tr>
      <th>Archive</th><th>Synced</th><th>Status</th><th>Span</th><th>Total</th>
      {% for label in category_labels %}<th>{{ label }}</th>{% endfor %}
    </tr>
    {% for a in archives %}
    <tr>
      <td>{{ a.display_name }}</td>
      <td>{{ a.last_run_at or "never" }}</td>
      <td>{{ a.last_run_status or "—" }}</td>
      <td>{{ a.obs_span or "—" }}</td>
      <td>{{ "{:,}".format(a.total) }}</td>
      {% for c in a.counts %}<td>{{ "{:,}".format(c) }}</td>{% endfor %}
    </tr>
    {% endfor %}
  </table>

  <hr>
  <h2>Known gaps</h2>
  <p class="note">Spectrographs known to exist at an already-implemented archive (or whole archives) that aren't tracked yet -- hand-maintained, not derived from the database. Most rows come from an exhaustive pass over Wikipedia's list of ~595 ground-based observatories plus a VO registry sweep, checking each directly rather than trusting a search summary; every candidate that cleared the bar has already shipped as its own archive module. See More Info for the broader "pointer database" scope note.</p>
  <table>
    <tr><th>Archive</th><th>Not yet tracked</th><th>Why</th></tr>
    {% for archive, missing, why in not_yet_tracked %}
    <tr><td>{{ archive }}</td><td>{{ missing }}</td><td>{{ why }}</td></tr>
    {% endfor %}
  </table>
""" + FOOTER_HTML + """
</body>
</html>
"""


@app.route("/status")
def archive_status():
    # Precomputed by scripts.export_to_parquet -- see its module for why
    # (same reasoning as the Leaderboard/Stats: the per-category counts
    # need a GROUP BY over the full, ever-growing holdings table).
    cur = get_cursor()
    cur.execute(
        "SELECT archive_code, display_name, last_run_at, last_run_status, rows_seen_last_run, "
        "min_obs_date, max_obs_date, category, n "
        "FROM archive_status ORDER BY display_name"
    )
    rows = _rows_as_dicts(cur)

    by_archive: dict[str, dict] = {}
    order: list[str] = []
    for r in rows:
        code = r["archive_code"]
        if code not in by_archive:
            by_archive[code] = {
                "display_name": r["display_name"],
                # Just a date -- the exact time this ran isn't useful and
                # made an archive mid-resync look like a finished, precise
                # measurement rather than a snapshot of work in progress.
                "last_run_at": r["last_run_at"].date().isoformat() if r["last_run_at"] else None,
                "last_run_status": r["last_run_status"],
                "min_obs_date": r["min_obs_date"],
                "max_obs_date": r["max_obs_date"],
                "counts": {},
                "total": 0,
            }
            order.append(code)
        if r["category"] is not None:
            by_archive[code]["counts"][r["category"]] = r["n"]
            by_archive[code]["total"] += r["n"]

    archives = [
        {
            "display_name": (
                f"{by_archive[code]['display_name']} {ARCHIVE_DATA_RELEASES[code]}"
                if code in ARCHIVE_DATA_RELEASES
                else by_archive[code]["display_name"]
            ),
            "last_run_at": by_archive[code]["last_run_at"],
            "last_run_status": by_archive[code]["last_run_status"],
            "obs_span": (
                f"{by_archive[code]['min_obs_date']} to {by_archive[code]['max_obs_date']}"
                if by_archive[code]["min_obs_date"]
                else None
            ),
            "total": by_archive[code]["total"],
            "counts": [by_archive[code]["counts"].get(cat, 0) for cat, _ in ARCHIVE_STATUS_CATEGORIES],
        }
        for code in order
    ]

    return render_template_string(
        ARCHIVE_STATUS_TEMPLATE,
        archives=archives,
        category_labels=[label for _, label in ARCHIVE_STATUS_CATEGORIES],
        not_yet_tracked=NOT_YET_TRACKED,
        active_tab="archive_status",
    )


INFO_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer — More Info</title>
  <style>""" + SHARED_STYLE + """</style>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>""" + NAV_HTML + """
  <h2>Who's using The Spectra Pointer?</h2>
  <p class="note">Country-level counts derived from this site's own request logs — client IPs are geocoded to a country and discarded in the same step (see <code>scripts/build_access_heatmap.py</code> for the full privacy reasoning). No IP address is ever written to disk by this project, and the underlying request log itself is trimmed on the same schedule (see <code>scripts/trim_access_log.py</code>); only the aggregate counts below are kept, and only for the trailing window shown. Counts include every client that requested the site (browsers, crawlers, unfiltered uptime checks), not just human visitors — treat this as indicative, not precise analytics.{% if access_heatmap_generated_at %} Last updated {{ access_heatmap_generated_at }}.{% endif %}</p>
  {% if access_heatmap_countries %}
    <div id="access-heatmap-plot" style="width: 100%; height: 450px;"></div>
    <p>{{ "{:,}".format(access_heatmap_total) }} requests across {{ access_heatmap_countries|length }} countries in the past {{ access_heatmap_window_days }} days.</p>
    <script>
      (function() {
        const countries = {{ access_heatmap_countries | tojson }};
        const maxCount = Math.max(...countries.map(c => c.count));
        // Same log10(n+1)-with-real-count-ticks treatment as the Archive
        // Status overlap heatmap below -- request counts by country span
        // orders of magnitude (the operator's own testing vs. a handful of
        // hits from elsewhere), so a linear scale would make every country
        // but the top one look the same near-white shade.
        const tickVals = [], tickText = [];
        for (let t = 1; t <= maxCount; t *= 10) {
          tickVals.push(Math.log10(t + 1));
          tickText.push(t.toLocaleString());
        }
        if (maxCount > 0 && tickVals[tickVals.length - 1] < Math.log10(maxCount + 1)) {
          tickVals.push(Math.log10(maxCount + 1));
          tickText.push(maxCount.toLocaleString());
        }
        Plotly.newPlot('access-heatmap-plot', [{
          type: 'choropleth',
          locationmode: 'country names',
          locations: countries.map(c => c.country),
          z: countries.map(c => Math.log10(c.count + 1)),
          customdata: countries.map(c => c.count),
          colorscale: [[0, '#cde2fb'], [0.25, '#6da7ec'], [0.5, '#2a78d6'], [0.75, '#1c5cab'], [1, '#0d366b']],
          marker: { line: { color: '#fff', width: 0.5 } },
          hovertemplate: '%{location}: %{customdata:,} requests<extra></extra>',
          colorbar: { title: { text: 'requests' }, tickvals: tickVals, ticktext: tickText },
        }], {
          // Every country drawn in grey underneath, so countries with no
          // visitors still read as "none" rather than vanishing from the map.
          geo: {
            projection: { type: 'natural earth' }, showframe: false, bgcolor: 'rgba(0,0,0,0)',
            showcoastlines: true, coastlinecolor: '#aaa', coastlinewidth: 0.5,
            showcountries: true, countrycolor: '#d4d4d4', countrywidth: 0.5,
            showland: true, landcolor: '#f4f4f4',
          },
          margin: { t: 10, b: 10, l: 0, r: 0 },
        }, { responsive: true });
      })();
    </script>
  {% else %}
    <p>No data yet.</p>
  {% endif %}

  <h2>How matching works</h2>
  <p>Every archive record goes through up to three confident match methods at sync time, tried in this order, and the first one that succeeds wins. Records that none of them can place get a fourth, deliberately low-confidence positional fallback later on:</p>
  <ol>
    <li><b>direct_gaia_column</b> — the archive already reports a Gaia DR3 source_id for the record (e.g. DESI, LAMOST, GALAH, SDSS-V). This is just a lookup against the tracked-star list, not a positional or name match, so it's the most reliable method.</li>
    <li><b>name_resolved</b> — no Gaia column, but the archive's reported target name matches one of a tracked star's cached SIMBAD aliases. Tried <b>before</b> position deliberately: Gaia's single-star astrometric solution can be biased for close visual binaries, which can break a positional match even with otherwise-correct proper motion — an identifier match sidesteps that failure mode entirely. Still sanity-checked against the record's own reported position when one is present (within 10 arcmin) — a name match whose own position is nowhere near that star falls through to positional matching instead of being trusted blindly. A Gaia source_id written inside the target name (e.g. feh_TARG4144158418573343744) counts too, if the sky position the id encodes agrees with the record's own to the same 10 arcmin.</li>
    <li><b>positional_easy_match</b> — no Gaia column and no name match (or a name match that failed the sanity check above). The record's reported RA/Dec is checked against tracked stars only (not the full Gaia catalog), each candidate's proper motion propagated to the observation's epoch, within a 1.0 arcsecond radius (wider for a couple of instruments, see below). Exactly one candidate within radius → matched. More than one → <b>needs_review</b> (ambiguous, gaia_source_id left unassigned). Zero → recorded as <b>skipped</b> (see below) rather than dropped — unless a name match was rejected just above, in which case it's <b>needs_review</b> instead: a rejected name match is often still correct (e.g. the archive's own logged position for that one exposure is simply wrong), so it's kept visible for confirmation rather than dropped with no candidate at all.</li>
    <li><b>shitty_positional_match</b> — a deliberately low-confidence fallback for skipped records that still carry a reported RA/Dec. It runs in the periodic reconcile pass, not during the sync itself. The search widens to 60 arcseconds and covers the full Gaia DR3 catalog, not just tracked stars, with every candidate's proper motion propagated to the observation's epoch. A candidate is picked like this:
      <ul>
        <li>A Bright Star Catalogue star in range wins outright, since nothing Gaia sees can outshine a naked-eye star. If two BSC stars are in range at similar distances (a close visual binary such as Alpha Cen A/B), no star is picked.</li>
        <li>Otherwise, candidates fainter than that archive's faintness ceiling are dropped. The ceiling is the G magnitude below which 99% of the archive's confirmed matches fall, or G=18 for archives not measured yet.</li>
        <li>A single remaining candidate wins. With two or more, the brightest wins only if it is at least 2 magnitudes brighter than the next.</li>
        <li>No star is picked if a fainter candidate sits more than 3× closer than the winner.</li>
      </ul>
      A Gaia star that wins but isn't tracked yet is added to the tracked-star list. Whether or not a star is picked, the record moves to <b>needs_review</b> and is never marked <b>matched</b>: the evidence is "brightest plausible star nearby", which is an inference, not an identifier. Picked records still appear on that star's page, with Match "needs_review" and Method "shitty_positional_match", so treat them as probable rather than confirmed.</li>
  </ol>
  <p class="note">The 1.0" radius is widened for one instrument whose reported pointings carry a measured, systematic offset from the true star position: NOIRLab/CHIRON (60"), chosen by simulating several radii against records already matched by name.</p>
  <p class="note">Some spectrographs report positions that are consistently off, by an amount that changes over the years: ESO/FEROS went from about 12" in 2012 to 97" in 2026. Spectra matched by name give the star's true position, so for each instrument and week with enough of them, the typical offset is measured and removed before the fallback search above. It is only used in weeks where the offset is at least 5" and at least twice its star-to-star scatter. The reported position shown on this site is always the archive's own. Records from other instruments with a pointing offset larger than the radius end up skipped rather than mismatched. The fallback above recovers many of them as tentative matches.</p>

  <h2>What's likely missing</h2>
  <p>This is a "pointer" database, not a spectra archive — it tracks whether an archive has a spectrum for a star and links to it, not the spectrum data (flux/wavelength arrays) itself. A few concrete, known gaps beyond that:</p>
  <ul>
    <li><b>Archives and instruments not yet tracked</b>: see the Archive Status tab's Known gaps table (whole archives not yet public or investigated, like WEAVE/4MOST/JUST, and specific instruments at already-implemented archives like CARMENES's co-added template library).</li>
    <li><b>Name resolution gaps</b>: not every archive-reported target name resolves to a tracked star via SIMBAD, and it varies a lot by archive — some archives (e.g. NOIRLab) report a much higher fraction of unresolvable names than others, often because the reported name is a survey-internal field ID or calibration marker rather than an actual star name. These records aren't dropped. If they carry a position, the shitty_positional_match fallback (see How matching works above) gives them a tentative needs_review match where it can. If they don't, they stay <b>skipped</b> so they can be attached to a real Gaia source later, manually or through crowd-sourced triage. See the Skipped records section below for live, per-archive counts.</li>
    <li><b>Gaia XP continuous spectra</b>: flagged as available per-star (see the "Gaia XP continuous" field on a star's page) but not ingested as data — same lean-pointer tradeoff as everything else here.</li>
    <li><b>SDSS legacy vs. SDSS-V</b>: legacy optical spectroscopy is capped at MJD 58932 (~2020); anything after that boundary lives in the separate SDSS-V optical archive instead, on a different pipeline.</li>
  </ul>

  <p class="note">See Archive Status for sync dates, per-archive match breakdown, and known gaps; Instruments for the resolving-power breakdown; and Leaderboard for catalog-wide holdings-by-archive/method breakdowns.</p>

  <h2>How reduction status is tracked</h2>
  <p>Each holding carries a coarse <b>raw</b> / <b>reduced</b> / <b>unknown</b> label in its "Reduction" column (see the tables below), deliberately simplified from the underlying IVOA ObsCore <code>calib_level</code> scale (0=raw telemetry, 1=instrument-signature-removed, 2=calibrated to standard units, 3=enhanced/combined) — anything above level 1 is bucketed as "reduced" here. This is only set when an archive's sync module has good grounds to know it; otherwise it's left as <b>unknown</b> rather than guessed. Three ways it gets set:</p>
  <ul>
    <li><b>From a real calib_level column</b>: for archives queried via ObsCore/TAP (ESO, CFHT/CADC, DAO, Gemini, OIRSA, MAST, MAST/JWST), the archive reports calib_level per record and it's mapped directly.</li>
    <li><b>Hardcoded, because the archive's access path only ever serves one kind of product</b>: survey pipeline archives with no raw counterpart (SDSS legacy/V, LAMOST, LAMOST MRS, GALAH, RAVE, DESI, Gemini GHOST/IGRINS via GOA) are marked <b>reduced</b>. KOA and <b>NOIRLab</b> are marked <b>raw</b> — NOIRLab's sync query explicitly filters to <code>proc_type = "raw"</code> at the source, so every NOIRLab record this project has ever ingested is an unreduced exposure; there are no reduced NOIRLab spectra to find here, by construction of the query rather than a gap in tracking.</li>
    <li><b>Derived from the file itself</b>: NAOJ inspects the access URL/format of each product to infer raw vs. reduced.</li>
  </ul>
  <p class="note">A handful of archives don't set this field yet, so their holdings sit at <b>unknown</b> even where the true status is actually known with confidence — most notably <b>HARPS-N (TNG)</b>: every record synced from it is a raw exposure (the sync module already dedupes on the raw, unprocessed FITS filename specifically to avoid double-counting each DRS pipeline data product as a separate observation), but that fact isn't yet propagated into the reduction_status field. BeSS is a softer case worth flagging in the other direction: it's marked <b>reduced</b>, but that only means wavelength-calibrated, not flux-calibrated — a real but weaker claim than the "reduced" label implies for e.g. an ESO calib_level-2 spectrum. Treat "unknown" as "not yet recorded," not as "confirmed unclassifiable."</p>
  <h2>Direct download or via the archive</h2>
  <p>The "Direct download" column (<code>direct_download</code> in every CSV export) says whether a record's link hands back the spectrum itself — <b>yes</b>: a FITS/table/VOTable file you can fetch with <code>curl</code> or <code>wget</code> — or <b>no</b>: it opens a page on the archive's own site (a dataset page, search form, DataLink list or directory) that you have to go through first, as with Gemini (its archive needs a login session cookie), CADC-hosted CFHT, Chandra, LBT, NEID and the IRSA-hosted IRTF summaries. Blank means the archive's behavior isn't known yet. It's set per archive from real requests against each archive's link formats, so a <b>yes</b> link can still fail for an individual record (e.g. data still under a proprietary period).</p>
  <p class="note"><b>ESO Science Archive</b> (Phase 3, pipeline-reduced) and <b>ESO Archive (Raw)</b> (unreduced exposures) are two separate archive_codes because a substantial slice of ESO's holdings — tens of thousands of raw HARPS/UVES/ESPRESSO frames per well-observed target — has no Phase 3 counterpart at all. Since the two source tables share no join key, a periodic reconciliation pass deletes any raw holding whose instrument and observation date match an already-synced Phase 3 holding for the same star, so a raw exposure disappears once ESO deposits its reduced counterpart rather than double-counting the same observation twice.</p>

  <h2>Needs-review queue</h2>
  <p class="note">Three kinds of record land here (see How matching works above). Some are ambiguous positional matches, with 2+ tracked stars within the match radius. Some are rejected name matches with no positional match. The rest went through the shitty_positional_match fallback: those either carry a tentative star assignment or had no candidate confident enough to pick. None of these is a confirmed match. Showing the {{ needs_review|length }} most recent{% if needs_review_total > needs_review|length %} of {{ "{:,}".format(needs_review_total) }} total{% endif %}.</p>
  {% if needs_review %}
    <table class="compact">
      <tr><th>Archive</th><th>Reported name</th><th>RA, Dec</th><th>Date</th><th>Separation</th><th>Reduction</th></tr>
      {% for r in needs_review %}
      <tr>
        <td>{{ r.display_name }}</td>
        <td>{{ r.raw_target_name or "—" }}</td>
        <td>{{ "%.4f, %.4f"|format(r.raw_ra, r.raw_dec) if r.raw_ra is not none and r.raw_dec is not none else "—" }}</td>
        <td>{{ r.obs_date or "—" }}</td>
        <td>{{ '%.2f"'|format(r.theta_arcsec) if r.theta_arcsec is not none else "—" }}</td>
        <td>{{ r.reduction_status }}</td>
      </tr>
      {% endfor %}
    </table>
  {% else %}
    <p>None yet.</p>
  {% endif %}

  <h2>Skipped records</h2>
  <p class="note">No candidate at all. These records have an untracked or invalid direct Gaia id, have a missing or invalid position or date, or had nothing within the 1.0" radius and are waiting for the next shitty_positional_match pass. That pass moves every record it processes to needs review. Kept with the raw reported name/position for later review (manual or crowd-sourced), not discarded.</p>
  <table>
    <tr><th>Archive</th><th>Skipped</th></tr>
    {% for r in skipped_by_archive %}
    <tr><td><a href="/info?archive={{ r.archive_code }}#skipped-list">{{ r.display_name }}</a></td><td>{{ "{:,}".format(r.n) }}</td></tr>
    {% endfor %}
  </table>

  <h3 id="skipped-list">{% if archive_filter %}{{ archive_filter }} — {% endif %}Most recent skipped{% if archive_filter %} <a href="/info">(clear filter)</a>{% endif %}</h3>
  {% if skipped %}
    <table class="compact">
      <tr><th>Archive</th><th>Reported name</th><th>RA, Dec</th><th>Date</th><th>Reduction</th></tr>
      {% for r in skipped %}
      <tr>
        <td>{{ r.display_name }}</td>
        <td>{{ r.raw_target_name or "—" }}</td>
        <td>{{ "%.4f, %.4f"|format(r.raw_ra, r.raw_dec) if r.raw_ra is not none and r.raw_dec is not none else "—" }}</td>
        <td>{{ r.obs_date or "—" }}</td>
        <td>{{ r.reduction_status }}</td>
      </tr>
      {% endfor %}
    </table>
  {% else %}
    <p>None yet.</p>
  {% endif %}
""" + FOOTER_HTML + """
</body>
</html>
"""


CITATION_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer — Citation</title>
  <style>""" + SHARED_STYLE + """</style>
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>""" + NAV_HTML + """
  <p>There will eventually be a journal article for this app, but in the meanwhile you can use the Zenodo DOI for acknowledging The Spectra Pointer: <a href="https://doi.org/10.5281/zenodo.22698835">https://doi.org/10.5281/zenodo.22698835</a></p>
  <p>If you make use of this page for your research, please use the following acknowledgement: "This research has made use of The Spectra Pointer database, operated at Georgia State University, Atlanta, Georgia"</p>
  <p>Source code: <a href="https://github.com/zachway/spectra_pointer" target="_blank" rel="noopener">github.com/zachway/spectra_pointer</a></p>
""" + FOOTER_HTML + """
</body>
</html>
"""


@app.route("/citation")
def citation():
    return render_template_string(CITATION_TEMPLATE, active_tab="citation")


@app.route("/info")
def info():
    # needs_review/skipped_by_archive/skipped (and needs_review_total, in
    # stats_summary) are precomputed by scripts.export_to_parquet -- this
    # route used to run these as four separate live queries against
    # spectroscopy_holdings (a 1GB+ remote Parquet file) on every request,
    # the same slow-page shape already fixed for /sky, /leaderboard, and
    # /triage. See export_to_parquet's NEEDS_REVIEW_QUERY/SKIPPED_QUERY for
    # the full reasoning.
    cur = get_cursor()
    cur.execute("SELECT needs_review_total FROM stats_summary")
    needs_review_total = cur.fetchone()[0]

    cur.execute(
        "SELECT display_name, raw_target_name, raw_ra, raw_dec, obs_date, theta_arcsec, reduction_status "
        "FROM needs_review"
    )
    needs_review = _rows_as_dicts(cur)

    cur.execute("SELECT archive_code, display_name, n FROM skipped_by_archive ORDER BY n DESC")
    skipped_by_archive = _rows_as_dicts(cur)

    cur.execute("SELECT generated_at, total_requests, window_days, countries FROM access_heatmap")
    access_heatmap_row = cur.fetchone()
    access_heatmap_generated_at, access_heatmap_total, access_heatmap_window_days, access_heatmap_countries = access_heatmap_row

    # The per-archive filter is a rare, deliberate user action (not the
    # default page load), and cheap once narrowed to one archive_code -- kept
    # as a live query rather than precomputing one skipped-records table per
    # archive_code up front.
    archive_filter = request.args.get("archive", "").strip()
    if archive_filter:
        cur.execute(
            """
            SELECT a.display_name, h.raw_target_name, h.raw_ra, h.raw_dec, h.obs_date, h.reduction_status
            FROM spectroscopy_holdings h
            JOIN archives a ON a.archive_code = h.archive_code
            WHERE h.match_status = 'skipped' AND h.archive_code = ?
            ORDER BY h.updated_at DESC
            LIMIT 20
            """,
            [archive_filter],
        )
        skipped = _rows_as_dicts(cur)
    else:
        cur.execute(
            "SELECT display_name, raw_target_name, raw_ra, raw_dec, obs_date, reduction_status FROM skipped"
        )
        skipped = _rows_as_dicts(cur)

    return render_template_string(
        INFO_TEMPLATE, active_tab="info",
        needs_review=needs_review, needs_review_total=needs_review_total,
        skipped=skipped, skipped_by_archive=skipped_by_archive, archive_filter=archive_filter,
        access_heatmap_generated_at=access_heatmap_generated_at, access_heatmap_total=access_heatmap_total,
        access_heatmap_window_days=access_heatmap_window_days, access_heatmap_countries=access_heatmap_countries,
    )


def _parse_batch_lines(text: str) -> list[str]:
    seen = set()
    entries = []
    # A UTF-8 BOM (Excel's "CSV UTF-8" export writes one) would otherwise glue
    # itself onto the first entry -- turning a numeric source_id into a
    # "name", or hiding a header row from _is_batch_header_row below.
    for raw_line in text.lstrip("﻿").splitlines():
        entry = raw_line.strip()
        if not entry or entry in seen:
            continue
        seen.add(entry)
        entries.append(entry)
    return entries


# Column-header labels a one-column upload plausibly starts with (compared
# after _is_batch_header_row's normalization). Deliberately an explicit
# allowlist rather than a "first line doesn't look like the rest" heuristic:
# a list of star names legitimately starts with a non-numeric line, so only a
# label that can't be a real star name or source_id is safe to drop.
BATCH_HEADER_LABELS = frozenset({
    "source_id", "sourceid", "source", "source_ids",
    "gaia_source_id", "gaia_sourceid", "gaia_id", "gaiaid", "gaia_dr3_source_id", "gaia_dr3_id",
    "dr3_source_id", "dr3_id",
    "gaia_dr4_source_id", "gaia_dr4_id", "dr4_source_id", "dr4_id",
    "id", "ids", "identifier", "identifiers", "main_id", "designation",
    "name", "names", "star", "stars", "star_name", "starname", "star_names",
    "target", "targets", "target_name", "targetname",
    "object", "objects", "object_name", "objectname", "objname",
    "query",
})


def _is_batch_header_row(entry: str) -> bool:
    label = entry.strip().strip("\"'#").strip().lower()
    label = re.sub(r"[\s\-]+", "_", label)
    return label in BATCH_HEADER_LABELS


def _dr4_only_batch_stars(cur, dr4_ids: list[int], adv_filters) -> dict[int, tuple[dict, list[dict]]]:
    """DR4 id -> (star row, holdings) for DR4-only stars (gaia_source_id NULL)
    among these ids; holdings filtered by the advanced-search options."""
    if not dr4_ids:
        return {}
    ph = ", ".join("?" for _ in dr4_ids)
    cur.execute(
        f"SELECT star_id, gaia_dr4_source_id, name_aliases, input_name FROM stars "
        f"WHERE gaia_source_id IS NULL AND gaia_dr4_source_id IN ({ph})",
        list(dr4_ids),
    )
    stars = {r["star_id"]: r for r in _rows_as_dicts(cur)}
    if not stars:
        return {}
    sph = ", ".join("?" for _ in stars)
    cur.execute(
        f"""
        SELECT h.star_id, a.archive_code, a.display_name, h.instrument, h.obs_date, h.program_id,
               h.match_status, h.match_method, h.reduction_status, h.archive_url
        FROM spectroscopy_holdings h JOIN archives a ON a.archive_code = h.archive_code
        WHERE h.star_id IN ({sph})
        ORDER BY a.display_name, h.instrument, h.obs_date
        """,
        list(stars),
    )
    holdings: dict[int, list[dict]] = {sid: [] for sid in stars}
    for h in _rows_as_dicts(cur):
        if not adv_filters or _holding_matches_advanced_filters(h, adv_filters):
            holdings[h["star_id"]].append(h)
    return {s["gaia_dr4_source_id"]: (s, holdings[sid]) for sid, s in stars.items()}


# Batch search by position. Every coordinate goes through one scan of the
# table plus a hash join on sky cells, not one cone search each, so cost is
# nearly independent of list length. Measured on joy 2026-12-28 for the scan
# step (17.9M stars / 47.4M position-bearing records, 10" radius), CPU
# seconds at 1 / 10,000 / 100,000 coordinates: stars 1.1 / 1.4 / 2.1,
# records 4.3 / 4.4 / 6.3. The coordinate cap therefore just matches
# MAX_NAME_LOOKUPS; what can actually blow up is the number of matches (tens
# of thousands of junk records share placeholder positions like 0,0), which
# BATCH_COORD_MAX_ROWS bounds.
BATCH_MAX_COORDS = 2000
BATCH_COORD_DEFAULT_RADIUS_ARCSEC = 5.0
BATCH_COORD_MAX_RADIUS_ARCSEC = 300.0
BATCH_COORD_MAX_ROWS = 200_000
# Rows shown on the page; the CSV has all of them.
BATCH_COORD_MAX_DISPLAY_ROWS = 2000
# Per query, under Apache's 60 s proxy timeout.
BATCH_COORD_TIMEOUT_SECONDS = 25.0

app.jinja_env.globals.update(
    batch_max_coords=BATCH_MAX_COORDS,
    batch_default_radius=BATCH_COORD_DEFAULT_RADIUS_ARCSEC,
    batch_max_radius=BATCH_COORD_MAX_RADIUS_ARCSEC,
)

# Sky cells for the join: 0.1 deg Dec zones split into 1 deg RA bins, except
# within 1 deg of a pole, where a zone is a single cell (RA bins get
# arbitrarily narrow there). Zone height must stay above the max radius.
_CELL_ZONES_PER_DEG = 10
_CELL_POLAR_ZONE = 89 * _CELL_ZONES_PER_DEG


def _sky_cells(ra: float, dec: float, radius_deg: float) -> list[int]:
    """Every cell a cone could touch. Must agree with _sky_cell_sql."""
    cells = []
    for zone in range(math.floor((dec - radius_deg) * _CELL_ZONES_PER_DEG),
                      math.floor((dec + radius_deg) * _CELL_ZONES_PER_DEG) + 1):
        if zone >= _CELL_POLAR_ZONE or zone < -_CELL_POLAR_ZONE:
            cells.append(zone * 360)
            continue
        # The cone's RA half-width. A cone reaching a non-polar zone is
        # centred well short of the pole, so the ratio stays below 1.
        half = math.degrees(math.asin(math.sin(math.radians(radius_deg)) / math.cos(math.radians(dec))))
        bins = {b % 360 for b in range(math.floor(ra - half), math.floor(ra + half) + 1)}
        cells.extend(zone * 360 + b for b in bins)
    return cells


def _sky_cell_sql(ra: str, dec: str) -> str:
    zone = f"CAST(floor({dec} * {_CELL_ZONES_PER_DEG}) AS BIGINT)"
    return (f"{zone} * 360 + CASE WHEN {zone} >= {_CELL_POLAR_ZONE} OR {zone} < -{_CELL_POLAR_ZONE} THEN 0 "
            f"ELSE CAST(floor((({ra} % 360) + 360) % 360) AS BIGINT) END")


def _parse_coord_pair(entry: str) -> tuple[float, float]:
    """One "RA Dec" line -> degrees. Raises ValueError if it isn't one."""
    entry = entry.replace('"', "")
    if re.search(r"[,;\t]", entry):
        parts = [p.strip() for p in re.split(r"[,;\t]", entry) if p.strip()]
        if len(parts) != 2:
            raise ValueError("expected two columns")
        ra_text, dec_text = parts
    else:
        # Space-separated, where sexagesimal values may contain spaces too:
        # Dec starts at its sign, or else halfway ("12 34 56 05 06 07").
        tokens = entry.split()
        signed = [i for i, t in enumerate(tokens) if i and t[0] in "+-"]
        if len(signed) == 1:
            split = signed[0]
        elif not signed and len(tokens) in (2, 4, 6):
            split = len(tokens) // 2
        else:
            raise ValueError("can't tell RA from Dec")
        ra_text, dec_text = " ".join(tokens[:split]), " ".join(tokens[split:])
    ra, dec = _parse_coord(ra_text, is_ra=True), _parse_coord(dec_text, is_ra=False)
    if not (math.isfinite(ra) and -90.0 <= dec <= 90.0):
        raise ValueError("out of range")
    return ra % 360.0, dec


def _batch_cone_match(cur, table: str, id_col: str, ra_col: str, dec_col: str,
                      coords: list[tuple[int, float, float]], radius_deg: float) -> list[tuple[int, int, float]]:
    """(coordinate index, row id, separation in degrees) for every row of
    `table` within radius_deg of each (index, ra, dec), at most
    BATCH_COORD_MAX_ROWS + 1 of them (the caller treats the extra one as
    "too many")."""
    cells = [[i, ra, dec, cell] for i, ra, dec in coords for cell in _sky_cells(ra, dec, radius_deg)]
    decs = [c[2] for c in coords]
    _execute_with_timeout(
        cur,
        f"""
        WITH cells AS (
            SELECT CAST(v[1] AS INTEGER) AS i, v[2] AS ra0, v[3] AS dec0, CAST(v[4] AS BIGINT) AS cell
            FROM (SELECT unnest(from_json(?, '[["DOUBLE"]]')) AS v)
        ), pairs AS (
            -- haversine: acos loses precision at arcsecond separations
            SELECT c.i, t.row_id,
                degrees(2 * asin(least(1.0, sqrt(
                    pow(sin(radians(t.dec1 - c.dec0) / 2), 2) +
                    cos(radians(c.dec0)) * cos(radians(t.dec1)) * pow(sin(radians(t.ra1 - c.ra0) / 2), 2)
                )))) AS sep_deg
            FROM (
                SELECT {id_col} AS row_id, {ra_col} AS ra1, {dec_col} AS dec1, {_sky_cell_sql(ra_col, dec_col)} AS cell
                FROM {table}
                WHERE {dec_col} BETWEEN ? AND ? AND isfinite({ra_col})
            ) t
            JOIN cells c ON c.cell = t.cell
        )
        SELECT i, row_id, sep_deg FROM pairs WHERE sep_deg <= ? LIMIT {BATCH_COORD_MAX_ROWS + 1}
        """,
        [json.dumps(cells), max(-90.0, min(decs) - radius_deg), min(90.0, max(decs) + radius_deg), radius_deg],
        BATCH_COORD_TIMEOUT_SECONDS,
    )
    return cur.fetchall()


def _rows_by_id(cur, sql: str, ids: set[int]) -> list[dict]:
    """Run `sql`, whose only parameter is a JSON list of ids."""
    _execute_with_timeout(cur, sql, [json.dumps(sorted(ids))], BATCH_COORD_TIMEOUT_SECONDS)
    return _rows_as_dicts(cur)


class _TooManyRows(Exception):
    pass


def _batch_coord_stars(cur, coords, radius_deg, adv_filters, want_holdings: bool) -> dict[int, list[dict]]:
    """Coordinate index -> tracked stars near it, nearest first."""
    pairs = _batch_cone_match(cur, "stars", "star_id", "ra", "dec", coords, radius_deg)
    if len(pairs) > BATCH_COORD_MAX_ROWS:
        raise _TooManyRows
    if not pairs:
        return {}
    ids = {p[1] for p in pairs}
    ids_sql = "SELECT unnest(from_json(?, '[\"BIGINT\"]'))"
    stars = {r["star_id"]: r for r in _rows_by_id(
        cur,
        f"""
        SELECT star_id, gaia_source_id, gaia_dr4_source_id, bsc_hr_number, ra, dec, phot_g_mean_mag,
               name_aliases, input_name
        FROM stars WHERE star_id IN ({ids_sql})
        """, ids)}
    counts = {r["star_id"]: r["n"] for r in _rows_by_id(
        cur, f"SELECT star_id, count(*) AS n FROM spectroscopy_holdings WHERE star_id IN ({ids_sql}) GROUP BY star_id",
        ids)}
    holdings: dict[int, list[dict]] = defaultdict(list)
    if adv_filters or want_holdings:
        if sum(counts.get(p[1], 0) for p in pairs) > BATCH_COORD_MAX_ROWS:
            raise _TooManyRows
        for h in _rows_by_id(
            cur,
            f"""
            SELECT h.star_id, a.archive_code, a.display_name, h.instrument, h.obs_date, h.program_id,
                   h.match_status, h.match_method, h.reduction_status, h.archive_url
            FROM spectroscopy_holdings h JOIN archives a ON a.archive_code = h.archive_code
            WHERE h.star_id IN ({ids_sql})
            ORDER BY a.display_name, h.instrument, h.obs_date
            """, ids):
            if not adv_filters or _holding_matches_advanced_filters(h, adv_filters):
                holdings[h["star_id"]].append(h)
        counts = {sid: len(rows) for sid, rows in holdings.items()}
    for sid, star in stars.items():
        star["known_as"] = _known_as(star)
        star["search_q"] = _search_q(star)
        star["holdings_count"] = counts.get(sid, 0)
        star["holdings"] = holdings.get(sid, [])
        star["adv_matches"] = sorted({archive_instrument_label(h["display_name"], h["instrument"])
                                      for h in star["holdings"]}) if adv_filters else []
    found: dict[int, list[dict]] = defaultdict(list)
    for i, sid, sep in sorted(pairs, key=lambda p: (p[0], p[2], p[1])):
        found[i].append({**stars[sid], "sep_arcsec": sep * 3600.0})
    return found


def _batch_coord_records(cur, coords, radius_deg, adv_filters) -> dict[int, list[dict]]:
    """Coordinate index -> archive records reported near it (matched to a
    star or not), nearest first."""
    pairs = _batch_cone_match(cur, "spectroscopy_holdings_by_position", "id", "raw_ra", "raw_dec", coords, radius_deg)
    if len(pairs) > BATCH_COORD_MAX_ROWS:
        raise _TooManyRows
    if not pairs:
        return {}
    records = {r["id"]: r for r in _rows_by_id(
        cur,
        """
        SELECT h.id, a.archive_code, a.display_name, a.display_name AS archive, h.instrument, h.obs_date,
               h.match_status, h.raw_target_name, h.raw_ra, h.raw_dec, h.program_id, h.reduction_status, h.archive_url
        FROM spectroscopy_holdings h JOIN archives a ON a.archive_code = h.archive_code
        WHERE h.id IN (SELECT unnest(from_json(?, '["BIGINT"]')))
        """, {p[1] for p in pairs})}
    found: dict[int, list[dict]] = defaultdict(list)
    for i, rid, sep in sorted(pairs, key=lambda p: (p[0], p[2], p[1])):
        r = records.get(rid)
        if r is None or (adv_filters and not _holding_matches_advanced_filters(r, adv_filters)):
            continue
        found[i].append({**r, "sep_arcsec": sep * 3600.0,
                         "direct_download": _direct_download_label(r["archive_code"], r["archive_url"])})
    return found


def _batch_coord_search(entries: list[str], export_csv: bool, adv_filters: dict | None):
    unmatched = bool(request.form.get("search_unmatched"))
    radius_text = request.form.get("radius", "").strip()

    def render(error=None, note=None, results=None):
        return _blank_batch(batch_error=error, batch_note=note, batch_results=results, adv_active=bool(adv_filters),
                            batch_entries=entries, batch_kind="coords", batch_radius=radius_text,
                            batch_unmatched=unmatched)

    try:
        radius = float(radius_text) if radius_text else BATCH_COORD_DEFAULT_RADIUS_ARCSEC
    except ValueError:
        radius = math.nan
    if not (math.isfinite(radius) and radius > 0):
        return render(error="Radius must be a positive number of arcseconds.")
    radius = min(radius, BATCH_COORD_MAX_RADIUS_ARCSEC)
    radius_text = f"{radius:g}"

    notes = []
    # A first line with a word in it is a column header ("ra,dec", "RAJ2000
    # DEJ2000"), not a mistyped position -- sexagesimal units are one letter.
    if entries and re.search(r"[A-Za-z]{2,}", entries[0]):
        notes.append(f"The first line ({entries[0]!r}) looked like a column header and was skipped.")
        entries = entries[1:]
    if not entries:
        return render(error="No coordinates found in the upload.")
    if len(entries) > BATCH_MAX_COORDS:
        notes.append(f"{len(entries) - BATCH_MAX_COORDS:,} line(s) beyond the {BATCH_MAX_COORDS:,} cap were skipped entirely.")
        entries = entries[:BATCH_MAX_COORDS]

    coords = []
    unreadable = set()
    for i, entry in enumerate(entries):
        try:
            coords.append((i, *_parse_coord_pair(entry)))
        except ValueError:
            unreadable.add(i)
    if not coords:
        return render(error="None of these lines could be read as coordinates. Use RA then Dec, in decimal degrees or "
                            "sexagesimal (e.g. 12:34:56.7 -05:06:07; RA in hours).")
    if unreadable:
        notes.append(f"{len(unreadable):,} line(s) couldn't be read as coordinates.")

    cur = get_cursor()
    try:
        if unmatched:
            found = _batch_coord_records(cur, coords, radius / 3600.0, adv_filters)
        else:
            found = _batch_coord_stars(cur, coords, radius / 3600.0, adv_filters, want_holdings=export_csv)
    except TimeoutError:
        return render(error="This search took too long and was cancelled -- try a smaller radius or a shorter list.")
    except _TooManyRows:
        return render(error=f"This search matches more than {BATCH_COORD_MAX_ROWS:,} records -- try a smaller radius "
                            "or split the list.")

    # Every input line gets at least one row, so none vanish silently.
    kind = "record" if unmatched else "star"
    rows = []
    for i, entry in enumerate(entries):
        if i in found:
            rows.extend({"query": entry, "status": "found", **r} for r in found[i])
        else:
            status = "not readable as coordinates" if i in unreadable else f"no {kind} within radius"
            rows.append({"query": entry, "status": status, "sep_arcsec": None})

    if export_csv:
        if unmatched:
            fields = ["query", "status", "archive", "raw_target_name", "raw_ra", "raw_dec", "sep_arcsec", "match_status",
                      "instrument", "obs_date", "program_id", "reduction_status", "direct_download", "archive_url"]
            csv_rows = rows
        else:
            # One row per holding, like the source_id/name batch CSV.
            star_fields = ["query", "status", "gaia_source_id", "gaia_dr4_source_id", "known_as", "ra", "dec",
                           "sep_arcsec", "phot_g_mean_mag"]
            fields = star_fields + ["archive", "instrument", "obs_date", "program_id", "match_status", "match_method",
                                    "reduction_status", "direct_download", "archive_url"]
            csv_rows = []
            for r in rows:
                base = {f: r.get(f) for f in star_fields}
                csv_rows.extend(
                    {**base, **h, "archive": h["display_name"],
                     "direct_download": _direct_download_label(h["archive_code"], h["archive_url"])}
                    for h in r.get("holdings", []))
                if not r.get("holdings"):
                    csv_rows.append(base)
        return _csv_response(fields, [{f: r.get(f) for f in fields} for r in csv_rows],
                             f"spectra_pointer_batch_coordinates{'_unmatched' if unmatched else ''}.csv")

    n_found = sum(len(v) for v in found.values())
    notes.insert(0, f'{len(coords):,} position(s) searched within {radius:g}": {n_found:,} {kind}(s) found '
                    f"near {len(found):,} of them.")
    if len(rows) > BATCH_COORD_MAX_DISPLAY_ROWS:
        notes.append(f"Showing the first {BATCH_COORD_MAX_DISPLAY_ROWS:,} of {len(rows):,} rows; the CSV has all of them.")
    if adv_filters:
        notes.append("Records are filtered by the advanced search options." if unmatched
                     else "Holdings counts are filtered by the advanced search options.")
    return render(note=" ".join(notes), results=rows[:BATCH_COORD_MAX_DISPLAY_ROWS])


@app.route("/batch", methods=["POST"])
def batch_search():
    export_csv = request.form.get("format", "").strip().lower() == "csv"
    adv_filters = _parse_advanced_filters()
    uploaded = request.files.get("file")
    if uploaded and uploaded.filename:
        text = uploaded.read().decode("utf-8", errors="replace")
    else:
        text = request.form.get("names", "")

    entries = _parse_batch_lines(text)
    if request.form.get("kind") == "coords":
        return _batch_coord_search(entries, export_csv, adv_filters)
    # A CSV's column-header row (e.g. "source_id") isn't an entry -- left in,
    # it gets sent to SIMBAD and reported back as an unresolved star name.
    skipped_header = None
    if entries and _is_batch_header_row(entries[0]):
        skipped_header = entries.pop(0)
    if not entries:
        return _blank_batch(batch_error="No names or source_ids found in the upload.", adv_active=bool(adv_filters))

    # Which release bare numeric ids belong to: the form's option, or DR4 if
    # the skipped header line says so (e.g. "gaia_dr4_source_id"). "Gaia
    # DR3/DR4 <id>" entries name their own release either way.
    release = _requested_gaia_release()
    if skipped_header and DR4_SEARCH_AVAILABLE and "dr4" in skipped_header.lower():
        release = "dr4"
    elif skipped_header and "dr3" in skipped_header.lower():
        release = "dr3"
    parsed = {e: _split_gaia_designation(e, release) for e in entries}

    id_entries = [e for e in entries if parsed[e][0].isdigit()]
    name_entries = [e for e in entries if not parsed[e][0].isdigit()]

    truncated = 0
    # No SIMBAD server up: names go through Sesame, one request each.
    via_sesame = bool(name_entries) and not _simbad_available()
    if via_sesame:
        name_cap = SESAME_MAX_NAME_LOOKUPS
    else:
        name_cap = _simbad_name_lookup_cap() if name_entries else MAX_NAME_LOOKUPS
    if len(name_entries) > name_cap:
        truncated = len(name_entries) - name_cap
        name_entries = name_entries[:name_cap]
        kept = set(id_entries) | set(name_entries)
        entries = [e for e in entries if e in kept]

    name_to_source_id: dict[str, int] = {}
    batch_error = None
    simbad_down_error = "SIMBAD is currently unavailable — name lookups skipped, source_id lookups below are unaffected."
    if name_entries:
        # resolve_stellar_gaia_ids_batch swallows per-chunk SIMBAD failures,
        # so during an outage it doesn't raise -- it just spends ~75s per
        # chunk returning nothing. Checked first (via_sesame, from
        # _simbad_available), and Sesame takes over when SIMBAD is down.
        resolver = resolve_stellar_gaia_ids_batch_via_sesame if via_sesame else resolve_stellar_gaia_ids_batch
        try:
            name_to_source_id = resolver(name_entries)
        except (DALServiceError, requests.RequestException):
            batch_error = simbad_down_error

    cur = get_cursor()
    # Everything below is keyed on the DR3 gaia_source_id; DR4 ids are
    # translated to it first (one lookup against star_dr4_index).
    dr4_entry_ids = sorted({int(parsed[e][0]) for e in id_entries if parsed[e][1] == "dr4"})
    dr3_by_dr4 = _dr4_to_dr3_ids(cur, dr4_entry_ids)
    # DR4-only stars (no DR3 id to key on) are looked up by DR4 id directly.
    dr4_only = _dr4_only_batch_stars(cur, [d for d, v in dr3_by_dr4.items() if v is None], adv_filters)

    # DR4 is the default: a bare number that isn't a tracked DR4 id is tried
    # as a DR3 id instead (old lists, DR3 ids from papers) -- not one that
    # was written "Gaia DR4 <id>".
    read_as_dr3: set[str] = set()

    def entry_source_id(entry: str) -> int | None:
        lookup, entry_release = parsed[entry]
        if not lookup.isdigit():
            return name_to_source_id.get(entry)
        if entry_release == "dr3":
            return int(lookup)
        if int(lookup) in dr3_by_dr4:
            return dr3_by_dr4[int(lookup)]
        if lookup == entry:  # bare number, not an explicit "Gaia DR4 <id>"
            read_as_dr3.add(entry)
            return int(lookup)
        return None

    all_source_ids = sorted({sid for e in entries if (sid := entry_source_id(e)) is not None})

    tracked: dict[int, dict] = {}
    holdings_counts: dict[int, int] = {}
    adv_matches_by_source: dict[int, list[str]] = {}
    holdings_by_source_id: dict[int, list[dict]] = {}
    if all_source_ids:
        # A literal IN (?, ?, ...) list, not list_contains(?, gaia_source_id)
        # -- gaia_source_id is bare on one side of a real comparison operator
        # this way, so DuckDB's Parquet row-group min/max pruning can still
        # apply (stars.parquet is exported sorted by gaia_source_id
        # specifically for this). Wrapping the column inside a function call
        # like list_contains() hides it from that pruning entirely -- the
        # same failure mode already diagnosed and fixed once for
        # STAR_NAME_INDEX_QUERY's normalize()-wrapped filter; observed
        # here too (a 50-id lookup ran ~19x slower via list_contains than the
        # IN-list equivalent against the real stars.parquet).
        id_placeholders = ", ".join("?" for _ in all_source_ids)
        cur.execute(
            f"SELECT gaia_source_id, gaia_dr4_source_id, name_aliases, input_name FROM stars "
            f"WHERE gaia_source_id IN ({id_placeholders})",
            all_source_ids,
        )
        tracked = {row["gaia_source_id"]: row for row in _rows_as_dicts(cur)}

        if adv_filters or export_csv:
            # Per-holding rows (archive/instrument/reduction status, etc.),
            # needed either to apply the advanced-search filters row-by-row
            # (same shape as _holding_matches_advanced_filters everywhere
            # else) or to build the CSV export below -- both already needed
            # this level of detail, so this single query replaces what used
            # to be two (a COUNT(*)-only query here plus a near-identical
            # one duplicated in the CSV branch). Still bounded to
            # all_source_ids -- whatever the user pasted/uploaded -- not a
            # live archive/instrument scan, so this stays cheap regardless
            # of which filters are picked (see _advanced_matches_for_star_ids
            # for why that distinction matters).
            cur.execute(
                f"""
                SELECT s.gaia_source_id, a.archive_code, a.display_name, h.instrument, h.obs_date, h.program_id,
                       h.match_status, h.match_method, h.reduction_status, h.archive_url
                FROM spectroscopy_holdings h
                JOIN stars s ON s.star_id = h.star_id
                JOIN archives a ON a.archive_code = h.archive_code
                WHERE s.gaia_source_id IN ({id_placeholders})
                ORDER BY s.gaia_source_id, a.display_name, h.instrument, h.obs_date
                """,
                all_source_ids,
            )
            for row in _rows_as_dicts(cur):
                if adv_filters and not _holding_matches_advanced_filters(row, adv_filters):
                    continue
                holdings_by_source_id.setdefault(row["gaia_source_id"], []).append(row)
            holdings_counts = {sid: len(rows) for sid, rows in holdings_by_source_id.items()}
            if adv_filters:
                adv_matches_by_source = {
                    sid: sorted({archive_instrument_label(r["display_name"], r["instrument"]) for r in rows})
                    for sid, rows in holdings_by_source_id.items()
                }
        else:
            cur.execute(
                f"""
                SELECT s.gaia_source_id, COUNT(*) AS n
                FROM spectroscopy_holdings h
                JOIN stars s ON s.star_id = h.star_id
                WHERE s.gaia_source_id IN ({id_placeholders})
                GROUP BY s.gaia_source_id
                """,
                all_source_ids,
            )
            holdings_counts = {row["gaia_source_id"]: row["n"] for row in _rows_as_dicts(cur)}

    results = []
    for entry in entries:
        lookup, entry_release = parsed[entry]
        if lookup.isdigit() and entry_release == "dr4" and int(lookup) in dr4_only:
            star, star_holdings = dr4_only[int(lookup)]
            results.append({
                "query": entry, "source_id": None, "gaia_dr4_source_id": star["gaia_dr4_source_id"],
                "status": "tracked (Gaia DR4 only)",
                "known_as": ", ".join(star["name_aliases"]) if star["name_aliases"] else star["input_name"],
                "holdings_count": len(star_holdings),
                "adv_matches": sorted({archive_instrument_label(h["display_name"], h["instrument"]) for h in star_holdings})
                if adv_filters else [],
                "_holdings": star_holdings,
            })
            continue
        source_id = entry_source_id(entry)

        if source_id is None:
            is_dr4_id = parsed[entry][0].isdigit()
            results.append({
                "query": entry, "source_id": None,
                "status": "not tracked (Gaia DR4 source_id)" if is_dr4_id else "not resolved via SIMBAD",
                "known_as": None, "holdings_count": None,
            })
            continue

        star = tracked.get(source_id)
        if star is None:
            results.append({
                "query": entry, "source_id": source_id,
                "status": "not tracked (as Gaia DR4 or DR3 id)" if entry in read_as_dr3 else "not tracked",
                "known_as": None, "holdings_count": None,
            })
            continue

        known_as = ", ".join(star["name_aliases"]) if star["name_aliases"] else star["input_name"]
        results.append({
            "query": entry, "source_id": source_id, "gaia_dr4_source_id": star.get("gaia_dr4_source_id"),
            "status": "tracked (as Gaia DR3 id)" if entry in read_as_dr3 else "tracked", "known_as": known_as,
            "holdings_count": holdings_counts.get(source_id, 0),
            "adv_matches": adv_matches_by_source.get(source_id, []),
        })

    if export_csv:
        # One row per holding (not per query) so the CSV is the actual list
        # of spectra behind each star, not just a count -- matches what the
        # single-star "download holdings" CSV already does. Queries with no
        # holdings (or that didn't resolve/aren't tracked) still get one row
        # so they aren't silently dropped from the export.
        csv_rows = []
        for r in results:
            base = {"query": r["query"], "source_id": r["source_id"], "gaia_dr4_source_id": r.get("gaia_dr4_source_id"),
                    "status": r["status"], "known_as": r["known_as"]}
            star_holdings = r.get("_holdings") or (
                holdings_by_source_id.get(r["source_id"], []) if r["source_id"] is not None else []
            )
            if not star_holdings:
                csv_rows.append({**base, "archive": None, "instrument": None, "obs_date": None, "program_id": None,
                                  "match_status": None, "match_method": None, "reduction_status": None,
                                  "direct_download": None, "archive_url": None})
            else:
                for h in star_holdings:
                    csv_rows.append({
                        **base,
                        "archive": h["display_name"], "instrument": h["instrument"], "obs_date": h["obs_date"],
                        "program_id": h["program_id"], "match_status": h["match_status"], "match_method": h["match_method"],
                        "reduction_status": h["reduction_status"],
                        "direct_download": _direct_download_label(h["archive_code"], h["archive_url"]),
                        "archive_url": h["archive_url"],
                    })

        return _csv_response(
            ["query", "source_id", "gaia_dr4_source_id", "status", "known_as",
             "archive", "instrument", "obs_date", "program_id", "match_status", "match_method",
             "reduction_status", "direct_download", "archive_url"],
            csv_rows,
            "spectra_pointer_batch_lookup.csv",
        )

    note = f"{len(entries)} entries looked up."
    if skipped_header:
        note += f" The first line ({skipped_header!r}) looked like a column header and was skipped."
    if truncated:
        note += f" {truncated} additional name(s) beyond the {name_cap:,} cap were skipped entirely."
        if via_sesame:
            note += (f" (The cap is normally {MAX_NAME_LOOKUPS:,}; it's lower while SIMBAD is down and names are"
                     " resolved one at a time through CDS's Sesame service.)")
        elif name_cap < MAX_NAME_LOOKUPS:
            note += f" (The cap is normally {MAX_NAME_LOOKUPS:,}; it's lower while SIMBAD's main server is down and lookups go through its slower mirror.)"
    if adv_filters:
        note += " Holdings counts are filtered by the advanced search options."

    if release == "dr4":
        note += (" Bare numeric source_ids were read as Gaia DR4, or as DR3 where no tracked star has that DR4 id"
                 " (status says so); source_id is each star's DR3 id, gaia_dr4_source_id its DR4 id.")
    return _blank_batch(batch_error=batch_error, batch_note=note, batch_results=results, adv_active=bool(adv_filters),
                        batch_entries=entries, batch_release=release)


# =============================================================================
# Crowdsourced triage for match_status = 'skipped' rows (design sketch).
#
# Every other route in this file only reads the DuckDB/Parquet snapshot (see
# the module docstring) -- this is the app's first genuine write path. An
# earlier version of this opened a live psycopg connection via DATABASE_URL
# straight to Postgres, but DATABASE_URL is deliberately never set on the
# hosted joy deployment: this is a public, unauthenticated web tier,
# and giving it direct write access to the real database is a bigger blast
# radius than this feature is worth. Submissions are appended instead as
# JSON lines to a public file on joy (same host/directory
# scripts.export_to_parquet already publishes the Parquet snapshot to) over
# a narrowly-scoped SSH connection, and only actually land in
# skip_classifications the next time scripts.export_to_parquet runs and
# imports them (see its TRIAGE_QUEUE_QUERY-adjacent import_triage_submissions).
# =============================================================================

TRIAGE_SUBMISSIONS_FILENAME = "triage_submissions.jsonl"


def _joy_ssh_client() -> paramiko.SSHClient:
    """A dedicated, narrowly-scoped SSH key -- never committed to this repo,
    configured entirely via env vars set outside the repo on joy in
    production -- connects to joy to append one classification submission.
    The corresponding authorized_keys entry on joy MUST use a forced
    `command=` restriction (see scripts/joy_triage_append.py's setup
    docstring) so this key can only ever run that one append script, never
    an arbitrary shell command -- observed during development that a
    session requesting an arbitrary command string still only ever runs the
    forced command.

    JOY_SSH_HOST_KEY pins the expected host key rather than trusting
    on first use (paramiko's AutoAddPolicy) -- format is a single
    "<keytype> <base64>" pair, e.g. one line copied from
    /etc/ssh/ssh_host_ed25519_key.pub on joy itself (more trustworthy than
    `ssh-keyscan`, which is itself a first-use trust decision).
    """
    host = os.environ.get("JOY_SSH_HOST")
    user = os.environ.get("JOY_SSH_USER")
    key_path = os.environ.get("JOY_SSH_KEY_PATH")
    port = int(os.environ.get("JOY_SSH_PORT", "22"))
    host_key_line = os.environ.get("JOY_SSH_HOST_KEY")
    if not (host and user and key_path and host_key_line):
        raise RuntimeError(
            "JOY_SSH_HOST, JOY_SSH_USER, JOY_SSH_KEY_PATH, and JOY_SSH_HOST_KEY "
            "must all be set -- the /triage submission route needs a live SSH "
            "connection to joy to append a classification (see the comment "
            "above _joy_ssh_client)."
        )

    key_type, key_b64 = host_key_line.split(None, 1)
    host_key = paramiko.PKey.from_type_string(key_type, base64.b64decode(key_b64))

    client = paramiko.SSHClient()
    # Matches paramiko's own internal lookup-key format (SSHClient.connect):
    # bare hostname on the default port, "[host]:port" otherwise -- getting
    # this wrong makes host key verification silently fail to match and
    # raise "not found in known_hosts" even though the right key was added.
    lookup_name = host if port == 22 else f"[{host}]:{port}"
    client.get_host_keys().add(lookup_name, key_type, host_key)
    client.set_missing_host_key_policy(paramiko.RejectPolicy())
    client.connect(
        host, port=port, username=user, key_filename=key_path,
        timeout=10, look_for_keys=False, allow_agent=False,
    )
    return client


# A fresh call to _joy_ssh_client() pays a full TCP + SSH key-exchange +
# auth round trip to joy over the public internet -- observed this was
# the dominant chunk of /triage/submit's latency, often 1-3s on its own.
# Cached and reused across requests within this process instead: paramiko
# lets multiple exec_command() calls open independent channels over one
# already-authenticated transport (the server's authorized_keys `command=`
# forced-command applies per channel, not per TCP connection, so each call
# still independently re-runs joy_triage_append.py), which turns every
# submission after the first into just a channel open, no handshake. Guarded
# by a lock since app.run(threaded=True) serves requests concurrently and a
# paramiko SSHClient/Transport isn't safe to drive from multiple threads at
# once.
_joy_ssh_lock = threading.Lock()
_joy_ssh_client_cache: paramiko.SSHClient | None = None


def _append_triage_submission_local(payload: dict, data_dir: str) -> None:
    """When this process already has direct filesystem access to the data
    directory (SPECTRA_DATA_DIR -- e.g. running on joy itself), append
    straight to the file instead of paying for an SSH round trip to itself.
    Lazy-imports joy_triage_append (only needed for this SPECTRA_DATA_DIR
    path -- no reason to pay the import cost when running against
    SPECTRA_DATA_URL instead, where this function never runs) to reuse its
    validation so both write paths enforce identically-shaped submissions,
    and its own flock-guarded append so this is safe against
    scripts.export_to_parquet or another worker reading/writing concurrently.
    """
    import fcntl

    from scripts.joy_triage_append import validate

    error = validate(payload)
    if error:
        raise RuntimeError(f"invalid submission: {error}")
    target_path = os.path.join(data_dir, TRIAGE_SUBMISSIONS_FILENAME)
    line = json.dumps(payload, separators=(",", ":")) + "\n"
    with open(target_path, "a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        try:
            f.write(line)
            f.flush()
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def _append_triage_submission(payload: dict) -> None:
    source = _resolve_data_source()
    if not (source.startswith("http://") or source.startswith("https://")):
        _append_triage_submission_local(payload, source)
        return

    global _joy_ssh_client_cache
    data = json.dumps(payload, separators=(",", ":")) + "\n"

    for attempt in (1, 2):
        with _joy_ssh_lock:
            client = _joy_ssh_client_cache
            transport = client.get_transport() if client is not None else None
            if transport is None or not transport.is_active():
                if client is not None:
                    client.close()
                client = _joy_ssh_client()
                _joy_ssh_client_cache = client

        try:
            # The remote end's authorized_keys `command=` forced-command
            # ignores whatever we ask to exec here and always runs the
            # append script -- see scripts/joy_triage_append.py. The literal
            # string doesn't matter, but exec_command requires one.
            stdin, stdout, stderr = client.exec_command("append-triage-submission", timeout=10)
            stdin.write(data)
            stdin.channel.shutdown_write()
            exit_status = stdout.channel.recv_exit_status()
            if exit_status != 0:
                err = stderr.read().decode("utf-8", "replace").strip()
                raise RuntimeError(f"joy rejected this submission (exit {exit_status}): {err}")
            return
        except RuntimeError:
            raise  # a real rejection from the script, not a connection problem -- don't retry
        except Exception:
            # Connection-shaped failure (dropped transport, reset, etc.) --
            # drop the cached client and, on the first attempt, retry once
            # against a freshly-opened connection before giving up.
            with _joy_ssh_lock:
                if _joy_ssh_client_cache is client:
                    _joy_ssh_client_cache = None
            try:
                client.close()
            except Exception:
                pass
            if attempt == 2:
                raise


# Every /triage page load (and the single-record view now means one load
# per skip/submit, not one per 20-row batch) re-fetches and re-parses this
# whole file -- fine when it's small, but it only ever grows, and every
# submit immediately triggers a fresh page load that fetches it again. A
# short TTL cache keeps rapid skip/submit clicks from each paying a full
# fetch+parse; a few seconds of staleness here just means "prior submission"
# annotations can lag slightly behind your own just-submitted vote, which is
# harmless -- the submission itself already landed on joy regardless.
_TRIAGE_SUBMISSIONS_CACHE_TTL_SECONDS = 10.0
_triage_submissions_cache: dict = {"result": None, "fetched_at": 0.0}


def _fetch_triage_submissions() -> tuple[list[dict], str | None]:
    """Reads the public triage_submissions.jsonl file joy's Apache serves
    (appended to by _append_triage_submission, imported into
    skip_classifications by scripts.export_to_parquet).

    Deliberately NOT read via the DATA_TABLES/CREATE VIEW mechanism in
    _make_connection -- that mechanism assumes every file already exists at
    process startup (a missing one there fails every route, not just
    /triage), and this file doesn't exist at all until the first submission
    is ever made. A 404 here is a normal, expected state.

    Since this reads the raw append log rather than skip_classifications
    directly, it shows every submission ever made under a name, not just
    ones not yet applied (this process has no way to know
    skip_classifications.applied_at) -- good enough for "does this
    identifier already have votes", which is all /triage uses it for.

    Cached for _TRIAGE_SUBMISSIONS_CACHE_TTL_SECONDS -- see the comment above
    the cache dict.
    """
    now = time.monotonic()
    cached = _triage_submissions_cache["result"]
    if cached is not None and now - _triage_submissions_cache["fetched_at"] < _TRIAGE_SUBMISSIONS_CACHE_TTL_SECONDS:
        return cached

    result = _fetch_triage_submissions_uncached()
    _triage_submissions_cache["result"] = result
    _triage_submissions_cache["fetched_at"] = now
    return result


def _fetch_triage_submissions_uncached() -> tuple[list[dict], str | None]:
    source = _resolve_data_source()
    if source.startswith("http://") or source.startswith("https://"):
        try:
            with urllib.request.urlopen(f"{source}/{TRIAGE_SUBMISSIONS_FILENAME}", timeout=10) as resp:
                body = resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return [], None
            return [], str(exc)
        except (urllib.error.URLError, OSError) as exc:
            return [], str(exc)
    else:
        # SPECTRA_DATA_DIR local-dev mode -- source is a plain directory.
        local_path = os.path.join(source, TRIAGE_SUBMISSIONS_FILENAME)
        if not os.path.exists(local_path):
            return [], None
        try:
            with open(local_path, encoding="utf-8") as f:
                body = f.read()
        except OSError as exc:
            return [], str(exc)

    submissions = []
    for line in body.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            submissions.append(json.loads(line))
        except json.JSONDecodeError:
            continue  # tolerate a stray malformed line rather than 500ing the whole page
    return submissions, None


# Generous compared to ingest.add_star.resolve_gaia_source_id's 2" ambiguity-
# check radius (see add_star.py:117-149) -- deliberately wide (10-30" per the
# design notes) because a bright star's old catalog position, plus real high
# proper motion, can leave real separation from the true Gaia-epoch position.
# A human still reviews the actual result before confirming, so a wider
# radius costs nothing but a few more candidate rows to look at.
TRIAGE_CONE_SEARCH_RADIUS_ARCSEC = 20.0

# Matches sync.matcher.NAME_MATCH_SANITY_RADIUS_ARCSEC (600" / 10') -- the
# same "is this plausibly one star" cutoff used there for name-matched
# records, reused here to warn when a triage group's own member positions
# (see export_to_parquet.py's position_spread_deg) don't actually agree with
# each other. Duplicated rather than imported so webapp.app doesn't have to
# pull in sync.matcher's live-sync dependencies for one constant.
TRIAGE_POSITION_SPREAD_WARN_DEG = 600.0 / 3600.0

# Same TAP pattern as ingest.add_star's GAIA_CONE_QUERY (see add_star.py:70-77),
# but also pulls phot_g_mean_mag and orders by it -- the design notes call for
# showing the *actual* query result (nothing found, or only much-fainter
# spurious sources), not just a count, so a contributor/reviewer can judge
# "fainter" at a glance instead of re-querying Gaia themselves.
TRIAGE_GAIA_CONE_QUERY = """
SELECT source_id, phot_g_mean_mag
FROM gaiadr3.gaia_source
WHERE 1=CONTAINS(
    POINT('ICRS', ra, dec),
    CIRCLE('ICRS', {ra}, {dec}, {radius_deg})
)
ORDER BY phot_g_mean_mag ASC
"""


def _esasky_url(ra: float, dec: float) -> str:
    return f"https://sky.esa.int/esasky/?target={ra}%20{dec}&fov=0.2&hips=DSS2+color&cooframe=J2000&sci=true&lang=en"


def _simbad_coord_url(ra: float, dec: float) -> str:
    return _simbad_web_url("sim-coo", f"Coord={ra}+{dec}&Radius=2&Radius.unit=arcmin")


# =============================================================================
# "View headers" on a triage record -- reads just the primary FITS header off
# an archive_url via a bounded HTTP GET, instead of a reviewer downloading the
# whole spectrum to see e.g. OBJECT/RA/DEC/INSTRUME/DATE-OBS. Only works when
# archive_url actually points at a raw FITS file rather than a landing page or
# a resolver stub that needs an extra hop (ESO, CADC DataLink, LBT's portal,
# etc.) -- _fetch_fits_header detects that case and reports it rather than
# guessing.
#
# archive_url is data this app already trusts enough to render as an outbound
# <a href>, but here the *server* is the one making the request, off a
# visitor-supplied query-string value -- on a public, unauthenticated web
# tier that turns an unrestricted URL param into an SSRF proxy against
# anything reachable from the host (internal network services, localhost
# ports, etc.).
# The fix is an explicit hostname allowlist, not just a scheme check --
# it's the exact host set observed across every archive_url in production
# (see spectroscopy_holdings, one entry per sync/archives/*.py module), so it
# doesn't reject any real archive link while still refusing everything else.
_ARCHIVE_URL_ALLOWED_HOSTS = {
    "archives.ia2.inaf.it", "caha.sdc.cab.inta-csic.es",
    "ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca", "atlas.obs-hp.fr",
    "archive.eso.org", "dc.g-vo.org", "datacentral.org.au",
    "archives.datacentral.org.au",
    "archive.gemini.edu", "gtc.sdc.cab.inta-csic.es",
    "mercatorvo.ster.kuleuven.be", "casu.ast.cam.ac.uk",
    "koa.ipac.caltech.edu", "www.lamost.org", "archive.lbto.org",
    "mthamilton.ucolick.org", "mast.stsci.edu", "jvo.nao.ac.jp",
    "astroarchive.noirlab.edu", "oirsa.cfa.harvard.edu:8080",
    "ssda.saao.ac.za", "dr19.sdss.org", "skyserver.sdss.org",
    "data.sdss.org",
    # Below: found missing via a live audit against every archive_code's
    # actual sampled archive_url host (2026-08-17) -- this set had fallen
    # out of sync with the real host list as archives were added, silently
    # disabling the triage "view headers" link for ~22 archives (a UX gap,
    # not a security hole -- the allowlist defaults closed). Each host
    # verified against its own sync/archives/*.py module's TAP_URL/BASE_URL/
    # SEARCH_URL/etc. before being added here.
    "basebe.obspm.fr", "carmenes.cab.inta-csic.es", "cda.harvard.edu",
    "data.desi.lbl.gov", "gea.esac.esa.int", "vos2.asu.cas.cz",
    "archive.stsci.edu", "cloud.iac.es", "irsa.ipac.caltech.edu",
    "irtfdata.ifa.hawaii.edu", "archive-api.lco.global",
    "neid.ipac.caltech.edu", "www.not.iac.es", "voarchive.asu.cas.cz",
    "www.polarbase.ovgso.fr", "cdsarc.cds.unistra.fr",
    "astro1.panet.utoledo.edu", "svocats.cab.inta-csic.es",
    "nxsa.esac.esa.int",
    # 2026-09-30: ESO/eso_raw archive_urls now point at the data portal's
    # file endpoint rather than archive.eso.org's dataset pages.
    "dataportal.eso.org",
    # 2026-10-08: fai_kz, nova_ar, and svo_cab's GAUDI rows (whose links
    # carry an explicit :80).
    "dachs.fai.kz", "nova.fcaglp.unlp.edu.ar", "sdc.cab.inta-csic.es:80",
    # 2026-12-11: lick_ids (Worthey's Lick/IDS FITS files; irtf_library is
    # already covered by irsa.ipac.caltech.edu above).
    "astro.wsu.edu",
}

_FITS_BLOCK_SIZE = 2880  # FITS header cards come in fixed 80-char x 36-card blocks
_FITS_MAX_HEADER_BLOCKS = 128  # 368,640 bytes -- covers even HARPS-N e2ds headers (~213 KB,
# unusually large because they carry per-order wavelength-solution coefficients as keywords),
# confirmed against a real archives.ia2.inaf.it file, while still tiny next to the actual data


class _HeaderUnavailable(Exception):
    """Raised when archive_url can't be read as a bare FITS header -- not a
    real error, just something to display to the reviewer in place of one."""


def _is_headerable_url(url: str) -> bool:
    """Whether a "headers" link is even worth offering for this archive_url
    -- same allowlist _fetch_fits_header enforces server-side, checked again
    here just so the triage page doesn't dangle a link that's guaranteed to
    fail."""
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    return parsed.scheme in ("http", "https") and parsed.netloc in _ARCHIVE_URL_ALLOWED_HOSTS


def _fetch_fits_header(url: str) -> list[str]:
    """Best-effort read of just a FITS primary header, via a single bounded
    GET rather than downloading the whole file. Raises _HeaderUnavailable if
    the URL isn't allowlisted, doesn't look like FITS, or the archive doesn't
    cooperate (a landing page, a DataLink/resolver stub, an embargoed 403,
    etc.) -- all of which are real outcomes given how differently each
    archive's archive_url is shaped (see the module comment above).
    """
    parsed = urlsplit(url)
    if parsed.scheme not in ("http", "https") or parsed.netloc not in _ARCHIVE_URL_ALLOWED_HOSTS:
        raise _HeaderUnavailable("This archive link isn't one we can read a header from directly.")

    range_cap = _FITS_MAX_HEADER_BLOCKS * _FITS_BLOCK_SIZE
    try:
        resp = requests.get(
            url, headers={"Range": f"bytes=0-{range_cap - 1}"},
            stream=True, timeout=15,
        )
    except requests.RequestException as exc:
        raise _HeaderUnavailable(f"Couldn't reach the archive: {exc}") from exc

    with resp:
        if resp.status_code not in (200, 206):
            raise _HeaderUnavailable(f"Archive returned HTTP {resp.status_code}.")

        cards: list[str] = []
        buf = b""
        gunzip = None  # set once we see a gzip magic number on the first chunk
        try:
            for raw_chunk in resp.iter_content(chunk_size=_FITS_BLOCK_SIZE):
                if gunzip is None and raw_chunk[:2] == b"\x1f\x8b":
                    # Some archives (e.g. LAMOST) serve .fits as a gzip
                    # stream and ignore the Range header entirely -- inflate
                    # on the fly rather than treating the compressed bytes
                    # as if they were the FITS header themselves.
                    gunzip = zlib.decompressobj(wbits=zlib.MAX_WBITS | 16)
                chunk = gunzip.decompress(raw_chunk) if gunzip is not None else raw_chunk
                buf += chunk
                while len(buf) >= _FITS_BLOCK_SIZE:
                    block, buf = buf[:_FITS_BLOCK_SIZE], buf[_FITS_BLOCK_SIZE:]
                    if not cards and block[:6] not in (b"SIMPLE", b"XTENSI"):
                        raise _HeaderUnavailable(
                            "This doesn't look like a FITS file -- the link is probably "
                            "a landing page or resolver rather than the spectrum itself."
                        )
                    for i in range(0, _FITS_BLOCK_SIZE, 80):
                        card = block[i:i + 80].decode("ascii", errors="replace").rstrip()
                        cards.append(card)
                        if card == "END":
                            return cards
                if len(buf) + len(cards) * 80 > range_cap:
                    break
        except requests.RequestException as exc:
            raise _HeaderUnavailable(f"Connection dropped while reading: {exc}") from exc

    raise _HeaderUnavailable(
        "Didn't find the header's END card within the first "
        f"{range_cap // 1024} KB -- giving up rather than downloading further."
    )


TRIAGE_HEADER_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer — FITS header</title>
  <style>""" + SHARED_STYLE + """
    pre.fits-header { background: #f4f4f4; padding: 0.8rem; overflow-x: auto; font-size: 0.85rem; }
  </style>
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>
  <h2>FITS header</h2>
  <p class="note">Read directly from <a href="{{ url }}" target="_blank" rel="noopener">{{ url }}</a>
    via a bounded range request -- the file itself was never downloaded.</p>
  {% if error %}
    <p class="error">Couldn't read a header: {{ error }}</p>
  {% else %}
    <pre class="fits-header">{% for card in cards %}{{ card }}
{% endfor %}</pre>
  {% endif %}
</body>
</html>
"""


@app.route("/triage/header")
def triage_header():
    url = request.args.get("url", "")
    try:
        cards = _fetch_fits_header(url)
        error = None
    except _HeaderUnavailable as exc:
        cards = []
        error = str(exc)
    return render_template_string(TRIAGE_HEADER_TEMPLATE, url=url, cards=cards, error=error)


TRIAGE_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer — Triage</title>
  <style>""" + SHARED_STYLE + """
    .triage-row { border: 1px solid #000; padding: 0.6rem 0.8rem; margin-top: 1rem; }
    .triage-row form { margin-top: 0.5rem; }
    .triage-row label { display: block; margin: 0.2rem 0; }
    .triage-row input[type=text] { font-family: monospace; }
    .finder-links a { margin-right: 1rem; }
    .cone-result { display: block; margin: 0.2rem 0 0.2rem 1.4rem; }
    .record-list { font-size: 0.9rem; }
    .record-entries { display: flex; flex-wrap: wrap; gap: 0.3rem 0.8rem; margin-top: 0.3rem; }
    .record-entry { white-space: nowrap; }
    .record-entry a { margin-right: 0.3rem; }
    .header-link { font-size: 0.85em; color: #555; }
    .mood-image { float: right; max-width: 140px; margin: 0 0 0.5rem 1rem; }
    .triage-progress { display: flex; justify-content: space-between; align-items: baseline; }
    .skip-link { white-space: nowrap; margin-left: 1rem; }
    .spread-warning { color: #a00; font-weight: bold; }
  </style>
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>""" + NAV_HTML + """
  <h2>Triage: skipped records</h2>
  <img class="mood-image" src="/static/triage_mood.jpg" alt="how the triage queue feels sometimes">
  <p class="note">Triaging as <b>{{ submitter }}</b> (<a href="/triage?change_submitter=1">not you?</a>) --
    records you've already submitted a classification for are filtered out of your queue below.</p>
  <p class="note">
    Rows with match_status = 'skipped' -- the automated matcher (see
    <a href="/info">More Info</a>) found no name or positional candidate.
    Grouped by (archive, reported name) rather than one-per-record, so a
    classification applies to every record sharing that name at once. Shown
    one at a time, shuffled per-visitor and weighted toward named or
    high-record-count groups, so contributors don't all work the same sequence.
    Submissions do <b>not</b> update the database directly -- they accumulate
    as votes (recorded to a public file, imported at the next export) and
    apply once a quorum agrees (design sketch -- apply step not wired up yet).
  </p>

  {% if error %}
    <p class="error">Error: {{ error }}</p>
  {% endif %}
  {% if note %}
    <p class="note">{{ note }}</p>
  {% endif %}
  {% if submissions_error %}
    <p class="note">Prior-submission history unavailable ({{ submissions_error }}) -- showing the skipped queue without it.</p>
  {% endif %}

  {% if total %}
    <p class="triage-progress">
      <span>Record {{ offset + 1 }} of {{ total }} in your shuffled queue.</span>
      <a class="skip-link" href="/triage?{{ skip_query }}">Skip this one, show me another &rarr;</a>
    </p>
  {% endif %}

  {% for r in rows %}
  <div class="triage-row">
    <p>
      <b>{{ r.display_name }}</b> —
      {{ r.raw_target_name or "(no reported name)" }}
      {% if r.raw_ra is not none and r.raw_dec is not none %}
        at RA {{ "%.5f"|format(r.raw_ra) }}, Dec {{ "%.5f"|format(r.raw_dec) }}
        {% if r.position_spread_deg is not none and r.position_spread_deg > position_spread_warn_deg %}
          <span class="spread-warning" title="This name's own records don't all report the same position -- the coordinate above is just one record's, not necessarily representative of the group">&#9888; records under this name disagree by {{ "%.1f"|format(r.position_spread_deg) }}&deg; -- may not be one star</span>
        {% endif %}
      {% else %}
        (no reported position)
      {% endif %}
      {% if r.obs_date %} — earliest {{ r.obs_date }}{% endif %}
      {% if r.instrument %} — {{ r.instrument }}{% endif %}
      — {{ r.n_records }} record{{ "s" if r.n_records != 1 else "" }}
    </p>

    <details class="record-list">
      <summary>{{ r.n_records }} archive record{{ "s" if r.n_records != 1 else "" }} under this name</summary>
      <div class="record-entries">
        {% for rec in r.records %}<span class="record-entry"><a href="{{ rec.url }}" target="_blank" rel="noopener">{{ rec.oid }}</a>{% if rec.header_url %} <a href="{{ rec.header_url }}" target="_blank" rel="noopener" class="header-link">headers</a>{% endif %}</span>{% endfor %}
        {% if r.records_truncated %}<span class="note">…and more (showing first {{ r.records|length }})</span>{% endif %}
      </div>
    </details>

    {% if r.sky_finder_url %}
    <p class="finder-links">
      <a href="{{ r.sky_finder_url }}" target="_blank" rel="noopener">ESASky finder chart</a>
      <a href="{{ r.simbad_url }}" target="_blank" rel="noopener">SIMBAD at this position</a>
    </p>
    {% endif %}

    {% if r.prior_submissions %}
    <p class="note">{{ r.prior_submissions|length }} prior submission{{ "s" if r.prior_submissions|length != 1 else "" }} under this name:
      {% for s in r.prior_submissions %}{{ s.outcome }} ({{ s.submitter }}){% if not loop.last %}; {% endif %}{% endfor %}
    </p>
    {% endif %}

    <form method="post" action="/triage/submit">
      <input type="hidden" name="offset" value="{{ offset }}">
      <input type="hidden" name="archive_code" value="{{ r.archive_code }}">
      {% if r.raw_target_name %}
        <input type="hidden" name="raw_target_name" value="{{ r.raw_target_name }}">
      {% else %}
        <input type="hidden" name="archive_obs_id" value="{{ r.archive_obs_ids[0] }}">
      {% endif %}

      <label><input type="radio" name="outcome" value="attach_gaia_source" required>
        Attach to Gaia source:
        <input type="text" name="gaia_target" placeholder="Gaia source_id or star name" size="28">
      </label>

      <label><input type="radio" name="outcome" value="attach_bright_star">
        Attach to bright star (too bright for Gaia):
        <input type="text" name="bright_star_target" placeholder="Bright Star (HR) number or star name" size="28">
      </label>

      <label><input type="radio" name="outcome" value="not_a_real_target">
        Confirmed — not a real target (calibration frame, engineering exposure, etc.)
      </label>

      <label><input type="radio" name="outcome" value="not_a_star">
        Not a star (galaxy, quasar, Solar System object, or other non-stellar target)
      </label>

      <label>
        <input type="radio" name="outcome" value="confirmed_absent_from_gaia" {% if not r.sky_finder_url %}disabled{% endif %}>
        Confirmed — real star, no Gaia DR3 source found nearby (and not a known bright star)
        {% if r.sky_finder_url %}
          (<a href="{{ r.cone_search_url }}">run live {{ '%g'|format(triage_cone_search_radius) }}&Prime; Gaia cone search to confirm</a>)
        {% endif %}
      </label>
      {% if r.cone_search_result %}
        <span class="cone-result note">Cone search result: {{ r.cone_search_result }}</span>
        <input type="hidden" name="gaia_cone_search_result" value="{{ r.cone_search_result }}">
        <input type="hidden" name="gaia_cone_search_radius_arcsec" value="{{ triage_cone_search_radius }}">
      {% endif %}

      <label>Submitter name/handle: <input type="text" name="submitter" value="{{ submitter_prefill }}" required size="24"></label>
      <label>Note (optional): <input type="text" name="note" size="40"></label>
      <button type="submit">Submit classification for all {{ r.n_records }} record{{ "s" if r.n_records != 1 else "" }}</button>
    </form>
  </div>
  {% endfor %}
  {% if not rows %}<p>No skipped records right now.</p>{% endif %}
""" + FOOTER_HTML + """
</body>
</html>
"""


TRIAGE_GATE_TEMPLATE = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>The Spectra Pointer — Triage</title>
  <style>""" + SHARED_STYLE + """</style>
</head>
<body>
  <div class="site-header">
    <h1>The Spectra Pointer</h1>
    <img class="logo-placeholder" src="/static/logo.png" alt="The Spectra Pointer logo">
  </div>""" + NAV_HTML + """
  <h2>Triage: skipped records</h2>
  <p class="note">
    Enter the name/handle you'll submit classifications under. Remembered in
    a cookie (~6 months) to filter out records you've already classified in
    a previous session.
  </p>
  <form method="get" action="/triage">
    <label>Name/handle: <input type="text" name="submitter" required size="24" autofocus></label>
    <button type="submit">Start triaging</button>
  </form>
""" + FOOTER_HTML + """
</body>
</html>
"""


TRIAGE_SUBMITTER_COOKIE = "triage_submitter"
TRIAGE_SEED_COOKIE = "triage_seed"
TRIAGE_COOKIE_MAX_AGE_SECONDS = 180 * 24 * 3600  # ~6 months


def _triage_redirect(offset: int, **params) -> Response:
    """Builds an /triage redirect carrying the current offset (so an error,
    or a submitted/skipped record, lands back on the right spot in the
    contributor's shuffled queue instead of jumping to the start) plus
    whatever else the caller wants to set (error=, note=, ...).
    """
    params["offset"] = offset
    return redirect("/triage?" + urlencode({k: v for k, v in params.items() if v is not None}))


# Every visitor used to see the literal same fixed slice of triage_queue in
# the same order every time (a plain SQL ORDER BY over a small, infrequently
# -changing precomputed table -- see TRIAGE_QUEUE_QUERY's own LIMIT
# TRIAGE_QUEUE_TOP_N in scripts/export_to_parquet.py) -- confirmed this meant
# everyone triaging on a given day just worked through the identical sequence
# of records. Reordered here instead, once per request, keyed off a random
# per-visitor seed cookie (TRIAGE_SEED_COOKIE) so different visitors fan out
# across the pool -- named groups still always sort before nameless ones
# (matches triage_queue's own priority, no reason to ever invert that), but
# within each of those two tiers the order is a weighted random shuffle
# (Efraimidis-Spirakis weighted sampling: key = -ln(u)/weight, sorted
# ascending) so a group with many underlying records is *more likely* to
# surface early without being pinned to the exact same n_records-DESC order
# every single time. TRIAGE_QUEUE_TOP_N (now in the low thousands rather than
# 200) is cheap to pull in full and reorder in Python rather than pushing
# this into SQL.
#
# votes_by_group halves a group's weight per distinct submitter who's already
# classified it (0 votes -> full weight, 1 -> half, 2 -- the eventual target
# of "just get a couple independent eyes on each name" -- -> a quarter, and
# so on) so groups that already have enough independent eyes on them fade
# from rotation and under-covered ones surface more -- a soft nudge rather
# than a hard cutoff, since nothing here excludes a name outright once it
# hits that target (submitters can disagree, and a third opinion is still
# useful; there's also no quorum-consuming apply step wired up yet for this
# to gate, see the /triage page's own note).
def _shuffle_triage_pool(pool: list[dict], seed: str, votes_by_group: dict[tuple, int]) -> list[dict]:
    rng = random.Random(seed)

    def weight(item: dict) -> float:
        votes = votes_by_group.get((item["archive_code"], item["group_key"]), 0)
        return max(item["n_records"], 1) / (2 ** votes)

    def weighted_shuffle(items: list[dict]) -> list[dict]:
        keyed = [(-math.log(rng.random()) / weight(item), item) for item in items]
        keyed.sort(key=lambda pair: pair[0])
        return [item for _, item in keyed]

    named = [r for r in pool if r["raw_target_name"]]
    unnamed = [r for r in pool if not r["raw_target_name"]]
    return weighted_shuffle(named) + weighted_shuffle(unnamed)


@app.route("/triage")
def triage():
    # Step 1 of 2: who's triaging. A submitter name/handle used to only get
    # collected per-submission (at the bottom of each row's form, prefilled
    # from TRIAGE_SUBMITTER_COOKIE) -- nothing gated entry on it, and every
    # fresh /triage load reset to offset=0 in this visitor's shuffled queue
    # regardless, so a returning contributor landed back at the top of the
    # same sequence and re-saw records they'd already classified last
    # session (still sitting in triage_queue until the next export/import
    # cycle removes them). Gating on a name up front, then filtering the
    # pool below by that name's own submission history, fixes both: no
    # queue is shown until we know who's asking, and the queue we do show
    # excludes anything that submitter already voted on.
    gate_submitter = request.args.get("submitter", "").strip()
    if gate_submitter:
        resp = redirect("/triage")
        resp.set_cookie(TRIAGE_SUBMITTER_COOKIE, gate_submitter, max_age=TRIAGE_COOKIE_MAX_AGE_SECONDS, samesite="Lax")
        return resp

    submitter = request.cookies.get(TRIAGE_SUBMITTER_COOKIE, "").strip()
    if not submitter or request.args.get("change_submitter"):
        return Response(render_template_string(TRIAGE_GATE_TEMPLATE, active_tab="triage"))

    cur = get_cursor()
    # Reads the precomputed triage_queue table (see
    # scripts/export_to_parquet.py's TRIAGE_QUEUE_QUERY) rather than grouping
    # spectroscopy_holdings live -- a true GROUP BY (archive_code,
    # raw_target_name) over the full skipped set (12M+ rows, 900K+ distinct
    # names) OOMs the web process, observed against production. Precomputing
    # where memory isn't capped also means this can be a cheap, small read
    # instead of a multi-second remote scan on every page load -- this
    # project tries to keep request time down wherever the data doesn't
    # need to be live-fresh,
    # and a "run the export by hand every so often" cadence is already how
    # every other derived page here works. No ORDER BY/LIMIT here -- the
    # whole (already-capped-upstream) pool is fetched and reshuffled in
    # Python by _shuffle_triage_pool, per-visitor.
    cur.execute(
        """
        SELECT archive_code, display_name, group_key, raw_target_name, n_records,
               archive_obs_ids, archive_urls, raw_ra, raw_dec, position_spread_deg,
               obs_date, instrument, updated_at
        FROM triage_queue
        """
    )
    pool = _rows_as_dicts(cur)

    # Submission history, so a contributor can see this identifier already
    # has other independent votes before adding their own -- read from the
    # same public JSONL file _append_triage_submission writes to (see its
    # comment), grouped the same way triage_queue's group_key is: this
    # process has no way to know skip_classifications.applied_at (it never
    # touches Postgres at all), so this shows every submission ever made
    # under a name, not just ones not yet applied.
    submissions, submissions_error = _fetch_triage_submissions()
    submissions_by_group = defaultdict(list)
    for s in submissions:
        name = (s.get("raw_target_name") or "").strip()
        group_key = name if name else f"obs:{s.get('archive_obs_id')}"
        submissions_by_group[(s.get("archive_code"), group_key)].append(s)

    # Distinct-submitter count per group, independent of which submitter is
    # asking -- feeds _shuffle_triage_pool's weighting below so names that
    # already have several independent votes fade from everyone's rotation,
    # not just this submitter's (that's the submitter_key filter right after
    # this, which is a per-visitor exclusion rather than a shared signal).
    votes_by_group = {
        key: len({(s.get("submitter") or "").strip().casefold() for s in subs if (s.get("submitter") or "").strip()})
        for key, subs in submissions_by_group.items()
    }

    # Step 2 of 2: filter out anything this submitter already voted on.
    # Case-insensitive/trimmed compare since "handle" is free text, not an
    # account -- catches the common "Zach" vs "zach" variance without
    # requiring an exact match.
    submitter_key = submitter.casefold()
    pool = [
        r for r in pool
        if not any(
            (s.get("submitter") or "").strip().casefold() == submitter_key
            for s in submissions_by_group.get((r["archive_code"], r["group_key"]), [])
        )
    ]

    seed = request.cookies.get(TRIAGE_SEED_COOKIE) or secrets.token_hex(8)
    ordered = _shuffle_triage_pool(pool, seed, votes_by_group)
    total = len(ordered)

    try:
        offset = int(request.args.get("offset", "0"))
    except ValueError:
        offset = 0
    if total:
        offset %= total  # wraps back to the top of the queue past the end, e.g. after repeated skips

    rows = ordered[offset:offset + 1]
    for r in rows:
        r["records"] = [
            {
                "oid": oid,
                "url": url,
                "header_url": (
                    "/triage/header?" + urlencode({"url": url})
                    if _is_headerable_url(url) else None
                ),
            }
            for oid, url in zip(r["archive_obs_ids"] or [], r["archive_urls"] or [])
        ]
        r["records_truncated"] = r["n_records"] > len(r["records"])

    # Cone-search preview, if the contributor just clicked "run live cone
    # search" for the identifier below (see /triage/cone_search) -- carried
    # over via a redirect query string (no JS/session state in this sketch).
    preview_key = (request.args.get("preview_archive_code", ""), request.args.get("preview_group_key", ""))
    preview_result = request.args.get("preview_result", "")

    for r in rows:
        key = (r["archive_code"], r["group_key"])
        r["prior_submissions"] = submissions_by_group.get(key, [])
        if r["raw_ra"] is not None and r["raw_dec"] is not None:
            r["sky_finder_url"] = _esasky_url(r["raw_ra"], r["raw_dec"])
            r["simbad_url"] = _simbad_coord_url(r["raw_ra"], r["raw_dec"])
            r["cone_search_url"] = "/triage/cone_search?" + urlencode({
                "archive_code": r["archive_code"],
                "group_key": r["group_key"],
                "ra": r["raw_ra"],
                "dec": r["raw_dec"],
                "offset": offset,
            })
            r["cone_search_result"] = preview_result if key == preview_key else None
        else:
            r["sky_finder_url"] = None
            r["cone_search_result"] = None

    resp = Response(render_template_string(
        TRIAGE_TEMPLATE, active_tab="triage", rows=rows, submitter=submitter,
        error=request.args.get("error"), note=request.args.get("note"),
        submissions_error=submissions_error, triage_cone_search_radius=TRIAGE_CONE_SEARCH_RADIUS_ARCSEC,
        offset=offset, total=total, skip_query=urlencode({"offset": offset + 1}),
        submitter_prefill=submitter, position_spread_warn_deg=TRIAGE_POSITION_SPREAD_WARN_DEG,
    ))
    if request.cookies.get(TRIAGE_SEED_COOKIE) != seed:
        resp.set_cookie(TRIAGE_SEED_COOKIE, seed, max_age=TRIAGE_COOKIE_MAX_AGE_SECONDS, samesite="Lax")
    return resp


@app.route("/triage/cone_search")
def triage_cone_search():
    """Live Gaia DR3 cone search for one skipped identifier group -- the gate
    the design notes require before "confirmed absent from Gaia" can be
    submitted at all: a human can't reliably eyeball non-detection (Gaia goes
    to G~21, crowding/saturation effects are easy to misjudge), so this runs
    the real query and hands the actual result back rather than taking
    anyone's word.
    """
    archive_code = request.args.get("archive_code", "")
    group_key = request.args.get("group_key", "")
    try:
        offset = int(request.args.get("offset", "0"))
    except ValueError:
        offset = 0
    try:
        ra = float(request.args.get("ra", ""))
        dec = float(request.args.get("dec", ""))
    except ValueError:
        return _triage_redirect(offset, error="Missing/invalid position for cone search.")

    try:
        job = _launch_gaia_job(
            TRIAGE_GAIA_CONE_QUERY.format(ra=ra, dec=dec, radius_deg=TRIAGE_CONE_SEARCH_RADIUS_ARCSEC / 3600),
            deadline_s=GAIA_TRIAGE_DEADLINE_S,
        )
        table = job.get_results()
    except GaiaTimeout:
        return _triage_redirect(offset, error=_gaia_timeout_message("the cone search didn't run", GAIA_TRIAGE_DEADLINE_S))
    except Exception as exc:
        return _triage_redirect(offset, error=f"Gaia cone search failed: {exc}")

    if len(table) == 0:
        summary = f"0 Gaia DR3 sources found within {TRIAGE_CONE_SEARCH_RADIUS_ARCSEC:g}\" of ({ra:.5f}, {dec:.5f})."
    else:
        shown = [f"{int(row['source_id'])} (G={row['phot_g_mean_mag']:.1f})" for row in table[:10]]
        summary = f"{len(table)} Gaia DR3 source(s) found within {TRIAGE_CONE_SEARCH_RADIUS_ARCSEC:g}\": " + ", ".join(shown)
        if len(table) > 10:
            summary += f", … ({len(table) - 10} more, faintest first excluded)"

    return redirect("/triage?" + urlencode({
        "preview_archive_code": archive_code,
        "preview_group_key": group_key,
        "preview_result": summary,
        "offset": offset,
    }))


@app.route("/triage/submit", methods=["POST"])
def triage_submit():
    try:
        offset = int(request.form.get("offset", "0"))
    except ValueError:
        offset = 0

    archive_code = request.form.get("archive_code", "").strip()
    # Exactly one of these is set, depending on which branch of the form's
    # {% if r.raw_target_name %} the row rendered (see TRIAGE_TEMPLATE):
    # named groups vote by name (applies to every currently-skipped record
    # under that name, not just the up-to-50 sampled into triage_queue for
    # display -- see the INSERT...SELECT below); nameless groups are always
    # a single specific record, voted on directly by archive_obs_id.
    raw_target_name = request.form.get("raw_target_name", "").strip()
    archive_obs_id = request.form.get("archive_obs_id", "").strip()
    outcome = request.form.get("outcome", "").strip()
    submitter = request.form.get("submitter", "").strip()
    note = request.form.get("note", "").strip() or None

    if not archive_code or not (raw_target_name or archive_obs_id) or not submitter:
        return _triage_redirect(offset, error="archive_code, a target identifier, and submitter are all required.")

    proposed_gaia_source_id = None
    proposed_bsc_hr_number = None
    cone_radius = None
    cone_result = None

    if outcome == "attach_gaia_source":
        target = request.form.get("gaia_target", "").strip()
        if not target:
            return _triage_redirect(offset, error="Enter a Gaia source_id or star name to attach.")
        if target.isdigit():
            proposed_gaia_source_id = int(target)
        else:
            # Reuses ingest.add_star.resolve_gaia_source_id (already imported
            # above, add_star.py:117-149) -- SIMBAD-first, tight-radius Gaia
            # cone-search fallback, the same resolution path add_star_by_name()
            # uses. Deliberately NOT restricted to already-tracked stars: any
            # real Gaia DR3 source_id should be attachable here, and add_star()
            # (see the apply-step TODO below) is what fetches-and-inserts a
            # not-yet-tracked star on demand.
            try:
                proposed_gaia_source_id = _resolve_name_to_gaia(target)
            except GaiaTimeout:
                what = f"{target!r} couldn't be matched to a Gaia DR3 source"
                return _triage_redirect(offset, error=_gaia_timeout_message(what, GAIA_SEARCH_DEADLINE_S))
            except (DALServiceError, requests.RequestException):
                return _triage_redirect(offset, error=f"Could not resolve {target!r}: {SIMBAD_UNAVAILABLE_MESSAGE}")
            except ValueError as exc:
                return _triage_redirect(offset, error=f"Could not resolve {target!r}: {exc}")

    elif outcome == "attach_bright_star":
        target = request.form.get("bright_star_target", "").strip()
        if not target:
            return _triage_redirect(offset, error="Enter a Bright Star (HR) number or star name to attach.")
        if target.isdigit():
            proposed_bsc_hr_number = int(target)
        else:
            # Same SIMBAD-first resolution pattern as attach_gaia_source
            # above, just resolving an HR number instead of a Gaia source_id
            # -- see ingest.add_star.resolve_bsc_hr_number.
            try:
                proposed_bsc_hr_number = _resolve_name_to_hr_number(target)
            except (DALServiceError, requests.RequestException):
                return _triage_redirect(offset, error=f"Could not resolve {target!r}: {SIMBAD_UNAVAILABLE_MESSAGE}")
            except ValueError as exc:
                return _triage_redirect(offset, error=f"Could not resolve {target!r}: {exc}")

    elif outcome == "confirmed_absent_from_gaia":
        cone_result = request.form.get("gaia_cone_search_result", "").strip()
        radius_raw = request.form.get("gaia_cone_search_radius_arcsec", "").strip()
        if not cone_result or not radius_raw:
            return _triage_redirect(
                offset,
                error="Run the live Gaia cone-search preview for this row before confirming it's absent from Gaia.",
            )
        cone_radius = float(radius_raw)

    elif outcome not in ("not_a_real_target", "not_a_star"):
        return _triage_redirect(offset, error="Unrecognized outcome.")

    # archive_obs_id/raw_target_name pass through as-is (either the specific
    # record, for a nameless singleton group, or the shared name, for a named
    # group); scripts.export_to_parquet's import step is what actually
    # expands a named-group vote to every currently-matching record, since
    # this process has no live Postgres access to do that expansion itself
    # anymore -- see its import_triage_submissions().
    payload = {
        "archive_code": archive_code,
        "outcome": outcome,
        "proposed_gaia_source_id": proposed_gaia_source_id,
        "proposed_bsc_hr_number": proposed_bsc_hr_number,
        "gaia_cone_search_radius_arcsec": cone_radius,
        "gaia_cone_search_result": cone_result,
        "submitter": submitter,
        "note": note,
        "submitted_at": datetime.now(timezone.utc).isoformat(),
    }
    if raw_target_name:
        payload["raw_target_name"] = raw_target_name
    else:
        payload["archive_obs_id"] = archive_obs_id

    try:
        _append_triage_submission(payload)
    except RuntimeError as exc:
        return _triage_redirect(offset, error=str(exc))
    except Exception as exc:  # paramiko raises various exception types for network/auth failures
        return _triage_redirect(offset, error=f"Could not reach joy to record this submission: {exc}")

    # Unlike the old live-Postgres path, this can't check ON CONFLICT/dedup
    # or FK validity against spectroscopy_holdings up front -- joy_triage_
    # append.py only validates shape, not against the database. A submitter
    # voting twice on the same identifier, or an identifier that's no longer
    # actually skipped, is only caught at import time now.
    resp = _triage_redirect(
        offset + 1,  # move on to the next record in this visitor's shuffled queue
        note="Submission recorded — it'll be applied to skip_classifications the next time the export job runs.",
    )
    # Persists the submitter name/handle across submissions (prefilled via
    # TRIAGE_SUBMITTER_COOKIE in the triage() route) -- retyping it for every
    # single record was real friction now that a session means many
    # single-record submissions in a row, not one page of 20 filled out once.
    resp.set_cookie(TRIAGE_SUBMITTER_COOKIE, submitter, max_age=TRIAGE_COOKIE_MAX_AGE_SECONDS, samesite="Lax")
    return resp


if __name__ == "__main__":
    # 7860 is the port Hugging Face Spaces' Docker SDK expects apps to
    # listen on; kept as the default locally too so there's one code path.
    port = int(os.environ.get("PORT", 7860))
    app.run(host="0.0.0.0", port=port, threaded=True, debug=os.environ.get("FLASK_DEBUG") == "1")
