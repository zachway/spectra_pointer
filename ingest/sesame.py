"""Last-resort name resolution through CDS's Sesame service, for the website.

Sesame (nph-sesame) is CDS's name resolver. Restricted to its SIMBAD source
(the /S in the URL), it answers from a SIMBAD copy through a different front
end than SIMBAD's own web and TAP services. Observed 2026-12-21: every SIMBAD
server in ingest.simbad_servers was down (CDS answering 404 "Page
unavailable", CfA's simbad.harvard.edu and IDIA timing out), while CfA's
Sesame still resolved names in 3-5 s from "Simbad (CfA, via client/server)".

Only the webapp uses this, and only when no SIMBAD server is up -- see
webapp/app.py. It is one name per request, so it is no substitute for
SIMBAD's batch queries in the sync.

The three Sesame instances mirror SIMBAD's: CDS, CfA and IDIA, tried in
that order. On 2026-12-21 CDS's redirected to CfA's. Health is probed by
resolving a well-known name and cached per process, like
ingest.simbad_servers, so a dead instance costs one probe timeout per
DOWN_CACHE_S instead of one per lookup.
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field
from urllib.parse import quote_plus

import requests
from pyvo.dal.exceptions import DALServiceError

logger = logging.getLogger(__name__)

# -oI: plain-text output with all identifiers; /S: SIMBAD only.
SESAME_URLS = (
    "https://cds.unistra.fr/cgi-bin/nph-sesame/-oI/S",
    "https://vizier.cfa.harvard.edu/viz-bin/nph-sesame/-oI/S",
    "https://vizier.idia.ac.za/viz-bin/nph-sesame/-oI/S",
)

# A name every SIMBAD copy knows, and Sesame usually answers from its cache.
PROBE_NAME = "Vega"
PROBE_TIMEOUT_S = 5
# An uncached lookup took 3-5 s at CfA on 2026-12-21.
QUERY_TIMEOUT_S = 15
UP_CACHE_S = 60
DOWN_CACHE_S = 300

NOTHING_FOUND = "Nothing found"


class SesameUnavailable(DALServiceError):
    """No Sesame instance could answer. A DALServiceError subclass so the
    webapp's existing SIMBAD-outage handlers catch it too."""


class _BadResponse(Exception):
    """An instance answered, but not with a Sesame result."""


@dataclass
class SesameResult:
    main_id: str
    ra: float
    dec: float
    otype: str | None = None
    ids: list[str] = field(default_factory=list)


def parse(text: str) -> SesameResult | None:
    """Parse Sesame's -oI plain-text output. None if SIMBAD doesn't know
    the name; _BadResponse if it isn't Sesame output at all (an HTML error
    page) or reports a problem other than "Nothing found"."""
    if not text.lstrip().startswith("#"):
        raise _BadResponse("not Sesame output")
    main_id = otype = None
    position = None
    ids: list[str] = []
    errors: list[str] = []
    for line in text.splitlines():
        if line.startswith("#!"):
            errors.append(line)
        elif line.startswith("%J ") and position is None:
            ra, dec = line[3:].split()[:2]
            position = (float(ra), float(dec))
        elif line.startswith("%C.0 "):
            otype = line[5:].strip() or None
        elif line.startswith("%I.0 "):
            main_id = " ".join(line[5:].split())
        elif line.startswith("%I "):
            ids.append(" ".join(line[3:].split()))
    if position is None:
        if errors and all(NOTHING_FOUND in e for e in errors):
            return None
        raise _BadResponse("; ".join(errors) or "no position in the answer")
    if main_id is not None and main_id not in ids:
        ids.insert(0, main_id)
    return SesameResult(main_id=main_id or "", ra=position[0], dec=position[1], otype=otype, ids=ids)


def _fetch(url: str, name: str, timeout: float) -> SesameResult | None:
    resp = requests.get(f"{url}?{quote_plus(name)}", timeout=timeout)
    if not resp.ok:
        raise _BadResponse(f"HTTP {resp.status_code}")
    return parse(resp.text)


_state_lock = threading.Lock()
_state: dict[str, tuple[bool, float]] = {}


def _probe(url: str) -> bool:
    try:
        return _fetch(url, PROBE_NAME, PROBE_TIMEOUT_S) is not None
    except (requests.RequestException, _BadResponse, ValueError):
        return False


def mark_down(url: str) -> None:
    with _state_lock:
        _state[url] = (False, time.monotonic())


def instance_available(url: str) -> bool:
    with _state_lock:
        cached = _state.get(url)
    if cached is not None:
        available, checked_at = cached
        if time.monotonic() - checked_at < (UP_CACHE_S if available else DOWN_CACHE_S):
            return available
    available = _probe(url)
    if not available:
        logger.warning("Sesame instance %s is not answering, skipping it for %ds", url, DOWN_CACHE_S)
    with _state_lock:
        _state[url] = (available, time.monotonic())
    return available


def any_available() -> bool:
    return any(instance_available(url) for url in SESAME_URLS)


def resolve(name: str) -> SesameResult | None:
    """Resolve `name` through the first Sesame instance that answers.
    None if SIMBAD doesn't know the name; SesameUnavailable if no instance
    could answer."""
    for url in SESAME_URLS:
        if not instance_available(url):
            continue
        try:
            return _fetch(url, name, QUERY_TIMEOUT_S)
        except (requests.RequestException, _BadResponse, ValueError):
            logger.warning("Sesame lookup of %r failed on %s, trying the next instance", name, url, exc_info=True)
            mark_down(url)
    raise SesameUnavailable("no Sesame instance is reachable")
