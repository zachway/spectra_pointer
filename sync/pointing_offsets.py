"""Weekly pointing offsets per spectrograph, for the positional fallback.

Some instruments record positions that are consistently off, by an amount that
drifts: ESO FEROS went from 12" (2012) to 97" (2026). Spectra matched by name
or by a Gaia id give the true position, so each week's typical recorded-minus-
true offset can be measured and taken out of the position of spectra that have
neither (sync.positional_fallback).

One estimate per instrument and week: the median over stars (one value per
star) of the name-matched spectra from 2 weeks before to 2 weeks after it.
Positional matches never count, so the model can't learn from its own guesses.
An estimate is used only if the offset is real and tight (is_usable). That
picks the instruments and weeks by itself; there is no list to maintain.

An instrument that is usually well off, in a week with no usable estimate (too
few stars, or a sudden change), is left unmatched by the fallback rather than
matched to whatever is near the wrong position (OffsetModel.on_hold).

Measured 2026-12-28; numbers and method in docs/pointing_offsets.md. Stored in
pointing_offsets, rebuilt from the latest export by
scripts.update_pointing_offsets after each weekly sync, so instruments still
running keep up to date.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date

import numpy as np
import psycopg

WEEKS_EACH_SIDE = 2
MIN_STARS = 8
MIN_OFFSET_ARCSEC = 5.0
MIN_OFFSET_TO_SCATTER = 2.0
# on_hold: at least this many estimates, over half of them usable, with a
# median offset too big for the uncorrected search to work.
HOLD_MIN_WEEKS = 10
HOLD_OFFSET_ARCSEC = 20.0

_MONDAY = date(1970, 1, 5)
# Same telescope and headers: the raw and reduced copies share one model.
_SAME_ARCHIVE = {"eso_raw": "eso"}


def week_of(day: date) -> int:
    return (day - _MONDAY).days // 7


def instrument_key(archive_code: str, instrument: str | None) -> str:
    return f"{_SAME_ARCHIVE.get(archive_code, archive_code)}/{instrument or ''}"


def is_usable(offset_arcsec: float, scatter_arcsec: float) -> bool:
    return offset_arcsec >= MIN_OFFSET_ARCSEC and offset_arcsec >= MIN_OFFSET_TO_SCATTER * scatter_arcsec


def shift(ra: float, dec: float, dra_arcsec: float, ddec_arcsec: float) -> tuple[float, float]:
    """(ra, dec) with an offset (recorded minus true, on the sky) removed."""
    true_dec = min(90.0, max(-90.0, dec - ddec_arcsec / 3600.0))
    return (ra - dra_arcsec / 3600.0 / max(np.cos(np.radians(true_dec)), 1e-6)) % 360.0, true_dec


def _per_star_median(stars: np.ndarray, offsets: np.ndarray) -> np.ndarray:
    _, inverse = np.unique(stars, return_inverse=True)
    order = np.argsort(inverse, kind="stable")
    groups = np.split(offsets[order], np.cumsum(np.bincount(inverse))[:-1])
    return np.array([np.median(g, axis=0) for g in groups])


def estimate(weeks: np.ndarray, stars: np.ndarray, offsets: np.ndarray) -> list[tuple]:
    """[(week, dra, ddec, scatter, stars used)] for one instrument. offsets is
    (n, 2), recorded minus true in arcsec, for its name-matched spectra. The
    last estimates run up to WEEKS_EACH_SIDE past the newest spectrum."""
    if not len(weeks):
        return []
    order = np.argsort(weeks, kind="stable")
    weeks, stars, offsets = weeks[order], stars[order], offsets[order]
    near = np.unique(np.concatenate([np.unique(weeks) + d for d in range(-WEEKS_EACH_SIDE, WEEKS_EACH_SIDE + 1)]))
    out = []
    for week in near:
        lo = np.searchsorted(weeks, week - WEEKS_EACH_SIDE, "left")
        hi = np.searchsorted(weeks, week + WEEKS_EACH_SIDE, "right")
        if hi - lo < MIN_STARS:
            continue
        per_star = _per_star_median(stars[lo:hi], offsets[lo:hi])
        if len(per_star) < MIN_STARS:
            continue
        centre = np.median(per_star, axis=0)
        scatter = float(np.median(np.hypot(*(per_star - centre).T)))
        out.append((int(week), float(centre[0]), float(centre[1]), scatter, len(per_star)))
    return out


class OffsetModel:
    """rows: (instrument key, week, dra, ddec, scatter)."""

    def __init__(self, rows=()):
        self._usable: dict[tuple[str, int], tuple[float, float]] = {}
        sizes: dict[str, list[float]] = defaultdict(list)
        totals: dict[str, int] = defaultdict(int)
        for key, week, dra, ddec, scatter in rows:
            size = float(np.hypot(dra, ddec))
            totals[key] += 1
            if is_usable(size, scatter):
                self._usable[key, week] = (dra, ddec)
                sizes[key].append(size)
        self._usually_off = {
            key for key, s in sizes.items()
            if totals[key] >= HOLD_MIN_WEEKS and len(s) > totals[key] / 2 and np.median(s) >= HOLD_OFFSET_ARCSEC
        }

    def corrected(self, archive_code: str, instrument: str | None, day: date, ra: float, dec: float):
        """The position with that week's offset removed, or None if there's no
        usable estimate."""
        offset = self._usable.get((instrument_key(archive_code, instrument), week_of(day)))
        return None if offset is None else shift(ra, dec, *offset)

    def on_hold(self, archive_code: str, instrument: str | None, day: date) -> bool:
        key = instrument_key(archive_code, instrument)
        return key in self._usually_off and (key, week_of(day)) not in self._usable


def load(conn: psycopg.Connection) -> OffsetModel:
    return OffsetModel(conn.execute(
        "SELECT instrument_key, week, dra_arcsec, ddec_arcsec, scatter_arcsec FROM pointing_offsets").fetchall())
