"""scripts.load_dr3_neighbourhood + scripts.assign_gaia_dr4_ids (step 1 of
the Gaia DR4 migration). Runs against the local test database; the
neighbourhood tables are emptied before and after each test (they hold
nothing else there)."""

import io

import numpy as np
import pytest

from conftest import TEST_ID_LOW
from scripts import assign_gaia_dr4_ids, load_dr3_neighbourhood

DR4_BASE = 800_000_000_000_000_000  # synthetic DR4 ids, outside every DR3 test range


def _clear_neighbourhood(conn):
    with conn.cursor() as cur:
        cur.execute("DELETE FROM gaia_dr3_dr4_neighbourhood")
        cur.execute("DELETE FROM gaia_dr3_dr4_neighbourhood_load_log")
    conn.commit()


@pytest.fixture
def nconn(conn):
    _clear_neighbourhood(conn)
    conn.autocommit = True  # as the scripts' main() connect
    yield conn
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE stars SET gaia_dr4_source_id = NULL, dr4_merged_into_star_id = NULL "
            "WHERE gaia_dr4_source_id BETWEEN %s AND %s OR dr4_merged_into_star_id IS NOT NULL",
            (DR4_BASE, DR4_BASE + 10_000),
        )
    conn.commit()
    _clear_neighbourhood(conn)


def _add_stars(conn, offsets):
    with conn.cursor() as cur:
        for off in offsets:
            cur.execute("INSERT INTO stars (gaia_source_id, ra, dec) VALUES (%s, 1.0, 1.0)", (TEST_ID_LOW + off,))
    conn.commit()


def _add_rows(conn, rows, chunk_key, looked_up=None):
    """rows: (dr3 offset, dr4 offset, dist, dmag, probable); looked_up: the
    dr3 offsets a TAP chunk asked about."""
    load_dr3_neighbourhood.insert_rows(
        conn,
        [(TEST_ID_LOW + a, DR4_BASE + b, dist, dmag, True, prob) for a, b, dist, dmag, prob in rows],
        chunk_key,
        looked_up_ids=None if looked_up is None else [TEST_ID_LOW + o for o in looked_up],
    )


def _star(conn, off):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT gaia_dr4_source_id, dr4_match_status, dr4_n_probable, dr4_merged_into_star_id, "
            "dr4_checked_at IS NOT NULL, star_id FROM stars WHERE gaia_source_id = %s",
            (TEST_ID_LOW + off,),
        )
        return cur.fetchone()


def _tap_key(lo, hi):
    return f"tap:{TEST_ID_LOW + lo}-{TEST_ID_LOW + hi}"


def test_assign_covers_every_outcome(nconn):
    _add_stars(nconn, range(1, 8))
    _add_rows(nconn, [
        (1, 1, 0.01, 0.02, True),                       # matched
        (2, 2, 0.20, 0.70, True), (2, 3, 0.05, 0.10, True),  # split: smaller |dmag| (DR4 +3) wins
        (3, 4, 0.30, 0.50, True), (4, 4, 0.10, 0.05, True),  # merge: star 4 matches better
        (5, 5, 2.00, 3.00, False),                      # rows, none probable
    ], _tap_key(1, 6), looked_up=range(1, 7))
    # star 6: asked about in that TAP chunk, no rows -> no_counterpart
    # star 7: never looked up -> left pending

    assign_gaia_dr4_ids.assign(nconn)

    assert _star(nconn, 1)[:3] == (DR4_BASE + 1, "matched", 1)
    assert _star(nconn, 2)[:3] == (DR4_BASE + 3, "split", 2)
    star4_id = _star(nconn, 4)[5]
    assert _star(nconn, 4)[:2] == (DR4_BASE + 4, "matched")
    assert _star(nconn, 3)[:4] == (None, "merged", 1, star4_id)
    assert _star(nconn, 5)[:3] == (None, "no_probable_match", 0)
    assert _star(nconn, 6)[:2] == (None, "no_counterpart")
    assert _star(nconn, 7)[1] is None and _star(nconn, 7)[4] is False


def test_complete_flag_marks_unloaded_stars_without_counterpart(nconn):
    _add_stars(nconn, [1])
    assign_gaia_dr4_ids.assign(nconn)
    assert _star(nconn, 1)[4] is False
    assign_gaia_dr4_ids.assign(nconn, complete=True)
    assert _star(nconn, 1)[1] == "no_counterpart"


def test_existing_holder_keeps_its_dr4_id_on_a_later_run(nconn):
    _add_stars(nconn, [1])
    _add_rows(nconn, [(1, 1, 0.5, 0.5, True)], _tap_key(1, 1))
    assign_gaia_dr4_ids.assign(nconn)
    holder = _star(nconn, 1)[5]

    # A star added later that matches the same DR4 source better still
    # doesn't take it from the star that already holds it.
    _add_stars(nconn, [2])
    _add_rows(nconn, [(2, 1, 0.01, 0.01, True)], _tap_key(2, 2))
    assign_gaia_dr4_ids.assign(nconn)
    assert _star(nconn, 1)[:2] == (DR4_BASE + 1, "matched")
    assert _star(nconn, 2)[:4] == (None, "merged", 1, holder)

    # --redo recomputes from scratch: now the better match wins.
    assign_gaia_dr4_ids.assign(nconn, redo=True)
    assert _star(nconn, 2)[:2] == (DR4_BASE + 1, "matched")
    assert _star(nconn, 1)[1] == "merged"


def test_dry_run_rolls_back(nconn):
    _add_stars(nconn, [1])
    _add_rows(nconn, [(1, 1, 0.01, 0.02, True)], _tap_key(1, 1))
    summary = assign_gaia_dr4_ids.assign(nconn, dry_run=True)
    assert summary.get("matched", 0) >= 1
    assert _star(nconn, 1)[4] is False


def test_tap_load_is_chunked_and_resumable(nconn):
    _add_stars(nconn, [1, 2, 3])
    ours = {TEST_ID_LOW + i for i in (1, 2, 3)}
    calls = []

    def fake_fetch(chunk):
        calls.append([int(x) for x in chunk])
        # star 3 has no DR4 neighbour at all
        return [(int(x), DR4_BASE + int(x) - TEST_ID_LOW, 0.01, 0.0, True, True)
                for x in chunk if int(x) in ours and int(x) != TEST_ID_LOW + 3]

    load_dr3_neighbourhood.load_via_tap(nconn, chunk_size=2, limit_chunks=None, fetch=fake_fetch)
    fetched = {i for c in calls for i in c}
    assert ours <= fetched
    assert all(len(c) <= 2 for c in calls)

    # Star 3 was asked about and had no row: marked by the loader itself.
    assert _star(nconn, 3)[1] == "no_counterpart" and _star(nconn, 3)[4] is True

    # Second run: stars 1 and 2 have rows, star 3 is checked -- none of
    # ours is fetched again (and no load-log key collides).
    calls.clear()
    load_dr3_neighbourhood.load_via_tap(nconn, chunk_size=2, limit_chunks=None, fetch=fake_fetch)
    assert not (ours & {i for c in calls for i in c})

    assign_gaia_dr4_ids.assign(nconn)
    assert _star(nconn, 1)[1] == "matched"
    assert _star(nconn, 3)[1] == "no_counterpart"

    # --redo leaves the loader's no_counterpart alone (no rows to redo from).
    assign_gaia_dr4_ids.assign(nconn, redo=True)
    assert _star(nconn, 3)[1] == "no_counterpart"


def test_each_tap_chunk_is_committed_before_the_next_is_fetched(nconn):
    # The first prod run (2026-12-02) ran every chunk inside one implicit
    # transaction: nothing was visible to anyone else, or survived a crash,
    # until the whole ~9-hour load ended. Check from a second connection.
    import os

    import psycopg

    _add_stars(nconn, [1, 2])
    seen_by_other = []

    def fake_fetch(chunk):
        with psycopg.connect(os.environ.get("DATABASE_URL", "postgresql:///spectra_test")) as other:
            seen_by_other.append(other.execute(
                "SELECT count(*) FROM gaia_dr3_dr4_neighbourhood WHERE dr3_source_id = %s", (TEST_ID_LOW + 1,)
            ).fetchone()[0])
        return [(int(x), DR4_BASE + 1, 0.01, 0.0, True, True) for x in chunk if int(x) == TEST_ID_LOW + 1]

    ids = load_dr3_neighbourhood.pending_dr3_ids(nconn)
    first_chunk_size = int(np.searchsorted(ids, TEST_ID_LOW + 1)) + 1  # star 1 ends chunk 1
    load_dr3_neighbourhood.load_via_tap(nconn, chunk_size=first_chunk_size, limit_chunks=2, fetch=fake_fetch)
    assert seen_by_other[0] == 0
    assert len(seen_by_other) == 2 and seen_by_other[1] == 1


def test_insert_rows_refuses_a_non_autocommit_connection(conn):
    with pytest.raises(ValueError, match="autocommit"):
        load_dr3_neighbourhood.insert_rows(conn, [], "tap:test")


def test_filter_file_keeps_only_our_ids():
    text = io.StringIO(
        "# %ECSV 1.0\n"
        "# ---\n"
        "source_id,dr3_source_id,angular_distance,magnitude_difference,proper_motion_propagation,probable_match\n"
        "101,11,0.01,0.02,true,true\n"
        "102,12,1.5,,false,false\n"
        "103,13,0.02,0.01,true,True\n"
    )
    rows = load_dr3_neighbourhood.filter_file(text, np.array([11, 13], dtype=np.int64))
    assert rows == [(11, 101, 0.01, 0.02, True, True), (13, 103, 0.02, 0.01, True, True)]


def test_filter_file_rejects_unexpected_columns():
    with pytest.raises(ValueError, match="missing column"):
        load_dr3_neighbourhood.filter_file(io.StringIO("a,b\n1,2\n"), np.array([1], dtype=np.int64))


def _write_parquet(path, rows):
    """rows: (dr4 source_id, dr3_source_id, dist, dmag, pmprop, probable)"""
    import duckdb

    con = duckdb.connect()
    con.execute(
        "CREATE TABLE t (source_id BIGINT, dr3_source_id BIGINT, angular_distance FLOAT, "
        "magnitude_difference FLOAT, proper_motion_propagation BOOLEAN, probable_match BOOLEAN)"
    )
    if rows:
        con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?, ?)", rows)
    con.execute(f"COPY t TO '{path}' (FORMAT parquet)")
    con.close()


class _MirrorSession:
    """Serves files from a local directory the way the mirror does over HTTP."""

    def __init__(self, root):
        self.root = root

    def get(self, url, stream=False):
        rel = url.split("/MIRROR/", 1)[1]
        return _MirrorResponse((self.root / rel).read_bytes())


class _MirrorResponse:
    def __init__(self, data):
        self.data = data
        self.text = data.decode(errors="replace")

    def raise_for_status(self):
        pass

    def iter_content(self, size):
        for i in range(0, len(self.data), size):
            yield self.data[i:i + size]

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _build_mirror(tmp_path, files, bad_md5=()):
    """files: {relative path: rows}; returns the mirror's base URL."""
    import hashlib

    lines = []
    for rel, rows in files.items():
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        _write_parquet(p, rows)
        md5 = "0" * 32 if rel in bad_md5 else hashlib.md5(p.read_bytes()).hexdigest()
        lines.append(f"{md5}  ./{rel}")
    (tmp_path / "_MD5SUM.txt").write_text("\n".join(lines) + "\n")
    return "https://example.invalid/MIRROR"


def test_mirror_load_filters_dedupes_resumes_and_reports_bad_files(nconn, tmp_path, monkeypatch):
    monkeypatch.setattr(load_dr3_neighbourhood, "DOWNLOAD_RETRIES", 1)
    _add_stars(nconn, [1, 2, 3])
    s1, s2 = TEST_ID_LOW + 1, TEST_ID_LOW + 2
    # A row for star 1 the TAP path already loaded.
    _add_rows(nconn, [(1, 1, 0.1, 0.01, True)], "tap:test")
    base = _build_mirror(tmp_path, {
        "data/region=000/a.parquet": [
            (DR4_BASE + 1, s1, 0.1, 0.01, True, True),     # same as the TAP row: skipped
            (DR4_BASE + 7, 123, 0.1, 0.0, True, True),      # not one of ours
        ],
        "data/region=001/b.parquet": [
            (DR4_BASE + 2, s1, 800.0, 9.0, True, False),    # star 1's second neighbour, another file
            (DR4_BASE + 3, s2, 0.2, None, True, True),      # NULL magnitude difference
        ],
        "data/region=002/c.parquet": [(DR4_BASE + 4, TEST_ID_LOW + 3, 0.1, 0.0, True, True)],
    }, bad_md5={"data/region=002/c.parquet"})
    factory = lambda: _MirrorSession(tmp_path)  # noqa: E731

    loaded, failed = load_dr3_neighbourhood.load_from_mirror(nconn, base, workers=2, session_factory=factory)
    assert loaded == 2
    assert failed == ["data/region=002/c.parquet"]
    with nconn.cursor() as cur:
        cur.execute(
            "SELECT dr3_source_id, dr4_source_id, magnitude_difference, probable_match "
            "FROM gaia_dr3_dr4_neighbourhood ORDER BY dr3_source_id, dr4_source_id"
        )
        assert cur.fetchall() == [
            (s1, DR4_BASE + 1, pytest.approx(0.01), True),
            (s1, DR4_BASE + 2, pytest.approx(9.0), False),
            (s2, DR4_BASE + 3, None, True),
        ]
        cur.execute("SELECT chunk_key FROM gaia_dr3_dr4_neighbourhood_load_log ORDER BY 1")
        assert [r[0] for r in cur.fetchall()] == ["data/region=000/a.parquet", "data/region=001/b.parquet", "tap:test"]

    # Re-run: only the failed file is attempted (still bad -> still failed).
    loaded, failed = load_dr3_neighbourhood.load_from_mirror(nconn, base, workers=2, session_factory=factory)
    assert (loaded, failed) == (0, ["data/region=002/c.parquet"])

    # After every file is in, --complete marks the rest.
    assign_gaia_dr4_ids.assign(nconn)
    assert _star(nconn, 1)[:3] == (DR4_BASE + 1, "matched", 1)
    assert _star(nconn, 2)[:2] == (DR4_BASE + 3, "matched")


def test_region_spans_match_real_mirror_files():
    # Real region names; ids checked on 2026-12-02 against the files that hold them.
    files = [("m", f"data/region={r}/sector_001/x.parquet")
             for r in ("000", "0010", "0011", "0012", "0013", "712101", "B333")]
    spans = load_dr3_neighbourhood.region_spans(files)
    for dr3_id, region in [(4295806720, "000"), (36028693940092160, "000"), (36028973114873216, "0010"),
                           (4260968888960218112, "712101"), (6917528993281819008, "B333")]:
        got = load_dr3_neighbourhood.files_for_cells(spans, np.array([dr3_id >> 35], dtype=np.int64))
        assert [rel for _, rel in got] == [f"data/region={region}/sector_001/x.parquet"]


def test_cells_with_neighbours_adds_the_eight_around():
    cell = 124010516  # an interior level-12 cell
    cells = load_dr3_neighbourhood.cells_with_neighbours(np.array([cell << 35], dtype=np.int64))
    assert cell in cells and len(cells) == 9


def _whole_sky_mirror(tmp_path, rows_by_base, bad_md5=()):
    """12 depth-0 regions (one per HEALPix base pixel); rows_by_base: {base: rows}."""
    return _build_mirror(
        tmp_path,
        {f"data/region={b:X}/sector_001/f.parquet": rows_by_base.get(b, []) for b in range(12)},
        bad_md5=bad_md5,
    )


class _TrackingMirrorSession(_MirrorSession):
    fetched: list = []

    def get(self, url, stream=False):
        if url.endswith(".parquet"):
            _TrackingMirrorSession.fetched.append(url.split("/MIRROR/", 1)[1])
        return super().get(url, stream)


def test_new_stars_load_only_their_files_and_mark_no_counterpart(nconn, tmp_path, monkeypatch):
    monkeypatch.setattr(load_dr3_neighbourhood, "DOWNLOAD_RETRIES", 1)
    _add_stars(nconn, [1, 2, 3])
    s1, s2, s3 = (TEST_ID_LOW + i for i in (1, 2, 3))
    base = int(s1 >> 35) // 4 ** 12  # all test ids sit in one base pixel
    # Star 3 already has a decision: must be left alone.
    with nconn.cursor() as cur:
        cur.execute("UPDATE stars SET dr4_match_status = 'matched', dr4_checked_at = now() WHERE gaia_source_id = %s", (s3,))
    far = (base + 6) % 12
    mirror = _whole_sky_mirror(tmp_path, {
        base: [(DR4_BASE + 1, s1, 0.1, 0.0, True, True)],    # star 1's neighbour; star 2 has none
        far: [(DR4_BASE + 9, s2, 0.1, 0.0, True, True)],      # wrong part of the sky: never fetched
    })
    _TrackingMirrorSession.fetched = []
    factory = lambda: _TrackingMirrorSession(tmp_path)  # noqa: E731

    loaded, failed, marked = load_dr3_neighbourhood.load_new_stars_from_mirror(nconn, mirror, workers=2,
                                                                               session_factory=factory)
    assert (loaded, failed, marked) == (1, [], 1)
    assert f"data/region={far:X}/sector_001/f.parquet" not in _TrackingMirrorSession.fetched
    assert f"data/region={base:X}/sector_001/f.parquet" in _TrackingMirrorSession.fetched
    assert _star(nconn, 2)[1] == "no_counterpart"
    assert _star(nconn, 3)[1] == "matched"
    assign_gaia_dr4_ids.assign(nconn)
    assert _star(nconn, 1)[:2] == (DR4_BASE + 1, "matched")

    # Nothing pending now: a no-op.
    assert load_dr3_neighbourhood.load_new_stars_from_mirror(nconn, mirror, session_factory=factory) == (0, [], 0)


def test_new_stars_left_pending_when_a_file_fails(nconn, tmp_path, monkeypatch):
    monkeypatch.setattr(load_dr3_neighbourhood, "DOWNLOAD_RETRIES", 1)
    _add_stars(nconn, [2])
    base = int((TEST_ID_LOW + 2) >> 35) // 4 ** 12
    mirror = _whole_sky_mirror(tmp_path, {}, bad_md5={f"data/region={base:X}/sector_001/f.parquet"})
    loaded, failed, marked = load_dr3_neighbourhood.load_new_stars_from_mirror(
        nconn, mirror, session_factory=lambda: _MirrorSession(tmp_path))
    assert failed and marked == 0
    assert _star(nconn, 2)[4] is False  # still pending, retried next week


def test_list_mirror_files_parses_md5sum():
    class S:
        def get(self, url):
            return _MirrorResponse(b"abc  ./data/region=000/x.parquet\nfff  ./_readme.txt\n\n")

    assert load_dr3_neighbourhood.list_mirror_files("u", S()) == [("abc", "data/region=000/x.parquet")]


class _FakeResponse:
    def __init__(self, status_code):
        self.status_code = status_code


def test_gaia_session_logs_in_with_env_credentials(monkeypatch):
    from sync.base import _TimeoutSession

    posted = {}

    def fake_post(self, url, data=None, **kwargs):
        posted["url"], posted["data"] = url, data
        self.cookies.set("JSESSIONID", "abc")
        return _FakeResponse(200)

    monkeypatch.setattr(_TimeoutSession, "post", fake_post)
    monkeypatch.setenv("GAIA_USER", "someone")
    monkeypatch.setenv("GAIA_PASSWORD", "secret")
    session = load_dr3_neighbourhood.gaia_session(login=True)
    assert posted["url"] == load_dr3_neighbourhood.GAIA_LOGIN_URL
    assert posted["data"] == {"username": "someone", "password": "secret"}
    assert session.cookies.get("JSESSIONID") == "abc"


def test_gaia_session_failed_login_raises_without_the_password(monkeypatch):
    from sync.base import _TimeoutSession

    monkeypatch.setattr(_TimeoutSession, "post", lambda self, url, data=None, **k: _FakeResponse(401))
    monkeypatch.setenv("GAIA_USER", "someone")
    monkeypatch.setenv("GAIA_PASSWORD", "secret")
    with pytest.raises(RuntimeError, match="login failed") as excinfo:
        load_dr3_neighbourhood.gaia_session(login=True)
    assert "secret" not in str(excinfo.value)


def test_gaia_session_anonymous_skips_login(monkeypatch):
    from sync.base import _TimeoutSession

    def fail(*a, **k):
        raise AssertionError("anonymous session must not log in")

    monkeypatch.setattr(_TimeoutSession, "post", fail)
    load_dr3_neighbourhood.gaia_session(login=False)
