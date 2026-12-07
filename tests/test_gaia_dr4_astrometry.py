"""scripts.load_gaia_dr4_mirror + scripts.switch_stars_to_dr4 (step 2, part 1
of the Gaia DR4 migration). Runs against the local test database; the DR4
mirror tables are emptied before and after each test (they hold nothing
else there)."""

import pytest

from conftest import TEST_BSC_HR_LOW, TEST_ID_LOW
from scripts import load_gaia_dr4_mirror, switch_stars_to_dr4
from scripts.load_dr3_neighbourhood import region_cell_range

REGION = "8"  # a whole HEALPix base pixel
R_LO = region_cell_range(REGION)[0] << 35  # first DR4 source_id in it


def _clear(conn):
    with conn.cursor() as cur:
        cur.execute("DELETE FROM gaia_dr4_source_mirror")
        cur.execute("DELETE FROM gaia_dr4_source_mirror_load_log")
        cur.execute("DELETE FROM gaia_dr4_star_astrometry")
        cur.execute(
            "UPDATE stars SET gaia_dr4_source_id = NULL, dr4_merged_into_star_id = NULL "
            "WHERE gaia_dr4_source_id BETWEEN %s AND %s", (R_LO, R_LO + 10_000),
        )
    conn.commit()


@pytest.fixture
def aconn(conn):
    _clear(conn)
    conn.autocommit = True
    yield conn
    conn.autocommit = False
    _clear(conn)


def _add_star(conn, off, dr4_off=None, status="matched", pmra=5.0, g=10.0, plx=2.0):
    conn.execute(
        "INSERT INTO stars (gaia_source_id, ra, dec, ref_epoch, pmra, pmdec, parallax, phot_g_mean_mag, "
        "phot_bp_mean_mag, phot_rp_mean_mag, gaia_dr4_source_id, dr4_match_status, dr4_checked_at) "
        "VALUES (%s, 10.0, 20.0, 2016.0, %s, -3.0, %s, %s, 10.5, 9.5, %s, %s, now())",
        (TEST_ID_LOW + off, pmra, plx, g, None if dr4_off is None else R_LO + dr4_off, status),
    )


def _stage(conn, rows):
    """rows: (dr4 offset, ra, dec, epoch, pmra, pmdec, plx, g, bp, rp)"""
    for r in rows:
        conn.execute(
            "INSERT INTO gaia_dr4_star_astrometry VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, true)",
            (R_LO + r[0], *r[1:]),
        )


def _get(conn, off):
    return conn.execute(
        "SELECT astrometry_release, ra, dec, ref_epoch, pmra, parallax, phot_g_mean_mag, dr3_ra, dr3_ref_epoch, "
        "dr3_pmra, dr3_phot_g_mean_mag FROM stars WHERE gaia_source_id = %s", (TEST_ID_LOW + off,),
    ).fetchone()


def test_switch_moves_eligible_stars_to_dr4_and_undo_restores(aconn):
    _add_star(aconn, 1, dr4_off=1)                         # normal
    _add_star(aconn, 2, dr4_off=2, status="split")         # split: also switches
    _add_star(aconn, 3, dr4_off=3)                         # DR4 has no pm, DR3 does: stays DR3
    _add_star(aconn, 4, status="no_probable_match")        # no DR4 id: stays DR3
    _add_star(aconn, 5, dr4_off=5)                         # DR4 lacks G: keeps DR3 G
    aconn.execute(
        "INSERT INTO stars (source_catalog, astrometry_release, bsc_hr_number, ra, dec, ref_epoch) "
        "VALUES ('bsc5', 'bsc5', %s, 1.0, 2.0, 2000.0)", (TEST_BSC_HR_LOW + 1,),
    )
    _stage(aconn, [
        (1, 10.1, 20.1, 2017.5, 6.0, -3.1, 2.1, 10.2, 10.6, 9.6),
        (2, 10.2, 20.2, 2017.5, 6.0, -3.1, 2.1, 10.2, 10.6, 9.6),
        (3, 10.3, 20.3, 2016.6, None, None, None, 10.2, None, None),
        (5, 10.5, 20.5, 2017.5, 6.0, -3.1, None, None, None, None),
    ])

    assert switch_stars_to_dr4.switch(aconn, dry_run=True) == 3
    assert _get(aconn, 1)[0] == "dr3"

    switch_stars_to_dr4.switch(aconn)
    assert _get(aconn, 1) == ("dr4", 10.1, 20.1, 2017.5, pytest.approx(6.0), pytest.approx(2.1),
                              pytest.approx(10.2), 10.0, 2016.0, 5.0, pytest.approx(10.0))
    assert _get(aconn, 2)[0] == "dr4"
    assert _get(aconn, 3)[0] == "dr3" and _get(aconn, 3)[1] == 10.0
    assert _get(aconn, 4)[0] == "dr3"
    s5 = _get(aconn, 5)
    assert s5[0] == "dr4" and s5[5] == pytest.approx(2.0) and s5[6] == pytest.approx(10.0)  # DR3 plx, G kept
    bsc = aconn.execute("SELECT astrometry_release, ra FROM stars WHERE bsc_hr_number = %s",
                        (TEST_BSC_HR_LOW + 1,)).fetchone()
    assert bsc == ("bsc5", 1.0)

    # Re-running changes nothing more.
    assert switch_stars_to_dr4.switch(aconn) == 0

    switch_stars_to_dr4.undo(aconn)
    assert _get(aconn, 1) == ("dr3", 10.0, 20.0, 2016.0, 5.0, pytest.approx(2.0), pytest.approx(10.0),
                              None, None, None, None)


def test_new_stars_mode_never_does_the_bulk_switch(aconn):
    _add_star(aconn, 1, dr4_off=1)   # staged by the mirror load, not switched by hand yet
    _add_star(aconn, 2, dr4_off=2)   # added after the load: only in the mirror
    _stage(aconn, [(1, 10.1, 20.1, 2017.5, 6.0, -3.1, 2.1, 10.2, 10.6, 9.6)])
    aconn.execute(
        "INSERT INTO gaia_dr4_source_mirror VALUES (%s, 11.0, 21.0, 2017.5, 1.0, 1.0, 1.0, 9.0, 9.5, 8.5, true)",
        (R_LO + 2,),
    )
    # Before the full switch has been run by hand: a no-op (the weekly cron).
    assert switch_stars_to_dr4.switch(aconn, new_stars=True) == 0
    assert _get(aconn, 1)[0] == "dr3" and _get(aconn, 2)[0] == "dr3"

    # After a full switch, --new-stars switches just the newly assigned star.
    switch_stars_to_dr4.switch(aconn)
    assert _get(aconn, 1)[0] == "dr4" and _get(aconn, 2)[0] == "dr3"
    assert switch_stars_to_dr4.switch(aconn, new_stars=True) == 1
    assert _get(aconn, 2)[:4] == ("dr4", 11.0, 21.0, 2017.5)


def test_new_stars_mode_leaves_other_staged_stars_alone(aconn):
    _add_star(aconn, 1, dr4_off=1)
    _add_star(aconn, 3, dr4_off=3)
    _stage(aconn, [(1, 10.1, 20.1, 2017.5, 6.0, -3.1, 2.1, 10.2, 10.6, 9.6)])
    switch_stars_to_dr4.switch(aconn)  # star 1 switched; star 3 not staged
    aconn.execute("UPDATE stars SET astrometry_release = 'dr3', ra = 10.0 WHERE gaia_source_id = %s",
                  (TEST_ID_LOW + 1,))  # pretend star 1 is a staged-but-unswitched star
    aconn.execute("UPDATE stars SET astrometry_release = 'dr4', dr3_ra = ra WHERE gaia_source_id = %s",
                  (TEST_ID_LOW + 3,))  # some star was switched from DR3, so the mode is active
    assert switch_stars_to_dr4.switch(aconn, new_stars=True) == 0  # star 1 had its row already: not "new"
    assert _get(aconn, 1)[0] == "dr3"


def _write_parquet(path, columns, rows):
    import duckdb

    con = duckdb.connect()
    con.execute(f"CREATE TABLE t ({', '.join(f'{n} {t}' for n, t in columns)})")
    if rows:
        con.executemany(f"INSERT INTO t VALUES ({', '.join('?' for _ in columns)})", rows)
    con.execute(f"COPY t TO '{path}' (FORMAT parquet)")
    con.close()


AST_COLS = [("source_id", "BIGINT"), ("ra", "DOUBLE"), ("dec", "DOUBLE"), ("ref_epoch", "DOUBLE"),
            ("pmra", "DOUBLE"), ("pmdec", "DOUBLE"), ("parallax", "DOUBLE"), ("in_gaia_source", "BOOLEAN")]
PHO_COLS = [("source_id", "BIGINT"), ("phot_g_mean_mag", "FLOAT"), ("phot_bp_mean_mag", "FLOAT"),
            ("phot_rp_mean_mag", "FLOAT")]


def _region_files(tmp_path):
    """One region split differently across two astrometry and one photometry file."""
    a1, a2, p1 = (str(tmp_path / n) for n in ("a1.parquet", "a2.parquet", "p1.parquet"))
    _write_parquet(a1, AST_COLS, [(R_LO + 3, 3.0, 3.0, 2017.5, 1.0, 1.0, 1.0, True),
                                  (R_LO + 1, 1.0, 1.0, 2017.5, 1.0, 1.0, 1.0, True)])
    _write_parquet(a2, AST_COLS, [(R_LO + 2, 2.0, 2.0, 2014.68, None, None, None, False)])
    _write_parquet(p1, PHO_COLS, [(R_LO + 1, 12.0, 12.5, 11.5), (R_LO + 3, 13.0, None, None)])
    return {REGION: ([a1, a2], [p1])}


def test_stage_region_joins_and_sorts(tmp_path):
    import duckdb

    files = _region_files(tmp_path)
    out, star_out = str(tmp_path / "r.csv"), str(tmp_path / "r.stars.csv")
    load_gaia_dr4_mirror.stage_region(duckdb.connect(), *files[REGION], out, star_out, [R_LO + 3, R_LO + 99])
    lines = open(out).read().splitlines()
    assert [int(line.split(",")[0]) for line in lines] == [R_LO + 1, R_LO + 2, R_LO + 3]
    assert lines[1].split(",")[7:10] == ["", "", ""]  # no photometry row: NULLs
    assert lines[1].split(",")[3] == "2014.68"       # per-source epoch kept
    # Only our stars' ids (R_LO+99 isn't in the region's files).
    assert [int(line.split(",")[0]) for line in open(star_out).read().splitlines()] == [R_LO + 3]


def test_load_mirror_loads_regions_extracts_our_stars_and_resumes(aconn, tmp_path):
    _add_star(aconn, 1, dr4_off=1)
    files = _region_files(tmp_path)
    loaded, failed = load_gaia_dr4_mirror.load_mirror(aconn, workers=2, files_by_region=files)
    assert (loaded, failed) == (3, [])
    assert aconn.execute("SELECT count(*) FROM gaia_dr4_source_mirror").fetchone()[0] == 3
    assert aconn.execute("SELECT source_id, phot_g_mean_mag FROM gaia_dr4_star_astrometry").fetchall() == [
        (R_LO + 1, pytest.approx(12.0))]
    assert aconn.execute("SELECT region, row_count, star_rows FROM gaia_dr4_source_mirror_load_log").fetchall() == [
        (REGION, 3, 1)]
    # Logged regions are skipped.
    assert load_gaia_dr4_mirror.load_mirror(aconn, files_by_region=files) == (0, [])


def test_load_region_skips_a_star_row_already_staged(aconn, tmp_path):
    # e.g. copied by the weekly new-star switch before its region was loaded
    _stage(aconn, [(1, 9.9, 9.9, 2017.5, 1.0, 1.0, 1.0, 9.0, 9.5, 8.5)])
    region_csv, star_csv = tmp_path / "r.csv", tmp_path / "s.csv"
    row = f"{R_LO + 1},1.0,1.0,2017.5,1.0,1.0,1.0,12.0,12.5,11.5,true\n"
    region_csv.write_text(row)
    star_csv.write_text(row)
    assert load_gaia_dr4_mirror.load_region(aconn, REGION, str(region_csv), str(star_csv)) == (1, 0)
    assert aconn.execute("SELECT ra FROM gaia_dr4_star_astrometry WHERE source_id = %s",
                         (R_LO + 1,)).fetchone()[0] == 9.9


def test_load_region_refuses_non_autocommit(conn, tmp_path):
    with pytest.raises(ValueError, match="autocommit"):
        load_gaia_dr4_mirror.load_region(conn, REGION, str(tmp_path / "x.csv"), str(tmp_path / "y.csv"))


def test_dr4_only_stars_neither_open_the_weekly_gate_nor_get_undone(aconn):
    aconn.execute(
        "INSERT INTO stars (source_catalog, gaia_dr4_source_id, ra, dec, ref_epoch, astrometry_release, "
        "dr4_match_status, dr4_checked_at) VALUES ('gaia', %s, 1.0, 2.0, 2017.5, 'dr4', 'dr4_only', now())",
        (R_LO + 7,),
    )
    _add_star(aconn, 2, dr4_off=2)
    aconn.execute(
        "INSERT INTO gaia_dr4_source_mirror VALUES (%s, 11.0, 21.0, 2017.5, 1.0, 1.0, 1.0, 9.0, 9.5, 8.5, true)",
        (R_LO + 2,),
    )
    try:
        # A DR4-only star is on DR4 but wasn't switched: the bulk switch hasn't run.
        assert switch_stars_to_dr4.switch(aconn, new_stars=True) == 0
        # --undo leaves it alone (it has no DR3 values to restore).
        switch_stars_to_dr4.undo(aconn)
        row = aconn.execute("SELECT astrometry_release, ra FROM stars WHERE gaia_dr4_source_id = %s",
                            (R_LO + 7,)).fetchone()
        assert row == ("dr4", 1.0)
    finally:
        aconn.execute("DELETE FROM stars WHERE gaia_source_id IS NULL AND gaia_dr4_source_id = %s", (R_LO + 7,))
