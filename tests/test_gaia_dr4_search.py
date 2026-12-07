"""DR3/DR4 option on source_id searches (step 1 of the Gaia DR4 migration).

The webapp test snapshot gives star 1 a DR4 id equal to star 2's DR3 id
(see conftest.WEBAPP_TEST_DR4_ID_OF_STAR_1): the same number is a different
source in each release, so the option decides which star comes back.
"""

import csv
import io

from conftest import (
    WEBAPP_TEST_DR4_ID_OF_STAR_1,
    WEBAPP_TEST_DR4_ONLY_ID,
    WEBAPP_TEST_STAR_1,
    WEBAPP_TEST_STAR_2,
)


def test_dr4_only_star_is_searchable_and_shown(client):
    body = client.get(f"/?q={WEBAPP_TEST_DR4_ONLY_ID}").get_data(as_text=True)
    assert f"<dt>Gaia DR4 source_id</dt><dd>{WEBAPP_TEST_DR4_ONLY_ID}" in body
    assert "new in Gaia DR4" in body
    assert "<dt>Total spectra</dt><dd>1</dd>" in body
    # Radial search results link to it by its DR4 id.
    radial = client.get("/?ra=150.0&dec=-30.0&radius=1&mode=radius").get_data(as_text=True)
    assert f'href="?q={WEBAPP_TEST_DR4_ONLY_ID}&amp;dr=dr4"' in radial


def test_batch_finds_dr4_only_star(client):
    resp = client.post("/batch", data={"names": f"{WEBAPP_TEST_DR4_ONLY_ID}\n", "format": "csv"})
    rows = list(csv.DictReader(io.StringIO(resp.get_data(as_text=True))))
    assert rows[0]["status"] == "tracked (Gaia DR4 only)"
    assert rows[0]["source_id"] == "" and rows[0]["gaia_dr4_source_id"] == str(WEBAPP_TEST_DR4_ONLY_ID)
    assert rows[0]["archive"] == "Webapp Test Archive D"


def test_precomputed_tables_link_dr4_only_star_by_dr4_id(client):
    assert "q=None" not in client.get("/leaderboard").get_data(as_text=True)
    sky = client.get("/sky").get_data(as_text=True)
    assert f"q={WEBAPP_TEST_DR4_ONLY_ID}\\u0026dr=dr4" in sky or f"q={WEBAPP_TEST_DR4_ONLY_ID}&dr=dr4" in sky


def _no_gaia_lookup(*args, **kwargs):
    raise AssertionError("a DR4 id must not be looked up as a DR3 position")


def test_dr4_option_shown_when_snapshot_has_dr4_ids(client, webapp_module):
    assert webapp_module.DR4_SEARCH_AVAILABLE
    body = client.get("/").get_data(as_text=True)
    assert '<select name="dr">' in body


def test_same_number_finds_different_star_per_release(client):
    # DR4 is the default release.
    dr4 = client.get(f"/?q={WEBAPP_TEST_DR4_ID_OF_STAR_1}").get_data(as_text=True)
    assert "TEST STAR ONE" in dr4
    assert f"<dt>Gaia DR3 source_id</dt><dd>{WEBAPP_TEST_STAR_1}</dd>" in dr4
    assert f"<dt>Gaia DR4 source_id</dt><dd>{WEBAPP_TEST_DR4_ID_OF_STAR_1}" in dr4
    assert dr4.index("Gaia DR4 source_id</dt>") < dr4.index("Gaia DR3 source_id</dt>")
    assert '<option value="dr4" selected>' in dr4
    assert "No tracked star has Gaia DR4 source_id" not in dr4  # a real DR4 hit, no fallback note

    dr3 = client.get(f"/?q={WEBAPP_TEST_DR4_ID_OF_STAR_1}&dr=dr3").get_data(as_text=True)
    assert "TEST STAR TWO" in dr3
    assert '<option value="dr3" selected>' in dr3


def test_bare_dr3_id_falls_back_with_a_note(client):
    # Star 1's DR3 id isn't anyone's DR4 id: found as DR3, and the page says so.
    body = client.get(f"/?q={WEBAPP_TEST_STAR_1}").get_data(as_text=True)
    assert "TEST STAR ONE" in body
    assert (f"No tracked star has Gaia DR4 source_id {WEBAPP_TEST_STAR_1}; showing the star with "
            f"Gaia DR3 source_id {WEBAPP_TEST_STAR_1} instead.") in body


def test_explicit_dr4_designation_does_not_fall_back(client):
    body = client.get(f"/?q=Gaia+DR4+{WEBAPP_TEST_STAR_1}").get_data(as_text=True)
    assert f"No tracked star with Gaia DR4 source_id {WEBAPP_TEST_STAR_1}." in body
    assert "TEST STAR ONE" not in body.split("No tracked star", 1)[1][:200]


def test_site_links_name_their_release(client):
    # Search results built from stars rows link by DR4 id; star 2 has none, so DR3.
    radial = client.get("/?ra=10.68458&dec=41.26906&radius=1&mode=radius").get_data(as_text=True)
    assert f'href="?q={WEBAPP_TEST_DR4_ID_OF_STAR_1}&amp;dr=dr4"' in radial
    # Precomputed tables only carry DR3 ids: their links say dr=dr3.
    leaderboard = client.get("/leaderboard").get_data(as_text=True)
    assert "&amp;dr=dr3" in leaderboard and "?q=None" not in leaderboard
    star_page = client.get(f"/?q={WEBAPP_TEST_DR4_ID_OF_STAR_1}").get_data(as_text=True)
    assert f'href="?q={WEBAPP_TEST_DR4_ID_OF_STAR_1}&amp;dr=dr4&amp;format=csv"' in star_page


def test_designation_names_its_own_release(client):
    body = client.get(f"/?q=Gaia+DR4+{WEBAPP_TEST_DR4_ID_OF_STAR_1}").get_data(as_text=True)
    assert "TEST STAR ONE" in body
    body = client.get(f"/?q=Gaia+DR3+{WEBAPP_TEST_STAR_2}&dr=dr4").get_data(as_text=True)
    assert "TEST STAR TWO" in body


def test_untracked_dr4_id_skips_the_dr3_position_lookup(client, monkeypatch, webapp_module):
    monkeypatch.setattr(webapp_module, "resolve_gaia_position", _no_gaia_lookup)
    body = client.get("/?q=123456789012345678").get_data(as_text=True)
    assert "No tracked star with Gaia DR4 source_id 123456789012345678 (or Gaia DR3 source_id / HR number)." in body


def test_explicit_dr3_designation_is_not_read_as_an_hr_number(client, monkeypatch, webapp_module):
    # A bare number falls back to Bright Star (HR) numbers; "Gaia DR3 <n>" must not.
    monkeypatch.setattr(webapp_module, "resolve_gaia_position", lambda *a, **k: None)
    body = client.get("/?q=Gaia+DR3+5340").get_data(as_text=True)
    assert "No tracked star with source_id 5340." in body


def test_dr4_request_ignored_without_dr4_ids(client, monkeypatch, webapp_module):
    monkeypatch.setattr(webapp_module, "DR4_SEARCH_AVAILABLE", False)
    body = client.get(f"/?q={WEBAPP_TEST_DR4_ID_OF_STAR_1}&dr=dr4").get_data(as_text=True)
    assert "TEST STAR TWO" in body  # read as DR3
    assert '<select name="dr">' not in body
    body = client.get(f"/?q=Gaia+DR4+{WEBAPP_TEST_DR4_ID_OF_STAR_1}").get_data(as_text=True)
    assert "Gaia DR4 source_id search isn&#39;t available yet." in body


def test_batch_reads_ids_as_dr4_when_asked(client):
    resp = client.post("/batch", data={
        "names": f"{WEBAPP_TEST_DR4_ID_OF_STAR_1}\n123456789012345678\n",
        "dr": "dr4",
        "format": "csv",
    })
    rows = list(csv.DictReader(io.StringIO(resp.get_data(as_text=True))))
    by_query = {}
    for r in rows:
        by_query.setdefault(r["query"], []).append(r)
    star1_rows = by_query[str(WEBAPP_TEST_DR4_ID_OF_STAR_1)]
    assert {r["source_id"] for r in star1_rows} == {str(WEBAPP_TEST_STAR_1)}
    assert all(r["status"] == "tracked" for r in star1_rows)
    assert by_query["123456789012345678"][0]["status"] == "not tracked (as Gaia DR4 or DR3 id)"
    assert {r["gaia_dr4_source_id"] for r in star1_rows} == {str(WEBAPP_TEST_DR4_ID_OF_STAR_1)}


def test_batch_header_naming_dr4_switches_release(client, monkeypatch, webapp_module):
    monkeypatch.setattr(webapp_module, "resolve_stellar_gaia_ids_batch", lambda names: {})
    body = client.post("/batch", data={
        "names": f"gaia_dr4_source_id\n{WEBAPP_TEST_DR4_ID_OF_STAR_1}\n",
    }).get_data(as_text=True)
    assert "looked like a column header and was skipped" in body
    assert "Bare numeric source_ids were read as Gaia DR4" in body
    assert "TEST STAR ONE" in body
    # The CSV re-download keeps DR4 even though the header line is gone.
    assert '<input type="hidden" name="dr" value="dr4">' in body


def test_batch_mixed_designations(client, monkeypatch, webapp_module):
    monkeypatch.setattr(webapp_module, "resolve_stellar_gaia_ids_batch", lambda names: {})
    resp = client.post("/batch", data={
        "names": f"Gaia DR4 {WEBAPP_TEST_DR4_ID_OF_STAR_1}\nGaia DR3 {WEBAPP_TEST_STAR_2}\n",
        "format": "csv",
    })
    rows = list(csv.DictReader(io.StringIO(resp.get_data(as_text=True))))
    got = {r["query"]: r["source_id"] for r in rows}
    assert got[f"Gaia DR4 {WEBAPP_TEST_DR4_ID_OF_STAR_1}"] == str(WEBAPP_TEST_STAR_1)
    assert got[f"Gaia DR3 {WEBAPP_TEST_STAR_2}"] == str(WEBAPP_TEST_STAR_2)


def test_batch_defaults_to_dr4_and_falls_back_to_dr3(client):
    resp = client.post("/batch", data={
        "names": f"{WEBAPP_TEST_DR4_ID_OF_STAR_1}\n{WEBAPP_TEST_STAR_1}\n",
        "format": "csv",
    })
    rows = {r["query"]: r for r in csv.DictReader(io.StringIO(resp.get_data(as_text=True)))}
    # DR4 default: star 1 by its DR4 id; star 1's DR3 id isn't a DR4 id, so read as DR3.
    assert rows[str(WEBAPP_TEST_DR4_ID_OF_STAR_1)]["source_id"] == str(WEBAPP_TEST_STAR_1)
    assert rows[str(WEBAPP_TEST_DR4_ID_OF_STAR_1)]["status"] == "tracked"
    assert rows[str(WEBAPP_TEST_STAR_1)]["status"] == "tracked (as Gaia DR3 id)"


def test_batch_header_naming_dr3_reads_dr3(client):
    resp = client.post("/batch", data={
        "names": f"gaia_dr3_source_id\n{WEBAPP_TEST_STAR_2}\n",
        "format": "csv",
    })
    rows = list(csv.DictReader(io.StringIO(resp.get_data(as_text=True))))
    # Star 2's DR3 id is star 1's DR4 id; the header says DR3, so star 2.
    assert {r["source_id"] for r in rows} == {str(WEBAPP_TEST_STAR_2)}
    assert rows[0]["status"] == "tracked"
