import io
import re

import pytest

from tests.conftest import (
    WEBAPP_TEST_ARCHIVE_CODE,
    WEBAPP_TEST_ARCHIVE_CODE_B,
    WEBAPP_TEST_DR4_ID_OF_STAR_1,
    WEBAPP_TEST_STAR_1,
    WEBAPP_TEST_STAR_2,
)


def test_search_by_name_returns_grouped_holdings(client):
    resp = client.get("/?q=TEST+STAR+ONE")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "TESTSPEC" in body
    assert "Webapp Test Archive" in body
    # Both raw holdings show up as dated rows under one grouped (archive,
    # instrument) <details> block -- the "2 observations" summary count
    # confirms _group_holdings folded them together rather than listing two
    # separate groups.
    assert "2 observations</span>" in body
    assert "2024-01-01" in body and "2024-02-01" in body


def test_search_by_source_id_returns_same_star(client):
    resp = client.get(f"/?q={WEBAPP_TEST_STAR_1}")
    assert resp.status_code == 200
    assert "TESTSPEC" in resp.get_data(as_text=True)


def test_search_by_name_is_case_and_whitespace_insensitive(client):
    resp = client.get("/?q=test   star   one")
    assert resp.status_code == 200
    assert "TESTSPEC" in resp.get_data(as_text=True)


def test_search_unresolvable_name_shows_simbad_value_error(client, monkeypatch, webapp_module):
    def _raise(name, **kwargs):
        raise ValueError(f"No SIMBAD match for {name!r}")
    monkeypatch.setattr(webapp_module, "resolve_gaia_source_id", _raise)
    resp = client.get("/?q=NOT+A+REAL+STAR+NAME")
    assert resp.status_code == 200
    assert "No SIMBAD match" in resp.get_data(as_text=True)


def test_search_name_when_simbad_is_down_reports_that_plainly(client, monkeypatch, webapp_module):
    from pyvo.dal import DALServiceError

    def _raise(name, **kwargs):
        raise DALServiceError("simbad unreachable")
    monkeypatch.setattr(webapp_module, "resolve_gaia_source_id", _raise)
    resp = client.get("/?q=SOME+UNTRACKED+NAME")
    assert resp.status_code == 200
    assert "SIMBAD is currently unavailable" in resp.get_data(as_text=True)


def test_search_name_skips_simbad_when_probe_says_down(client, monkeypatch, webapp_module):
    # A failing resolve takes ~75s, past the 60s proxy timeout -- when the
    # probe already says SIMBAD is down, the resolver must not be called.
    def fail_if_called(name):
        raise AssertionError("resolver called while SIMBAD is down")
    monkeypatch.setattr(webapp_module, "_simbad_available", lambda: False)
    monkeypatch.setattr(webapp_module, "resolve_gaia_source_id", fail_if_called)
    resp = client.get("/?q=SOME+UNTRACKED+NAME")
    assert resp.status_code == 200
    assert "SIMBAD is currently unavailable" in resp.get_data(as_text=True)


def test_search_tracked_name_works_while_simbad_is_down(client, monkeypatch, webapp_module):
    monkeypatch.setattr(webapp_module, "_simbad_available", lambda: False)
    resp = client.get("/?q=TEST+STAR+ONE")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "TESTSPEC" in body
    assert "SIMBAD is currently unavailable" not in body


def test_search_unknown_source_id_reports_not_tracked(client):
    resp = client.get("/?q=123456789012345678")
    assert resp.status_code == 200
    assert "No tracked star" in resp.get_data(as_text=True)


def test_search_name_reports_gaia_timeout_plainly(client, monkeypatch, webapp_module):
    # Observed 2026-10-30: a slow Gaia cone search ran past Apache's 60s
    # proxy timeout and users got a bare "Proxy Error" page.
    def _timeout(name, **kwargs):
        assert kwargs.get("gaia_deadline_s") == webapp_module.GAIA_SEARCH_DEADLINE_S
        raise webapp_module.GaiaTimeout("slow")
    monkeypatch.setattr(webapp_module, "resolve_gaia_source_id", _timeout)
    resp = client.get("/?q=NGC+4258")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "Gaia&#39;s archive didn&#39;t answer within 30 seconds" in body
    assert "couldn&#39;t be matched to a Gaia DR3 source" in body


def test_unknown_source_id_still_reported_when_gaia_times_out(client, monkeypatch, webapp_module):
    def _timeout(source_id, deadline_s=None):
        assert deadline_s == webapp_module.GAIA_POSITION_DEADLINE_S
        raise webapp_module.GaiaTimeout("slow")
    monkeypatch.setattr(webapp_module, "resolve_gaia_position", _timeout)
    # The DR3 position fallback is for DR3 ids (DR4 is the default release).
    resp = client.get("/?q=123456789012345678&dr=dr3")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "No tracked star with source_id 123456789012345678." in body
    assert "its position couldn&#39;t be looked up" in body


def test_search_star_with_no_holdings_shows_empty_results(client):
    # dr=dr3: in the test snapshot star 2's DR3 id is also star 1's DR4 id.
    resp = client.get(f"/?q={WEBAPP_TEST_STAR_2}&dr=dr3")
    assert resp.status_code == 200
    assert "No spectroscopy holdings found for this star yet." in resp.get_data(as_text=True)


def test_star_page_shows_total_spectra_with_other_metadata(client):
    total = "<dt>Total spectra</dt><dd>{}</dd>"
    assert total.format(3) in client.get(f"/?q={WEBAPP_TEST_STAR_1}").get_data(as_text=True)
    assert total.format(0) in client.get(f"/?q={WEBAPP_TEST_STAR_2}&dr=dr3").get_data(as_text=True)
    # The star's own total, not the advanced-search-filtered count.
    filtered = client.get(f"/?q={WEBAPP_TEST_STAR_1}&adv_source={WEBAPP_TEST_ARCHIVE_CODE_B}").get_data(as_text=True)
    assert "Showing 1 of 3 observations" in filtered
    assert total.format(3) in filtered
    # resolve_only never queries holdings, so it has no total to show.
    assert "Total spectra" not in client.get(f"/?q={WEBAPP_TEST_STAR_1}&resolve_only=1").get_data(as_text=True)


def test_search_csv_export_contains_holding_rows(client):
    resp = client.get("/?q=TEST+STAR+ONE&format=csv")
    assert resp.status_code == 200
    assert resp.mimetype == "text/csv"
    body = resp.get_data(as_text=True)
    assert "test-obs-1" not in body  # archive_obs_id isn't one of the exported CSV columns
    assert "TESTSPEC" in body
    assert body.count("\n") >= 3  # header + 2 holding rows (+ trailing newline)


def test_search_blank_query_shows_blank_form(client):
    resp = client.get("/")
    assert resp.status_code == 200


def _webapp_test_holding_id(webapp_module):
    cur = webapp_module.get_cursor()
    cur.execute("SELECT id FROM spectroscopy_holdings WHERE archive_obs_id = 'test-obs-1'")
    return cur.fetchone()[0]


def test_spectrum_page_for_unimplemented_archive_shows_not_implemented_error(client, webapp_module):
    # 'webapp_test' isn't in SUPPORTED_ARCHIVES, so _resolve_spectrum takes
    # its "not implemented" branch -- exercises the page without a real
    # archive file fetch.
    holding_id = _webapp_test_holding_id(webapp_module)
    resp = client.get(f"/spectrum/{holding_id}")
    assert resp.status_code == 200
    # Jinja auto-escapes the apostrophe as &#39; in the rendered HTML.
    assert "Spectrum display isn&#39;t implemented for Webapp Test Archive yet." in resp.get_data(as_text=True)


def _fake_spectrum_result(continuum_normalized):
    return {
        "wavelength_unit": "Å", "flux_unit": "arbitrary", "flux_unit_family": "arbitrary",
        "flux_scale_factor": 2.0, "continuum_normalized": continuum_normalized,
        "segments": [{"label": "x", "wavelength": [1.0, 2.0], "flux": [1.0, 1.0], "uncertainty": None}],
    }


def test_spectrum_page_says_so_when_requested_continuum_fit_failed(client, webapp_module, monkeypatch):
    """A failed fit used to fall back to the median wording with no mention
    that the continuum fit (which the user had asked for) hadn't applied."""
    holding_id = _webapp_test_holding_id(webapp_module)
    monkeypatch.setattr(
        webapp_module, "_resolve_spectrum", lambda holding: {"ok": True, "result": _fake_spectrum_result(False)}
    )
    body = client.get(f"/spectrum/{holding_id}?continuum=1").get_data(as_text=True)
    assert "continuum fit was requested but failed for this spectrum" in body
    # ...and without the request, the plain median wording stays as before
    plain = client.get(f"/spectrum/{holding_id}").get_data(as_text=True)
    assert "requested but failed" not in plain
    assert "Show continuum-normalized flux" in plain


def test_spectrum_data_json_for_unimplemented_archive(client, webapp_module):
    holding_id = _webapp_test_holding_id(webapp_module)
    resp = client.get(f"/spectrum/{holding_id}/data")
    assert resp.status_code == 200
    assert resp.get_json() == {
        "ok": False,
        "error": "Spectrum display isn't implemented for Webapp Test Archive yet.",
    }


def test_spectrum_page_404s_for_unknown_holding_id(client):
    resp = client.get("/spectrum/999999999")
    assert resp.status_code == 404


def test_stats_redirects_to_leaderboard(client):
    resp = client.get("/stats")
    assert resp.status_code == 302
    assert resp.headers["Location"] == "/leaderboard"


def test_citation_page_renders(client):
    resp = client.get("/citation")
    assert resp.status_code == 200
    assert "10.5281/zenodo.22698835" in resp.get_data(as_text=True)


@pytest.mark.parametrize("path", ["/citation", "/info", "/status"])
def test_job_hunt_note_links_to_homepage(client, path):
    # The note lives in the shared FOOTER_HTML; the subpath link rewriter
    # must leave the absolute https:// URL untouched.
    body = client.get(path, headers={"X-Forwarded-Prefix": "/spectra"}).get_data(as_text=True)
    assert "I'm on the job hunt! See more of my work here:" in body
    assert 'href="https://zachway.github.io"' in body


def test_search_page_shows_bulk_download_size(client, webapp_module, monkeypatch):
    monkeypatch.setattr(webapp_module, "_data_size_cache", {"at": 0.0, "label": None})
    body = client.get("/").get_data(as_text=True)
    assert "Please don't hammer this page with AI queries." in body
    assert 'href="https://astro.gsu.edu/~way/spectra_data/"' in body
    assert re.search(r"\(totaling \d+\.\d GB\)", body)


def test_bulk_download_size_omitted_without_local_dir(client, webapp_module, monkeypatch):
    monkeypatch.setattr(webapp_module, "_data_size_cache", {"at": 0.0, "label": None})
    monkeypatch.delenv("SPECTRA_DATA_DIR")
    body = client.get("/").get_data(as_text=True)
    assert "All of the data can be downloaded <a" in body
    assert "totaling" not in body


def test_status_page_lists_test_archive_with_correct_total(client):
    resp = client.get("/status")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "Webapp Test Archive" in body
    # Both holdings are match_status='matched'/match_method='manual', which
    # ARCHIVE_STATUS_CATEGORIES has no dedicated column for -- they only
    # count toward the row total, not any of the named category columns.
    idx = body.index("Webapp Test Archive")
    row = body[idx:idx + 400]
    assert "2</td>" in row  # Total column


def test_instruments_page_lists_test_instrument(client):
    resp = client.get("/instruments")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "Webapp Test Archive" in body
    assert "TESTSPEC" in body


def test_instrument_holdings_csv_streams_rows_for_archive(client):
    resp = client.get("/instrument_holdings.csv?archive_code=webapp_test")
    assert resp.status_code == 200
    assert resp.mimetype == "text/csv"
    body = resp.get_data(as_text=True)
    assert "test-obs-1" in body and "test-obs-2" in body
    assert body.count("\n") == 3  # header + 2 rows (+ trailing newline)


def test_instrument_holdings_csv_404s_for_unknown_archive(client):
    resp = client.get("/instrument_holdings.csv?archive_code=does_not_exist")
    assert resp.status_code == 404


def test_instrument_holdings_csv_400s_with_no_archive_code(client):
    resp = client.get("/instrument_holdings.csv")
    assert resp.status_code == 400


def test_batch_search_by_source_id_reports_tracked_and_untracked(client):
    resp = client.post("/batch", data={
        "names": f"{WEBAPP_TEST_STAR_1}\n{WEBAPP_TEST_STAR_2}\n999999999999999999\n",
    })
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "3 entries looked up." in body
    # star1 has 2 holdings, star2 has 0, and the bogus id was never tracked --
    # all three distinct outcomes appear on one page.
    assert "tracked" in body
    assert "not tracked" in body


@pytest.mark.parametrize("header", ["source_id", "Gaia Source ID", '"source_id"', "﻿source_id", "name"])
def test_batch_search_skips_column_header_row(client, monkeypatch, webapp_module, header):
    # Issue #225: a CSV's header row was looked up as if it were a star name.
    # SIMBAD must never be asked about it.
    def fail_if_called(names):
        raise AssertionError(f"header row sent to SIMBAD: {names}")
    monkeypatch.setattr(webapp_module,"resolve_stellar_gaia_ids_batch", fail_if_called)

    resp = client.post("/batch", data={"names": f"{header}\n{WEBAPP_TEST_STAR_1}\n{WEBAPP_TEST_STAR_2}\n"})
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "2 entries looked up." in body
    assert "looked like a column header and was skipped" in body
    assert "not resolved via SIMBAD" not in body


def test_batch_search_names_skipped_when_simbad_is_down(client, monkeypatch, webapp_module):
    # resolve_stellar_gaia_ids_batch swallows per-chunk failures, so the
    # outage has to be caught before it's called, not from an exception.
    def fail_if_called(names):
        raise AssertionError("batch resolver called while SIMBAD is down")
    monkeypatch.setattr(webapp_module, "_simbad_available", lambda: False)
    monkeypatch.setattr(webapp_module, "resolve_stellar_gaia_ids_batch", fail_if_called)
    resp = client.post("/batch", data={"names": f"Vega\n{WEBAPP_TEST_STAR_1}\n"})
    assert resp.status_code == 200
    assert "SIMBAD is currently unavailable" in resp.get_data(as_text=True)


@pytest.mark.parametrize("server, cap", [
    ("simbad.cds.unistra.fr", 2000), ("simbad.harvard.edu", 200), ("simbad.idia.ac.za", 40), (None, 2000),
])
def test_batch_name_cap_follows_the_server_in_use(monkeypatch, webapp_module, server, cap):
    monkeypatch.setattr(webapp_module.simbad_servers, "first_available", lambda: server)
    assert webapp_module._simbad_name_lookup_cap() == cap


def test_batch_search_caps_names_lower_while_only_the_mirror_is_up(client, monkeypatch, webapp_module):
    # One-by-one lookups on the mirror are ~7 names/s; the normal cap would
    # run far past the proxy timeout.
    asked = []

    def fake_resolve(names):
        asked.extend(names)
        return {}
    monkeypatch.setattr(webapp_module, "_simbad_name_lookup_cap", lambda: 3)
    monkeypatch.setattr(webapp_module, "resolve_stellar_gaia_ids_batch", fake_resolve)
    resp = client.post("/batch", data={"names": "Vega\nAltair\nDeneb\nSirius\nRigel\n"})
    assert resp.status_code == 200
    assert asked == ["Vega", "Altair", "Deneb"]
    body = resp.get_data(as_text=True)
    assert "2 additional name(s) beyond the 3 cap were skipped entirely." in body
    assert "slower mirror" in body


def test_batch_search_header_row_from_uploaded_file(client, monkeypatch, webapp_module):
    monkeypatch.setattr(webapp_module,"resolve_stellar_gaia_ids_batch", lambda names: {})
    resp = client.post("/batch", data={
        "file": (io.BytesIO(f"﻿source_id\r\n{WEBAPP_TEST_STAR_1}\r\n".encode("utf-8")), "ids.csv"),
    }, content_type="multipart/form-data")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "1 entries looked up." in body
    assert "not resolved via SIMBAD" not in body


def test_batch_search_keeps_real_names_and_later_header_like_lines(client, monkeypatch, webapp_module):
    # Only a recognised label on the *first* line is dropped: a real star
    # name up top, or a header-like word further down, is still looked up.
    asked = []

    def fake_resolve(names):
        asked.extend(names)
        return {}
    monkeypatch.setattr(webapp_module,"resolve_stellar_gaia_ids_batch", fake_resolve)

    resp = client.post("/batch", data={"names": "Vega\nsource_id\n"})
    assert resp.status_code == 200
    assert asked == ["Vega", "source_id"]
    assert "looked like a column header" not in resp.get_data(as_text=True)


def test_batch_search_with_only_a_header_row_shows_error(client):
    resp = client.post("/batch", data={"names": "source_id\n"})
    assert resp.status_code == 200
    assert "No names or source_ids found in the upload." in resp.get_data(as_text=True)


def test_batch_search_csv_export(client):
    resp = client.post("/batch", data={
        "names": f"{WEBAPP_TEST_STAR_1}\n",
        "format": "csv",
    })
    assert resp.status_code == 200
    assert resp.mimetype == "text/csv"
    body = resp.get_data(as_text=True)
    assert "TESTSPEC" in body
    assert body.count("\n") >= 3  # header + 2 holding rows for star1


def _csv_data_rows(body):
    return [line for line in body.strip().splitlines()[1:] if line]


def test_batch_search_filters_by_one_picked_archive(client):
    # star1 has 2 TESTSPEC holdings in WEBAPP_TEST_ARCHIVE_CODE and 1
    # OTHERSPEC holding in WEBAPP_TEST_ARCHIVE_CODE_B -- only the latter passes.
    resp = client.post("/batch", data={
        "names": f"{WEBAPP_TEST_STAR_1}\n",
        "adv_source": WEBAPP_TEST_ARCHIVE_CODE_B,
        "format": "csv",
    })
    rows = _csv_data_rows(resp.get_data(as_text=True))
    assert len(rows) == 1
    assert "OTHERSPEC" in rows[0]


def test_batch_search_matches_any_of_several_picks(client):
    # An archive-level pick and an instrument-level pick from a different
    # archive: holdings from either count.
    resp = client.post("/batch", data={
        "names": f"{WEBAPP_TEST_STAR_1}\n",
        "adv_source": [f"{WEBAPP_TEST_ARCHIVE_CODE}::TESTSPEC", WEBAPP_TEST_ARCHIVE_CODE_B],
        "format": "csv",
    })
    assert len(_csv_data_rows(resp.get_data(as_text=True))) == 3


def test_batch_search_instrument_pick_is_scoped_to_its_archive(client):
    resp = client.post("/batch", data={
        "names": f"{WEBAPP_TEST_STAR_1}\n",
        "adv_source": f"{WEBAPP_TEST_ARCHIVE_CODE}::TESTSPEC",
    })
    body = resp.get_data(as_text=True)
    assert "Webapp Test Archive — TESTSPEC" in body
    results_table = body.split("<table>", 1)[1].split("</table>", 1)[0]
    assert "OTHERSPEC" not in results_table


def test_batch_search_ignores_unknown_picks(client):
    resp = client.post("/batch", data={
        "names": f"{WEBAPP_TEST_STAR_1}\n",
        "adv_source": "no_such_archive::NOPE",
    })
    body = resp.get_data(as_text=True)
    assert "Matched holdings" not in body  # no valid filter, so no filtered column


def test_batch_results_offer_csv_download_above_table(client):
    resp = client.post("/batch", data={
        "names": f"{WEBAPP_TEST_STAR_1}\n{WEBAPP_TEST_STAR_2}\n",
        "adv_source": WEBAPP_TEST_ARCHIVE_CODE_B,
        "adv_reduction": "reduced",
    })
    body = resp.get_data(as_text=True)
    download = body.index('class="batch-download"')
    assert download < body.index("<th>Query</th>")
    form = body[download:body.index("</form>", download)]
    assert f"{WEBAPP_TEST_STAR_1}\n{WEBAPP_TEST_STAR_2}</textarea>" in form
    assert f'name="adv_source" value="{WEBAPP_TEST_ARCHIVE_CODE_B}"' in form
    assert 'name="adv_reduction" value="reduced"' in form
    assert 'name="format" value="csv"' in form


def test_advanced_panel_lists_picks_and_renders_on_batch_tab(client):
    resp = client.post("/batch", data={
        "names": f"{WEBAPP_TEST_STAR_1}\n",
        "adv_source": f"{WEBAPP_TEST_ARCHIVE_CODE}::TESTSPEC",
    })
    body = resp.get_data(as_text=True)
    # Rendered inside the batch tab's slot, with the pick kept in the list.
    batch_tab = body[body.index('id="tab-batch"'):body.index('id="tab-instrument"')]
    assert 'id="advanced-search"' in batch_tab
    assert f'name="adv_source" value="{WEBAPP_TEST_ARCHIVE_CODE}::TESTSPEC" form="star-form"' in batch_tab
    assert body.count('id="advanced-search"') == 1


def test_star_search_page_offers_archive_and_instrument_picks(client):
    body = client.get("/").get_data(as_text=True)
    assert f'<option value="{WEBAPP_TEST_ARCHIVE_CODE}">' in body
    assert f'<option value="{WEBAPP_TEST_ARCHIVE_CODE}::TESTSPEC">' in body


def test_star_search_csv_link_carries_every_pick(client):
    resp = client.get(
        f"/?q={WEBAPP_TEST_STAR_1}&adv_source={WEBAPP_TEST_ARCHIVE_CODE}::TESTSPEC&adv_source={WEBAPP_TEST_ARCHIVE_CODE_B}"
    )
    body = resp.get_data(as_text=True)
    assert "Showing 3 of 3 observations" in body
    assert (f"adv_source={WEBAPP_TEST_ARCHIVE_CODE}%3A%3ATESTSPEC&amp;adv_source={WEBAPP_TEST_ARCHIVE_CODE_B}"
            in body)


def test_batch_search_with_no_input_shows_error(client):
    resp = client.post("/batch", data={"names": ""})
    assert resp.status_code == 200
    assert "No names or source_ids found in the upload." in resp.get_data(as_text=True)


def test_overlap_search_archive_vs_archive_lists_only_shared_star(client):
    resp = client.get("/overlap?s=webapp_test&s=webapp_test_b")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "<strong>1</strong> star with matched holdings in" in body
    assert "both <strong>Webapp Test Archive</strong> and <strong>Webapp Test Archive B</strong>" in body
    assert "TEST STAR ONE" in body
    assert "TEST STAR THREE" not in body  # only in archive B
    # star1: 2 observations in A, 1 in B
    assert "<td>2</td><td>1</td>" in body


def test_overlap_search_old_two_side_links_still_work(client):
    body = client.get("/overlap?a=webapp_test&b=webapp_test_b").get_data(as_text=True)
    assert "<strong>1</strong> star with matched holdings in" in body
    assert "TEST STAR ONE" in body


def test_overlap_search_instrument_vs_archive(client):
    resp = client.get("/overlap?s=webapp_test%3A%3ATESTSPEC&s=webapp_test_b")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "Webapp Test Archive — TESTSPEC" in body
    assert "TEST STAR ONE" in body


def test_overlap_search_selects_stay_selected_and_tab_active(client):
    body = client.get("/overlap?s=webapp_test&s=webapp_test_b%3A%3AOTHERSPEC").get_data(as_text=True)
    assert '<option value="webapp_test" selected>' in body
    assert '<option value="webapp_test_b::OTHERSPEC" selected>' in body
    assert '<div id="tab-overlap" class="search-tab-panel">' in body  # not hidden
    assert '<details id="overlap-advanced">' in body  # plain two-way search leaves Advanced closed


def test_overlap_search_rejects_duplicate_unknown_and_single_values(client):
    body = client.get("/overlap?s=webapp_test&s=webapp_test").get_data(as_text=True)
    assert "Each archive or instrument can only be picked once." in body
    body = client.get("/overlap?s=webapp_test&s=not_an_archive").get_data(as_text=True)
    assert "Unknown archive or instrument" in body
    body = client.get("/overlap?s=webapp_test&s=").get_data(as_text=True)
    assert "Pick at least two archives or instruments." in body


def test_overlap_search_three_way_all_requires_every_side(client):
    body = client.get(
        "/overlap?s=webapp_test&s=webapp_test_b&s=webapp_test_c&match=all"
    ).get_data(as_text=True)
    assert "<strong>0</strong> stars with matched holdings in" in body
    assert "all of:" in body
    assert '<details id="overlap-advanced" open>' in body  # 3 sides re-opens Advanced
    assert "TEST STAR ONE" not in body and "TEST STAR THREE" not in body


def test_overlap_search_three_way_pairs_finds_any_matching_pair(client):
    body = client.get(
        "/overlap?s=webapp_test&s=webapp_test_b&s=webapp_test_c&match=pairs"
    ).get_data(as_text=True)
    assert "<strong>2</strong> stars with matched holdings in" in body
    assert "at least two of:" in body
    assert "TEST STAR ONE" in body and "TEST STAR THREE" in body
    assert "<td>2 of 3</td>" in body
    assert '<input type="radio" name="match" value="pairs" checked>' in body
    # star1 (A=2, B=1, C=0) sorts ahead of star3 (A=0, B=1, C=1) on combined count
    assert body.index("TEST STAR ONE") < body.index("TEST STAR THREE")
    assert "<td>2</td><td>1</td><td>—</td>" in body


def test_overlap_search_page_past_the_end(client):
    body = client.get("/overlap?s=webapp_test&s=webapp_test_b&page=5").get_data(as_text=True)
    assert "No results on this page." in body
    assert 'href="/overlap?s=webapp_test&amp;s=webapp_test_b&amp;match=all"' in body


def test_overlap_search_csv_export(client):
    resp = client.get("/overlap?s=webapp_test&s=webapp_test_b&format=csv")
    assert resp.status_code == 200
    assert resp.mimetype == "text/csv"
    lines = resp.get_data(as_text=True).strip().splitlines()
    assert lines[0] == (
        "star_id,gaia_source_id,bsc_hr_number,known_as,ra,dec,phot_g_mean_mag,n_sides_matched,"
        "n_obs_webapp_test,n_obs_webapp_test_b"
    )
    assert len(lines) == 2
    assert f",{WEBAPP_TEST_STAR_1}," in lines[1]
    assert lines[1].endswith(",2,2,1")


def test_overlap_search_csv_export_three_way_pairs(client):
    resp = client.get("/overlap?s=webapp_test&s=webapp_test_b&s=webapp_test_c&match=pairs&format=csv")
    lines = resp.get_data(as_text=True).strip().splitlines()
    assert lines[0].endswith(",n_obs_webapp_test,n_obs_webapp_test_b,n_obs_webapp_test_c")
    assert len(lines) == 3
    assert lines[1].endswith(",2,2,1,0") and lines[2].endswith(",2,0,1,1")


def test_archive_data_releases_match_sync_modules(webapp_module):
    # Drift guard: each /status release label must still appear in the sync
    # module it describes, so bumping a module to a new release without
    # updating ARCHIVE_DATA_RELEASES fails here instead of mislabeling live.
    import pathlib
    import re
    archives_dir = pathlib.Path(__file__).resolve().parent.parent / "sync" / "archives"
    for code, release in webapp_module.ARCHIVE_DATA_RELEASES.items():
        src = (archives_dir / f"{code}.py").read_text()
        assert re.search(rf"\b{release}\b", src, re.IGNORECASE), (code, release)


def test_star_page_and_csv_show_program_id(client):
    body = client.get("/?q=TEST+STAR+ONE").get_data(as_text=True)
    assert ">Program</th>" in body
    assert "<td>TEST-PROG-0001</td>" in body
    csv_body = client.get("/?q=TEST+STAR+ONE&format=csv").get_data(as_text=True)
    assert "program_id" in csv_body.splitlines()[0]
    assert "TEST-PROG-0001" in csv_body


def test_batch_csv_export_includes_program_id(client):
    resp = client.post("/batch", data={"names": str(WEBAPP_TEST_STAR_1), "format": "csv"})
    body = resp.get_data(as_text=True)
    assert "program_id" in body.splitlines()[0]
    assert "TEST-PROG-0001" in body


def test_unmatched_radial_search_shows_program_id(client):
    query = "/?ra=10.68458&dec=41.26906&radius=1&search_unmatched=1"
    assert "<td>TEST-PROG-0001</td>" in client.get(query).get_data(as_text=True)
    csv_body = client.get(query + "&format=csv").get_data(as_text=True)
    assert "program_id" in csv_body.splitlines()[0]
    assert "TEST-PROG-0001" in csv_body


def test_unmatched_radial_search_shows_date_and_reduction_status(client):
    query = "/?ra=10.68458&dec=41.26906&radius=1&search_unmatched=1"
    body = client.get(query).get_data(as_text=True)
    assert "<th>Date</th><th>Match status</th><th>Reduction</th>" in body
    row = next(r for r in body.split("<tr>") if "<td>TEST-PROG-0001</td>" in r)
    cells = re.findall(r"<td[^>]*>(.*?)</td>", row)
    assert cells[5:8] == ["2024-01-01", "matched", "reduced"]
    header = client.get(query + "&format=csv").get_data(as_text=True).splitlines()[0]
    assert "obs_date" in header and "reduction_status" in header


def test_advanced_panel_explains_how_min_max_ranges_match(client):
    for resp in (client.get("/"), client.post("/batch", data={"names": str(WEBAPP_TEST_STAR_1)})):
        body = resp.get_data(as_text=True)
        assert "hover/click for details" in body
        assert "published range overlaps yours at all, endpoints included" in body


def test_cmd_page_defaults_to_all_stars_preset(client):
    resp = client.get("/cmd")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "All stars with matched spectra:" in body
    assert "TEST STAR ONE" in body
    assert "GSP-Phot" in body
    # Unknown preset/view values fall back rather than erroring.
    assert "All stars with matched spectra:" in client.get("/cmd?preset=nope&view=nope").get_data(as_text=True)


def test_cmd_archive_preset_counts_stars_with_and_without_photometry(client):
    # star1 (full photometry) and star3 (no BP/RP, no GSP-Phot) are both in
    # archive B -- both counted, only star1 placeable.
    body = client.get(f"/cmd?preset=archive:{WEBAPP_TEST_ARCHIVE_CODE_B}").get_data(as_text=True)
    assert "Webapp Test Archive B:" in body
    assert "2 stars with matched spectra" in body
    assert "1 plottable" in body
    assert 'const labels = ["TEST STAR ONE"]' in body


def test_cmd_picker_is_archive_then_instrument(client):
    archive_key = f"archive:{WEBAPP_TEST_ARCHIVE_CODE}"
    inst_key = f"inst:{WEBAPP_TEST_ARCHIVE_CODE}::TESTSPEC"

    # No archive chosen: archives are listed, instruments are not, and the
    # instrument row is hidden.
    body = client.get("/cmd").get_data(as_text=True)
    assert f'<option value="{archive_key}">Webapp Test Archive</option>' in body
    assert f'<option value="{inst_key}"' not in body
    assert '<label id="cmd-inst-row" hidden>' in body

    # Archive chosen: its instruments are offered, none selected.
    body = client.get(f"/cmd?preset={archive_key}").get_data(as_text=True)
    assert "Webapp Test Archive:" in body
    assert f'<option value="{archive_key}" selected>' in body
    assert f'<option value="{inst_key}">TESTSPEC</option>' in body
    assert '<label id="cmd-inst-row">' in body

    # Archive plus one of its instruments narrows to that instrument; the
    # first dropdown still shows the archive.
    for url in (f"/cmd?preset={archive_key}&inst={inst_key}", f"/cmd?preset={inst_key}"):
        body = client.get(url).get_data(as_text=True)
        assert f'<option value="{archive_key}" selected>' in body, url
        assert f'<option value="{inst_key}" selected>TESTSPEC</option>' in body, url
        assert "preset=inst%3A" in body, url  # the CSV link is for the instrument

    # An instrument left over from a different archive is ignored.
    body = client.get(f"/cmd?preset=archive:{WEBAPP_TEST_ARCHIVE_CODE_B}&inst={inst_key}").get_data(as_text=True)
    assert "Webapp Test Archive B:" in body
    assert f'<option value="{inst_key}" selected>' not in body


def test_cmd_instrument_and_resolution_class_presets(client, webapp_module):
    presets = webapp_module._cmd_presets()
    # TESTSPEC is R ~ 80,000 at 400-700 nm for the export (see conftest).
    assert f"inst:{WEBAPP_TEST_ARCHIVE_CODE}::TESTSPEC" in presets
    for key in ("class:high:any", "class:veryhigh:any", "class:veryhigh:optical", "class:any:optical"):
        assert presets[key]["n_stars"] == 1, key
    for key in ("class:low:any", "class:medium:any", "class:any:infrared", "class:veryhigh:infrared"):
        assert key not in presets, key
    body = client.get("/cmd?preset=class:veryhigh:optical").get_data(as_text=True)
    assert "Very high resolution (R ≥ 70,000), optical (380–1,000 nm):" in body
    assert "1 star with matched spectra" in body


def test_cmd_teff_logg_view_and_parameter_filters(client):
    body = client.get("/cmd?view=kiel").get_data(as_text=True)
    assert "const teff = [5200.0]" in body
    body = client.get("/cmd?view=kiel&teff_min=5000&teff_max=5500&logg_min=4").get_data(as_text=True)
    assert "1 match your filters" in body
    assert "const teff = [5200.0]" in body
    body = client.get("/cmd?teff_min=6000").get_data(as_text=True)
    assert "0 match your filters" in body
    assert '<div id="cmd-plot">' not in body


def test_cmd_page_works_against_snapshot_without_preset_tables(spectra_data_dir, tmp_path):
    # A snapshot exported before cmd_presets/cmd_preset_stars existed must
    # not stop the app from starting (webapp.app._make_connection's
    # fallback). Own process: webapp.app opens its data source at import.
    import os
    import shutil
    import subprocess
    import sys
    for name in os.listdir(spectra_data_dir):
        if name not in ("cmd_presets.parquet", "cmd_preset_stars.parquet"):
            shutil.copy(os.path.join(spectra_data_dir, name), tmp_path / name)
    script = (
        "from webapp import app as m\n"
        "body = m.app.test_client().get('/cmd').get_data(as_text=True)\n"
        "assert 'Most-observed tracked stars:' in body, body[:2000]\n"
        "assert 'TEST STAR ONE' in body\n"
    )
    env = {**os.environ, "SPECTRA_DATA_DIR": str(tmp_path)}
    env.pop("SPECTRA_DATA_URL", None)
    # Bounded: this process doesn't get the client fixture's network stubs
    # (live SIMBAD server probing), and a stalled probe once hung the whole
    # suite here instead of failing (2026-12-02).
    result = subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True, timeout=300)
    assert result.returncode == 0, result.stderr[-3000:]


def test_cmd_csv_export_lists_stars_with_gaia_parameters(client):
    resp = client.get("/cmd?preset=all&format=csv")
    assert resp.mimetype == "text/csv"
    lines = resp.get_data(as_text=True).splitlines()
    assert lines[0] == (
        "gaia_source_id,gaia_dr4_source_id,known_as,phot_g_mean_mag,bp_rp,abs_g_mag,teff_gspphot,logg_gspphot,"
        "mh_gspphot,n_obs"
    )
    row = next(line for line in lines if line.startswith(str(WEBAPP_TEST_STAR_1)))
    assert row.split(",")[1] == str(WEBAPP_TEST_DR4_ID_OF_STAR_1)
    assert "5200.0" in row
    assert row.endswith(",3")  # 2 holdings in archive A + 1 in archive B
    assert len(client.get("/cmd?teff_min=6000&format=csv").get_data(as_text=True).splitlines()) == 1


def test_star_page_simbad_link_uses_the_server_that_is_up(client, monkeypatch, webapp_module):
    # During the Nov 2026 CDS incident, links to simbad.cds.unistra.fr landed
    # on a 404 page; they should follow the failover to a mirror.
    monkeypatch.setattr(webapp_module.simbad_servers, "first_available", lambda: "simbad.harvard.edu")
    page = client.get(f"/?q={WEBAPP_TEST_STAR_1}").get_data(as_text=True)
    assert f"https://simbad.harvard.edu/simbad/sim-id?Ident=Gaia+DR3+{WEBAPP_TEST_STAR_1}" in page
    assert "simbad.cds.unistra.fr" not in page


def test_simbad_link_falls_back_to_cds_when_nothing_answers(monkeypatch, webapp_module):
    monkeypatch.setattr(webapp_module.simbad_servers, "first_available", lambda: None)
    assert webapp_module._simbad_coord_url(1.5, -2.5) == (
        "https://simbad.cds.unistra.fr/simbad/sim-coo?Coord=1.5+-2.5&Radius=2&Radius.unit=arcmin"
    )


@pytest.mark.parametrize("ra_text, expected", [
    ("10.68458", 10.68458),          # bare number stays decimal degrees
    ("00:42:44.30", 10.684583),      # colon-separated hours
    ("00 42 44.30", 10.684583),      # space-separated hours
    ("0h42m44.3s", 10.684583),
    ("10d41m04.5s", 10.684583),      # an explicit unit wins over the hours default
])
def test_parse_coord_ra_forms(webapp_module, ra_text, expected):
    assert webapp_module._parse_coord(ra_text, is_ra=True) == pytest.approx(expected, abs=1e-5)


@pytest.mark.parametrize("dec_text, expected", [
    ("41.26906", 41.26906),
    ("+41:16:08.6", 41.269056),
    ("41 16 08.6", 41.269056),
    ("-00:30:00", -0.5),             # the sign survives a zero degrees field
    ("-0d30m", -0.5),
])
def test_parse_coord_dec_forms(webapp_module, dec_text, expected):
    assert webapp_module._parse_coord(dec_text, is_ra=False) == pytest.approx(expected, abs=1e-5)


@pytest.mark.parametrize("bad", ["", "abc", "12:xx:00"])
def test_parse_coord_rejects_garbage(webapp_module, bad):
    with pytest.raises(ValueError):
        webapp_module._parse_coord(bad, is_ra=True)


def test_sexagesimal_formatters(webapp_module):
    assert webapp_module._ra_hms(10.684583) == "00:42:44.30"
    assert webapp_module._ra_hms(-0.001) == webapp_module._ra_hms(359.999)
    assert webapp_module._dec_dms(41.269056) == "+41:16:08.6"
    assert webapp_module._dec_dms(-0.5) == "-00:30:00.0"
    assert webapp_module._ra_hms(None) == "" and webapp_module._dec_dms(None) == ""


def test_radial_search_accepts_sexagesimal(client):
    decimal = client.get("/?ra=10.68458&dec=41.26906&radius=1&mode=radius").get_data(as_text=True)
    sexa = client.get("/?ra=00%3A42%3A44.30&dec=%2B41%3A16%3A08.6&radius=1&mode=radius").get_data(as_text=True)
    assert "TEST STAR ONE" in decimal and "TEST STAR ONE" in sexa
    # The summary names the centre both ways; the CSV link carries the
    # sexagesimal text URL-encoded (a raw "+" would read back as a space).
    assert "(00:42:44.30, +41:16:08.6)" in sexa
    assert "ra=00%3A42%3A44.30&amp;dec=%2B41%3A16%3A08.6" in sexa
    csv_body = client.get("/?ra=00%3A42%3A44.30&dec=%2B41%3A16%3A08.6&radius=1&format=csv").get_data(as_text=True)
    assert "TEST STAR ONE" in csv_body or str(WEBAPP_TEST_STAR_1) in csv_body


def test_radial_search_table_carries_both_coordinate_formats(client):
    body = client.get("/?ra=10.68458&dec=41.26906&radius=1&mode=radius").get_data(as_text=True)
    assert 'class="c-deg">10.68458<' in body
    assert 'class="c-sex">00:42:44.30<' in body
    assert "setCoordFormat('sexagesimal')" in body


def test_radial_search_rejects_unparseable_coordinates(client):
    body = client.get("/?ra=nonsense&dec=41&radius=1&mode=radius").get_data(as_text=True)
    assert "RA and Dec must be decimal degrees or sexagesimal" in body


def test_star_page_shows_sexagesimal_position(client):
    body = client.get(f"/?q={WEBAPP_TEST_STAR_1}&dr=dr3").get_data(as_text=True)
    assert "(00:42:44.30, +41:16:08.6)" in body


def test_search_name_uses_sesame_when_simbad_is_down(client, monkeypatch, webapp_module):
    # 2026-12-21: every SIMBAD server was down but CfA's Sesame still
    # resolved names; the search should use it rather than give up.
    def fail_if_called(name, **kwargs):
        raise AssertionError("SIMBAD resolver called while SIMBAD is down")

    def via_sesame(name, **kwargs):
        assert kwargs.get("gaia_deadline_s") == webapp_module.GAIA_SEARCH_DEADLINE_S
        return WEBAPP_TEST_STAR_1
    monkeypatch.setattr(webapp_module, "_simbad_available", lambda: False)
    monkeypatch.setattr(webapp_module, "resolve_gaia_source_id", fail_if_called)
    monkeypatch.setattr(webapp_module, "resolve_gaia_source_id_via_sesame", via_sesame)
    body = client.get("/?q=SOME+UNTRACKED+NAME").get_data(as_text=True)
    assert "TESTSPEC" in body
    assert "SIMBAD is currently unavailable" not in body


def test_search_name_falls_back_to_sesame_when_simbad_fails_midway(client, monkeypatch, webapp_module):
    from pyvo.dal import DALServiceError

    def simbad_fails(name, **kwargs):
        raise DALServiceError("simbad unreachable")
    monkeypatch.setattr(webapp_module, "resolve_gaia_source_id", simbad_fails)
    monkeypatch.setattr(webapp_module, "resolve_gaia_source_id_via_sesame", lambda name, **kwargs: WEBAPP_TEST_STAR_1)
    assert "TESTSPEC" in client.get("/?q=SOME+UNTRACKED+NAME").get_data(as_text=True)


def test_search_name_unknown_to_simbad_is_not_retried_through_sesame(client, monkeypatch, webapp_module):
    def unknown(name, **kwargs):
        raise ValueError(f"could not resolve {name!r} via SIMBAD")
    monkeypatch.setattr(webapp_module, "resolve_gaia_source_id", unknown)
    monkeypatch.setattr(webapp_module, "resolve_gaia_source_id_via_sesame",
                        lambda name, **kwargs: pytest.fail("Sesame asked about a name SIMBAD said it doesn't know"))
    assert "could not resolve" in client.get("/?q=NOT+A+STAR").get_data(as_text=True)


def test_batch_search_uses_sesame_with_its_own_cap_when_simbad_is_down(client, monkeypatch, webapp_module):
    asked = []

    def via_sesame(names):
        asked.extend(names)
        return {}
    monkeypatch.setattr(webapp_module, "_simbad_available", lambda: False)
    monkeypatch.setattr(webapp_module, "SESAME_MAX_NAME_LOOKUPS", 2)
    monkeypatch.setattr(webapp_module, "resolve_stellar_gaia_ids_batch",
                        lambda names: pytest.fail("SIMBAD batch resolver called while SIMBAD is down"))
    monkeypatch.setattr(webapp_module, "resolve_stellar_gaia_ids_batch_via_sesame", via_sesame)
    resp = client.post("/batch", data={"names": "Vega\nAltair\nDeneb\n"})
    assert resp.status_code == 200
    assert asked == ["Vega", "Altair"]
    body = resp.get_data(as_text=True)
    assert "1 additional name(s) beyond the 2 cap were skipped entirely." in body
    assert "through CDS&#39;s Sesame service" in body
    assert "SIMBAD is currently unavailable" not in body


# --- Batch search by coordinates ---------------------------------------------

@pytest.mark.parametrize("line,expected", [
    ("10.5, -20.25", (10.5, -20.25)),
    ("10.5\t-20.25", (10.5, -20.25)),
    ("10.5 20.25", (10.5, 20.25)),
    ('"10.5","20.25"', (10.5, 20.25)),
    ("-10.5 20.25", (349.5, 20.25)),
    ("12:00:00 -05:30:00", (180.0, -5.5)),
    ("12h00m00s,-5d30m00s", (180.0, -5.5)),
    ("12 00 00 -05 30 00", (180.0, -5.5)),
    ("12 00 00 05 30 00", (180.0, 5.5)),
    ("12 00 00, 05 30 00", (180.0, 5.5)),
])
def test_parse_coord_pair(webapp_module, line, expected):
    assert webapp_module._parse_coord_pair(line) == pytest.approx(expected)


@pytest.mark.parametrize("line", ["10.5", "10.5,95", "nan nan", "1 2 3", "1,2,3", "Vega", "inf 5"])
def test_parse_coord_pair_rejects(webapp_module, line):
    with pytest.raises(ValueError):
        webapp_module._parse_coord_pair(line)


def test_batch_cone_match_agrees_with_brute_force(webapp_module):
    """The sky-cell join must not lose pairs at RA 0/360, cell edges or the poles."""
    import numpy as np
    from astropy.coordinates import SkyCoord

    rng = np.random.default_rng(1)
    radius = webapp_module.BATCH_COORD_MAX_RADIUS_ARCSEC / 3600.0
    ra, dec = [], []
    for ra0, dec0 in [(0, 0), (359.99, 45), (180, 89), (77, 89.95), (0, 90), (200, -89), (10, -90), (33, 88.95), (120.0, -60.0)]:
        dec.extend(np.clip(dec0 + rng.uniform(-0.15, 0.15, 150), -90, 90))
        ra.extend(ra0 + rng.uniform(-0.2, 0.2, 150) / max(np.cos(np.radians(dec0)), 1e-3))
    ra, dec = np.array(ra), np.array(dec)  # ra deliberately runs outside 0-360
    cur = webapp_module.get_cursor()
    cur.execute("CREATE TEMP TABLE pts AS SELECT unnest(?::BIGINT[]) AS id, unnest(?::DOUBLE[]) AS ra, unnest(?::DOUBLE[]) AS dec",
                [list(range(len(ra))), ra.tolist(), dec.tolist()])
    coords = [(i, float(ra[i] % 360), float(dec[i])) for i in range(0, len(ra), 5)]
    got = {(i, j) for i, j, _ in webapp_module._batch_cone_match(cur, "pts", "id", "ra", "dec", coords, radius)}
    sky = SkyCoord(ra, dec, unit="deg")
    want = {(i, int(j)) for i, _, _ in coords for j in np.flatnonzero(sky[i].separation(sky).deg <= radius)}
    assert len(want) > len(coords)
    assert got == want


def _coord_batch(client, names, **extra):
    resp = client.post("/batch", data={"kind": "coords", "names": names, **extra})
    assert resp.status_code == 200
    return resp.get_data(as_text=True)


def test_batch_coords_returns_stars_and_reports_every_line(client):
    body = _coord_batch(client, "ra,dec\n10.68458,41.26906\n00:42:44.30 +41:16:08.6\n150.0 -30.0\n5,5\njunk\n")
    assert body.count("TEST STAR ONE</a>") == 2
    assert "no star within radius" in body
    assert "not readable as coordinates" in body
    assert "column header and was skipped" in body
    assert "4 position(s) searched" in body and "3 star(s) found near 3 of them" in body
    assert 'name="kind" value="coords" checked' in body


def test_batch_coords_star_csv_has_one_row_per_holding(client):
    rows = _csv_data_rows(_coord_batch(client, "10.68458,41.26906\n5,5", format="csv"))
    assert sum("Webapp Test Archive" in r for r in rows) == 3
    assert any("no star within radius" in r for r in rows)


def test_batch_coords_star_filters(client):
    rows = _csv_data_rows(_coord_batch(client, "10.68458,41.26906", format="csv",
                                       adv_source=WEBAPP_TEST_ARCHIVE_CODE_B))
    assert len(rows) == 1 and "OTHERSPEC" in rows[0]


def test_batch_coords_unmatched_returns_records(client):
    body = _coord_batch(client, "10.68458,41.26906\n5,5", search_unmatched="1", radius="10")
    assert "https://example.invalid/obs/1" in body and "TEST-PROG-0001" in body
    assert "no record within radius" in body
    assert '<input type="hidden" name="search_unmatched" value="1">' in body
    rows = _csv_data_rows(_coord_batch(client, "10.68458,41.26906", search_unmatched="1", format="csv"))
    assert len(rows) == 2


def test_batch_coords_unmatched_applies_filters(client):
    body = _coord_batch(client, "10.68458,41.26906", search_unmatched="1", adv_source=WEBAPP_TEST_ARCHIVE_CODE_B)
    assert "no record within radius" in body


def test_batch_coords_radius_is_respected_and_validated(client):
    near = f"10.68458,{41.26906 + 20 / 3600}"
    assert "no star within radius" in _coord_batch(client, near)
    assert "TEST STAR ONE</a>" in _coord_batch(client, near, radius="21")
    for bad in ("abc", "-1", "nan"):
        assert "Radius must be a positive number" in _coord_batch(client, near, radius=bad)


def test_batch_coords_caps(client, monkeypatch, webapp_module):
    monkeypatch.setattr(webapp_module, "BATCH_MAX_COORDS", 2)
    body = _coord_batch(client, "5,5\n10.68458,41.26906\n150,-30\n")
    assert "1 line(s) beyond the 2 cap" in body
    monkeypatch.setattr(webapp_module, "BATCH_COORD_MAX_ROWS", 1)
    assert "matches more than 1 records" in _coord_batch(client, "10.68458,41.26906", search_unmatched="1")


def test_batch_coords_with_nothing_readable(client):
    assert "None of these lines" in _coord_batch(client, "4472832130942575872\n")
    assert "No coordinates found" in _coord_batch(client, "")
