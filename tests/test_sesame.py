import pytest
import requests

from ingest import add_star, sesame

CDS, CFA, IDIA = sesame.SESAME_URLS

# Trimmed from CfA's real answer for "Cl* NGC 188 DGV 1468" (2026-12-21),
# including its padded identifier spacing.
FOUND = """# Cl* NGC 188 DGV 1468	#Q301296
#=Sca=Simbad (CfA, via client/server):    1  4821ms
%@ @303867
%C.0 *
%J 11.08935611 +85.44167750 = 00 44 21.445  +85 26 30.04
%J.E [0.0136 0.0129 90] A 2020yCat.1350....0G
%I.0 Cl* NGC  188    DGV    1468
%I Gaia DR3 573968576057423360
%I HR 9999
#====Done (2026-Dec-21,16:18:37z)====
"""

NOT_FOUND = """# NotARealStar12345xyz	#Q301295
#! *** NNNothing found ***  (from cache)

#====Done (2026-Dec-21,16:18:37z)====
"""

CDS_404_PAGE = "<!DOCTYPE html><html><head><title>Page unavailable — CDS</title></head></html>"


class FakeResponse:
    def __init__(self, text, status=200):
        self.text = text
        self.status_code = status
        self.ok = status < 400


@pytest.fixture(autouse=True)
def fresh_state(monkeypatch):
    monkeypatch.setattr(sesame, "_state", {})


@pytest.fixture
def web(monkeypatch):
    """Per-instance canned answers: a FakeResponse or an exception to raise.
    Records the URLs asked."""
    answers = {}
    asked = []

    def fake_get(url, timeout):
        base, _, _ = url.partition("?")
        asked.append(url)
        answer = answers[base]
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(sesame.requests, "get", fake_get)
    fake_get.answers = answers
    fake_get.asked = asked
    return fake_get


def test_parse_found_answer():
    result = sesame.parse(FOUND)
    assert result.main_id == "Cl* NGC 188 DGV 1468"
    assert (result.ra, result.dec) == (11.08935611, 85.4416775)
    assert result.otype == "*"
    assert "Gaia DR3 573968576057423360" in result.ids
    assert result.ids[0] == "Cl* NGC 188 DGV 1468"


def test_parse_nothing_found_is_none():
    assert sesame.parse(NOT_FOUND) is None


def test_parse_rejects_an_html_error_page():
    with pytest.raises(sesame._BadResponse):
        sesame.parse(CDS_404_PAGE)


def test_parse_rejects_a_service_error():
    with pytest.raises(sesame._BadResponse):
        sesame.parse("# Vega\n#! Simbad: unreachable\n#====Done====\n")


def test_resolve_falls_through_cds_404_page_to_cfa(web):
    web.answers.update({CDS: FakeResponse(CDS_404_PAGE, 404), CFA: FakeResponse(FOUND), IDIA: FakeResponse(FOUND)})
    result = sesame.resolve("Cl* NGC 188 DGV 1468")
    assert result.main_id == "Cl* NGC 188 DGV 1468"
    assert not any(url.startswith(IDIA) for url in web.asked)
    assert web.asked[-1] == f"{CFA}?Cl%2A+NGC+188+DGV+1468"


def test_resolve_skips_timeouts_and_remembers_them(web):
    web.answers.update({CDS: requests.Timeout("slow"), CFA: requests.Timeout("slow"), IDIA: FakeResponse(FOUND)})
    assert sesame.resolve("x") is not None
    asked_before = len(web.asked)
    sesame.resolve("y")
    # The two dead instances are cached as down: only IDIA is asked again.
    assert [url.split("?")[0] for url in web.asked[asked_before:]] == [IDIA]


def test_resolve_raises_when_every_instance_is_down(web):
    web.answers.update({url: requests.ConnectionError("down") for url in sesame.SESAME_URLS})
    with pytest.raises(sesame.SesameUnavailable):
        sesame.resolve("Vega")


def test_unknown_name_is_none_not_a_failover(monkeypatch):
    # The probe (Vega) succeeds; the lookup itself says "Nothing found",
    # which is an answer, so no other instance is asked.
    calls = []

    def answer(url, timeout):
        calls.append(url)
        return FakeResponse(FOUND if url.endswith("?Vega") else NOT_FOUND)
    monkeypatch.setattr(sesame.requests, "get", answer)
    assert sesame.resolve("NotARealStar12345xyz") is None
    assert all(url.startswith(CDS) for url in calls)


def _result(**overrides):
    fields = {"main_id": "x", "ra": 10.0, "dec": 20.0, "otype": "*", "ids": []}
    fields.update(overrides)
    return sesame.SesameResult(**fields)


def test_gaia_resolver_via_sesame_uses_simbads_gaia_id(monkeypatch):
    monkeypatch.setattr(add_star.sesame, "resolve", lambda name: _result(ids=["x", "Gaia DR3 42"]))
    monkeypatch.setattr(add_star, "_launch_gaia_job", lambda *a, **k: pytest.fail("no cone search needed"))
    assert add_star.resolve_gaia_source_id_via_sesame("x") == 42


def test_gaia_resolver_via_sesame_falls_back_to_a_cone_search(monkeypatch):
    class Job:
        def get_results(self):
            return [{"source_id": 7}]
    seen = {}

    def fake_launch(query, deadline_s=None):
        seen["query"], seen["deadline"] = query, deadline_s
        return Job()
    monkeypatch.setattr(add_star.sesame, "resolve", lambda name: _result(ra=279.2347, dec=38.7837, ids=["* alf Lyr"]))
    monkeypatch.setattr(add_star, "_launch_gaia_job", fake_launch)
    assert add_star.resolve_gaia_source_id_via_sesame("Vega", gaia_deadline_s=30) == 7
    assert "279.2347" in seen["query"] and seen["deadline"] == 30


def test_gaia_resolver_via_sesame_unknown_name(monkeypatch):
    monkeypatch.setattr(add_star.sesame, "resolve", lambda name: None)
    with pytest.raises(ValueError, match="through Sesame"):
        add_star.resolve_gaia_source_id_via_sesame("nope")


def test_hr_resolver_via_sesame(monkeypatch):
    monkeypatch.setattr(add_star.sesame, "resolve", lambda name: _result(ids=["* alf Lyr", "HR 7001"]))
    assert add_star.resolve_bsc_hr_number_via_sesame("Vega") == 7001


def test_batch_via_sesame_keeps_only_stars_with_gaia_ids(monkeypatch):
    answers = {
        "star": _result(otype="PM*", ids=["Gaia DR3 1"]),
        "galaxy": _result(otype="G", ids=["Gaia DR3 2"]),
        "planetary nebula": _result(otype="PN", ids=["Gaia DR3 3"]),
        "no gaia": _result(otype="*", ids=["HD 1"]),
        "unknown": None,
    }
    monkeypatch.setattr(add_star.sesame, "any_available", lambda: True)
    monkeypatch.setattr(add_star.sesame, "resolve", lambda name: answers[name])
    assert add_star.resolve_stellar_gaia_ids_batch_via_sesame(list(answers)) == {"star": 1, "planetary nebula": 3}


def test_batch_via_sesame_respaces_squashed_variable_star_names(monkeypatch):
    monkeypatch.setattr(add_star.sesame, "any_available", lambda: True)
    monkeypatch.setattr(add_star.sesame, "resolve",
                        lambda name: _result(otype="CV*", ids=["Gaia DR3 7"]) if name == "DO Dra" else None)
    assert add_star.resolve_stellar_gaia_ids_batch_via_sesame(["DODra"]) == {"DODra": 7}


def test_batch_via_sesame_raises_when_sesame_is_down(monkeypatch):
    monkeypatch.setattr(add_star.sesame, "any_available", lambda: False)
    with pytest.raises(sesame.SesameUnavailable):
        add_star.resolve_stellar_gaia_ids_batch_via_sesame(["Vega"])
