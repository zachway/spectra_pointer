import pytest

from sync.archives import lamost, lamost_mrs


@pytest.mark.parametrize("module, path", [(lamost, "spectrum"), (lamost_mrs, "medspectrum")])
def test_fetch_reads_the_public_release(monkeypatch, module, path):
    asked = {}

    class Response:
        def raise_for_status(self):
            pass

        def json(self):
            # DR12 gives the Gaia id as text; it was a number up to DR11.
            return [{"obsid": 1188213190, "ra": 72.5, "dec": 65.9, "mjd": 60319, "gaia_source_id": "482419939396318208"}]

    def post(url, data, timeout):
        asked.update(url=url, sql=data["sql"])
        return Response()
    monkeypatch.setattr(module.requests, "post", post)
    records, cursor = module.fetch({"last_obsid": 1128116245})
    assert asked["url"] == "https://www.lamost.org/dr12/v2.0/sql/q" and "obsid > 1128116245" in asked["sql"]
    assert records[0].gaia_source_id == 482419939396318208
    assert str(records[0].obs_date) == "2024-01-10"
    assert records[0].archive_url == f"https://www.lamost.org/dr12/v2.0/{path}/fits/1188213190"
    assert cursor == {"last_obsid": 1188213190}
