"""irtf_library, lick_ids and elodie's reduction_status (2026-12-11)."""


import pytest
from astropy.table import Table

from sync.archives import elodie, irtf_library, lick_ids

# Real rows from http://astro.wsu.edu/worthey/html/sdr.html (2026-12-11),
# including an anchored standard star with several <dd> lines and a
# spectrum listed twice.
LICK_PAGE = """<html><body>
<dl>
<dt>              Coma A   3
<dd> <a href="sdrlinks/sdr560408.bin">560408</a>
<dt> HD 107214    Coma T  65
<dd> <a href="sdrlinks/sdr560420.bin">560420</a>
<dt>              Coma T 102       BD+27 2121
<dd> <a href="sdrlinks/sdr560423.bin">560423</a>
<dt> <a name="1461"></a>HD   1461    HR 0072
<dd> <a href="sdrlinks/sdr080430.bin">080430</a> <a href="sdrlinks/sdr370715.bin">370715</a>
<dd> <a href="sdrlinks/sdr230006.bin">230006</a>
<dd> <a href="sdrlinks/sdr080430.bin">080430</a>
<dt>              BD+ 43 0044 B  Gl 15
<dd> <a href="sdrlinks/sdr570001.bin">570001</a>
<dt>              SAO 099632     BD+20 2610
<dd> <a href="sdrlinks/sdr570002.bin">570002</a>
<dt>              Luyton 789-6   Gl 866
<dd> <a href="sdrlinks/sdr570003.bin">570003</a>
</dl></body></html>
"""


def test_lick_ids_parse_page():
    recs = lick_ids.parse_page(LICK_PAGE)
    by_id = {r.archive_obs_id: r.raw_target_name for r in recs}
    assert by_id == {
        "sdr560408": "Coma A 3",
        "sdr560420": "HD 107214",
        "sdr560423": "BD+27 2121",
        "sdr080430": "HD 1461",
        "sdr370715": "HD 1461",
        "sdr230006": "HD 1461",
        "sdr570001": "BD+43 44 B",
        "sdr570002": "SAO 99632",
        "sdr570003": "Gl 866",
    }
    assert len(recs) == len(by_id)  # the repeated sdr080430 is kept once
    r = recs[0]
    assert r.archive_url == "http://astro.wsu.edu/worthey/html/sdrlinks/sdr560408.bin"
    assert (r.instrument, r.reduction_status, r.ra, r.obs_date) == ("Lick/IDS", "reduced", None, None)


def test_lick_ids_fetch_is_one_shot():
    cursor = {"synced_at": "2026-12-11T00:00:00"}
    assert lick_ids.fetch(cursor) == ([], cursor)


SPECLIB = r"""|      Name|Other_Name|Spectral_Type|                                                 Spectra_fits|
|      char|      char|         char|                                                         char|
|          |          |             |                                                             |
|      null|      null|         null|                                                         null|
    HD 7927    &phi Cas         F0 Ia   <a href="spectra/spectrallibrary/F0Ia_HD7927.fits"> FITS </a>
    Jupiter       null          plnt  <a href="spectra/spectrallibrary/Jupiter.fits"> FITS </a>
"""

EXTLIB = r"""|       Name|  Miles_ID|           RA|           Dec|                                                    Reddened_fits|
|       char|      char|         char|          char|                                                             char|
|           |          |       'hms' |         'dms'|                                                                 |
|       null|      null|         null|          null|                                                             null|
   BD+130013      0010F 00:12:30.3109  +14:33:48.678   <a href="spectra/extspectrallibrary/Reddened/BD+130013.fits"> FITS </a>
    HD001461      0004  00:18:41.8670  -08:03:10.799   <a href="spectra/extspectrallibrary/Reddened/HD001461.fits"> FITS </a>
"""


def test_irtf_library_records(monkeypatch):
    tables = {"speclib.tbl": SPECLIB, "extspectrallibrary.tbl": EXTLIB}
    monkeypatch.setattr(irtf_library, "_read_table", lambda f: Table.read(tables[f], format="ascii.ipac"))
    recs, cursor = irtf_library.fetch({})
    assert cursor["collections_done"] == ["extended", "speclib"]
    assert [(r.archive_obs_id, r.raw_target_name, r.instrument) for r in recs] == [
        ("speclib:F0Ia_HD7927", "HD 7927", "IRTF Spectral Library"),
        ("extended:BD+130013", "BD+13 13", "Extended IRTF Library"),
        ("extended:HD001461", "HD 1461", "Extended IRTF Library"),
    ]  # Jupiter (plnt) dropped
    assert recs[0].archive_url == (
        "https://irsa.ipac.caltech.edu/data/IRTF_Extra/SpectralLibrary/spectra/spectrallibrary/F0Ia_HD7927.fits"
    )
    assert recs[0].ra is None
    assert recs[1].ra == pytest.approx(3.12630, abs=1e-4) and recs[1].dec == pytest.approx(14.56352, abs=1e-4)
    assert {r.reduction_status for r in recs} == {"reduced"}
    assert irtf_library.fetch(cursor) == ([], cursor)


@pytest.mark.parametrize(
    "raw, name",
    [
        ("HD001461", "HD 1461"),
        ("BD+130013", "BD+13 13"),
        ("BD-010306", "BD-01 306"),
        ("BD+002058A", "BD+00 2058A"),
        ("CD-2809374", "CD-28 9374"),
        ("G171-010", "G 171-10"),
        ("NGC288-77", "NGC288-77"),
    ],
)
def test_irtf_extended_names_unpadded(raw, name):
    assert irtf_library._unpad_extended_name(raw) == name


def test_elodie_rows_are_reduced(monkeypatch):
    row = list(" " * 72)
    for sl, text in [
        (elodie.OBJNAME_SLICE, "*BETA_CRB_-_HD137909"),
        (elodie.J2000_SLICE, "J152749.7+290620"),
        (elodie.DATASET_SLICE, "19970612"),
        (elodie.IMANUM_SLICE, "0014"),
        (elodie.IMATYP_SLICE, "OBJOd"),
    ]:
        row[sl.start:sl.start + len(text)] = text

    class _Resp:
        text = "".join(row) + "\n"

        def raise_for_status(self):
            pass

    monkeypatch.setattr(elodie.requests, "get", lambda *a, **k: _Resp())
    recs, _ = elodie.fetch({})
    assert len(recs) == 1 and recs[0].reduction_status == "reduced"
