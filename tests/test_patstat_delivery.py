"""Download of a PATSTAT delivery (zips checked by SHA-1) and check of the tables before p01 (tls_check)."""
import hashlib
import json
import os

import pytest

from patstat import api_access, collectePatstatCompleteBDDS as collect, tls_check


def _sha1(data: bytes) -> str:
    return hashlib.sha1(data).hexdigest().upper()


@pytest.fixture
def fake_download(monkeypatch):
    """api_access.download replaced: writes, at each call, the next content of the list given for the file"""
    calls = []
    served = {}

    def download(session, tokens, url, destination, expected_size=None, **kw):
        name = os.path.basename(destination)
        calls.append(name)
        contents = served[name]
        with open(destination, "wb") as f:
            f.write(contents.pop(0) if len(contents) > 1 else contents[0])
        return destination

    monkeypatch.setattr(collect.api_access, "download", download)
    return calls, served


def _item(name, data):
    return {"itemId": 1, "itemName": name, "fileChecksum": _sha1(data)}


def test_zip_of_another_edition_downloaded_again(tmp_path, fake_download):
    calls, served = fake_download
    served.update({"tls207_pers_appln_part01.zip": [b"spring"], "tls203_appln_abstr_part01.zip": [b"abstracts"]})
    items = [_item("tls207_pers_appln_part01.zip", b"spring"), _item("tls203_appln_abstr_part01.zip", b"abstracts")]
    # same names as the delivery: one zip left by another edition, one already downloaded for this one
    (tmp_path / "tls207_pers_appln_part01.zip").write_bytes(b"autumn")
    (tmp_path / "tls203_appln_abstr_part01.zip").write_bytes(b"abstracts")
    assert collect.download_write(3325, items, str(tmp_path)) == {}
    assert calls == ["tls207_pers_appln_part01.zip"]
    assert (tmp_path / "tls207_pers_appln_part01.zip").read_bytes() == b"spring"


def test_wrong_first_download_then_right_one(tmp_path, fake_download):
    # e.g. a .part of another edition resumed: the second download, from zero, is the right one
    calls, served = fake_download
    served["tls201_appln_part01.zip"] = [b"mixed", b"x"]
    assert collect.download_write(3325, [_item("tls201_appln_part01.zip", b"x")], str(tmp_path)) == {}
    assert calls == ["tls201_appln_part01.zip"] * 2


def test_announced_checksum_wrong_file_kept(tmp_path, fake_download, capsys):
    # the server always sends the same file, whose SHA-1 is not the announced one
    calls, served = fake_download
    served["tls902_ipc_nace2_part01.zip"] = [b"updated by the EPO"]
    mismatches = collect.download_write(3325, [_item("tls902_ipc_nace2_part01.zip", b"old")], str(tmp_path))
    assert calls == ["tls902_ipc_nace2_part01.zip"] * 2
    assert mismatches == {"tls902_ipc_nace2_part01.zip": {"announced": _sha1(b"old"),
                                                          "received": _sha1(b"updated by the EPO")}}
    assert (tmp_path / "tls902_ipc_nace2_part01.zip").read_bytes() == b"updated by the EPO"
    assert "announced checksum considered wrong" in capsys.readouterr().out


def test_downloads_always_different_refused(tmp_path, fake_download):
    calls, served = fake_download
    served["tls203_appln_abstr_part01.zip"] = [b"a", b"b", b"c", b"d"]
    with pytest.raises(api_access.DownloadError, match="after 3 downloads"):
        collect.download_checked("u", str(tmp_path / "tls203_appln_abstr_part01.zip"),
                                 _item("tls203_appln_abstr_part01.zip", b"x"), _sha1(b"x"))
    assert not (tmp_path / "tls203_appln_abstr_part01.zip").exists()


def test_without_checksum_readable_zip_kept(tmp_path, fake_download, monkeypatch):
    calls, served = fake_download
    (tmp_path / "tls902_part01.zip").write_bytes(b"old")
    monkeypatch.setattr(collect.api_access, "readable_zip", lambda p, full=False: True)
    collect.download_write(3325, [{"itemId": 1, "itemName": "tls902_part01.zip"}], str(tmp_path))
    assert calls == []


def test_write_delivery(tmp_path):
    items = [{"itemName": "tls203_appln_abstr_part01.zip", "fileChecksum": "A"},
             {"itemName": "tls203_appln_abstr_part02.zip", "fileChecksum": "B"},
             {"itemName": "tls207_pers_appln_part01.zip", "fileChecksum": "C"}]
    collect.write_delivery(3325, items, str(tmp_path), mismatches={"x.zip": {"announced": "A", "received": "B"}})
    d = json.loads((tmp_path / collect.DELIVERY_FILE).read_text())
    assert d["checksum_mismatches"] == {"x.zip": {"announced": "A", "received": "B"}}
    assert d["edition"] == "3325" and d["parts"] == {"tls203": 2, "tls207": 1}
    assert collect.DELIVERY_FILE == tls_check.DELIVERY_FILE and collect.EDITION_FILE == tls_check.EDITION_FILE


def _table(root, table, parts):
    """parts: list of lists of identifiers; one csv per part"""
    os.makedirs(root / table, exist_ok=True)
    for i, ids in enumerate(parts, 1):
        lines = ["appln_id,lg,text"] + [f'{x},"en","abstract {x}"' for x in ids]
        (root / table / f"{table}_part{i:02d}.csv").write_text("\n".join(lines) + "\n")


def _delivery(root, edition="3325", parts=None):
    (root / "patstat_edition_downloaded.txt").write_text(edition)
    (root / "patstat_delivery.json").write_text(json.dumps({"edition": "3325", "parts": parts or {}}))


def test_complete_tables(tmp_path):
    _table(tmp_path, "tls203", [[1, 5, 900_000], [900_002, 2_000_000], [2_000_003, 3_000_000]])
    _table(tmp_path, "tls207", [[1, 50]])
    _delivery(tmp_path, parts={"tls203": 3, "tls207": 1})
    assert tls_check.check_tables(str(tmp_path)) == []
    tls_check.require_complete_tables(str(tmp_path))


def test_missing_part_and_missing_last_part(tmp_path):
    # tls203: middle part missing (gap); tls207: last part missing (no gap, but one csv for two parts)
    _table(tmp_path, "tls203", [[1, 900_000], [5_000_000, 6_000_000]])
    _table(tmp_path, "tls207", [[1, 93_754_695]])
    _delivery(tmp_path, parts={"tls203": 3, "tls207": 2})
    problems = tls_check.check_tables(str(tmp_path))
    assert any("tls203: gap" in p for p in problems)
    assert "tls203: 2 csv files, 3 parts in the delivery" in problems
    assert "tls207: 1 csv files, 2 parts in the delivery" in problems
    with pytest.raises(tls_check.IncompleteTablesError, match="p01 not started"):
        tls_check.require_complete_tables(str(tmp_path))


def test_other_edition_and_no_delivery_file(tmp_path):
    _table(tmp_path, "tls207", [[1, 50]])
    _delivery(tmp_path, edition="3546", parts={"tls207": 1})
    assert any("edition 3325" in p and "3546" in p for p in tls_check.check_tables(str(tmp_path)))
    os.remove(tmp_path / "patstat_delivery.json")
    assert any("patstat_delivery.json missing" in p for p in tls_check.check_tables(str(tmp_path)))


def test_multiline_text_at_the_end_not_taken_as_identifier(tmp_path):
    os.makedirs(tmp_path / "tls203")
    (tmp_path / "tls203" / "tls203_part01.csv").write_text(
        'appln_id,lg,text\n10,"en","a"\n4000000,"en","claims:\n2, wherein the device\n"\n')
    (tmp_path / "tls203" / "tls203_part02.csv").write_text('appln_id,lg,text\n4000001,"en","b"\n')
    _delivery(tmp_path, parts={"tls203": 2})
    assert tls_check.check_tables(str(tmp_path)) == []


def test_skip_variable(tmp_path, monkeypatch):
    monkeypatch.setenv("PATSTAT_SKIP_TLS_CHECK", "1")
    tls_check.require_complete_tables(str(tmp_path))
