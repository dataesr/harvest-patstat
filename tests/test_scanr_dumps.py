"""Reading the scanR persons dumps split into several .jsonl.gz files."""
import gzip
import json

from patstat import get_publi_from_oa as oa


def _write(path, persons):
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for p in persons:
            f.write(json.dumps(p) + "\n")


def test_idref_orcid_over_several_files(tmp_path):
    p0, p1 = str(tmp_path / "persons_denormalized_0.jsonl.gz"), str(tmp_path / "persons_denormalized_1.jsonl.gz")
    _write(p0, [{"externalIds": [{"type": "idref", "id": "001"}, {"type": "orcid", "id": "0000-0001"}]},
                {"externalIds": [{"type": "idref", "id": "002"}, {"type": "id_hal", "id": "h"}]}])
    _write(p1, [{"externalIds": [{"type": "orcid", "id": "0000-0003"}]},
                {"externalIds": [{"type": "idref", "id": "004"}, {"type": "orcid", "id": "0000-0004"}]},
                {"id": "no_ids"}])
    df, count = oa.scanr_idref_orcid([p0, p1])
    assert count == 5
    assert df.values.tolist() == [["idref001", "0000-0001"], ["idref004", "0000-0004"]]


def test_scanr_files_without_manifest(monkeypatch):
    class R:
        def __init__(self, code):
            self.status_code = code

        def raise_for_status(self):
            raise oa.requests.HTTPError("404")

    existing = {f"{oa.SCANR_DUMPS}persons_denormalized_{i}.jsonl.gz" for i in range(3)}
    monkeypatch.setattr(oa.requests, "get", lambda *a, **k: R(404))
    monkeypatch.setattr(oa.requests, "head", lambda url, **k: R(200 if url in existing else 404))
    assert oa.scanr_files("persons") == sorted(existing)
