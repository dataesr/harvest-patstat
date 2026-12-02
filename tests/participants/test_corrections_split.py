import pandas as pd

from patstat.participants.corrections import (CORRECTIONS_SHEET, EXCEL_CELL_LIMIT, load_corrections,
                                              split_corrections)


def _key(i):
    return f"FR{i:07d}A   _{i}_1_0"


def test_split_keeps_order_and_values():
    c = pd.DataFrame({"isin": ["|".join(_key(i) for i in range(5)), _key(9)],
                      "cols": ["name_corrected", "siren"], "vals": ["A", "123"], "comment": ["x", "y"]})
    d = split_corrections(c, max_keys=2)
    assert d["isin"].str.count(r"\|").add(1).tolist() == [2, 2, 1, 1]
    assert d["vals"].tolist() == ["A", "A", "A", "123"]
    assert d["comment"].tolist() == ["x", "x", "x", "y"]
    assert "|".join(d["isin"][:3]) == c["isin"][0]


def test_full_cell_warning(tmp_path, capsys):
    keys, n = [], 0
    while len("|".join(keys)) < EXCEL_CELL_LIMIT:
        keys.append(_key(n))
        n += 1
    isin = "|".join(keys)[:EXCEL_CELL_LIMIT]  # cell cut as Excel does
    f = tmp_path / "c.xlsx"
    pd.DataFrame({"isin": [isin, _key(1)], "cols": ["siren", "siren"], "vals": ["1", "2"]}).to_excel(
        f, sheet_name=CORRECTIONS_SHEET, index=False)
    load_corrections(str(f))
    output = capsys.readouterr().out
    assert "WARNING: 1 isin cells" in output and "c.xlsx row 2" in output
