import numpy as np
import pandas as pd

from patstat.participants.columns import P08_COLUMNS
from patstat.participants.harmonization import format_p08


def test_format_p08_harmonized_names_and_columns():
    df = pd.DataFrame({c: ["x", "y"] for c in P08_COLUMNS})
    df["name_corrected"] = ["Dupont J", "ACME"]
    df["name_corrige"] = ["Dupont J", "ACME"]
    df["name_harmonized"] = ["Dupont Jean", np.nan]
    df["cluster_id"] = [1, 2]
    s = format_p08(df)
    assert list(s.columns) == P08_COLUMNS
    assert s["name_corrected"].tolist() == ["Dupont Jean", "ACME"]
    assert s["name_corrige"].tolist() == ["Dupont Jean", "ACME"]
    assert "name_corrected" in df and df["name_corrected"][0] == "Dupont J"  # input unchanged
