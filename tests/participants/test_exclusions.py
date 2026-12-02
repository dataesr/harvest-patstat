"""patent offices entered as applicants ("CIPO" in Canadian applications)"""
import pandas as pd

from patstat.participants.exclusions import exclude_offices


def _part(rows):
    df = pd.DataFrame(rows, columns=["key_appln_nr_person", "name_source"])
    df["key_appln_nr"] = df["key_appln_nr_person"].str.rsplit("_", n=3).str[0]
    return df


def test_office_removed_only_with_other_applicants():
    part = _part([
        ("CA1A   _9_1_0", "CIPO"),                         # office + real applicants: removed
        ("CA1A   _2_2_0", "ETABLISSEMENT FRANCAIS DU SANG"),
        ("CA1A   _3_0_1", "DUPONT, Jean"),
        ("CA2A   _9_1_0", "CIPO"),                         # sole applicant (inventor beside it): kept
        ("CA2A   _4_0_1", "MARTIN, Paul"),
        ("FR3A   _5_1_0", "CIPOLLA SAS"),                  # other name: kept
        ("FR3A   _6_2_0", "ARKEMA FRANCE"),
    ])
    remaining, excluded = exclude_offices(part)
    assert excluded["key_appln_nr_person"].tolist() == ["CA1A   _9_1_0"]
    assert len(remaining) == 6


def test_without_office():
    part = _part([("FR1A   _1_1_0", "ARKEMA FRANCE")])
    remaining, excluded = exclude_offices(part)
    assert len(remaining) == 1 and excluded.empty
