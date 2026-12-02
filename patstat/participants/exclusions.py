"""
Participant rows removed before harmonization.

Patent office entered as an applicant: in the Canadian data, "CIPO" (Canadian Intellectual Property
Office) appears as the first applicant of applications that already have their real applicants
(Etablissement français du sang, Inserm... in the other offices of the family). These rows are removed.
When the office is the only applicant of the application, the row is kept: a manual correction gives it the
real applicant (CA3172593A: Arkema France).
"""
import pandas as pd

from patstat.participants.names import normalize_pm

# normalized names (normalize_pm) of the patent offices
OFFICES_AS_APPLICANTS = {
    "cipo",
    "canadian intellectual property office",
    "office propriete intellectuelle canada",
}


def _is_applicant(keys: pd.Series) -> pd.Series:
    """key_appln_nr_person = application_person_applicantrank_inventorrank; applicant if the applicant rank is not 0"""
    return keys.str.rsplit("_", n=2).str[1].fillna("0") != "0"


def exclude_offices(part: pd.DataFrame) -> tuple:
    """returns (participants without the patent office rows that are not sole applicants, removed rows)"""
    names = part["name_source"].fillna("")
    office = names.str.len().between(1, 60) & names.map(normalize_pm).isin(OFFICES_AS_APPLICANTS)
    if not office.any():
        return part, part.iloc[0:0]
    applicant = _is_applicant(part["key_appln_nr_person"])
    others = part.loc[applicant & ~office, "key_appln_nr"].unique()
    remove = office & part["key_appln_nr"].isin(others)
    return part.loc[~remove], part.loc[remove]
