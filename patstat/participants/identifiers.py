"""
Cleaning of company identifiers (siren, siret).

Replaces clean_siren (copied in p07a and p07b), the siren taken from the siret (p07b) and the splitting of siret
written as Python tuples "('...', '...')" (p08).
"""
import re

import pandas as pd

RE_SIREN = re.compile(r"^\d{9}$")
RE_PUNCT_SPACES = re.compile(r"[\s!\"#$%&'()*+,\-./:;<=>?@\[\\\]^_`{|}~]")
RE_TUPLE = re.compile(r"\('")


def clean_siren_value(value) -> object:
    """siren without punctuation or spaces if it has 9 digits and is not 000000000, None otherwise"""
    if not isinstance(value, str):
        return None
    siren = RE_PUNCT_SPACES.sub("", value)
    if not RE_SIREN.match(siren) or siren == "000000000":
        return None
    return siren


def siren_from_siret(siret: pd.Series) -> pd.Series:
    """first 9 characters of the siret ('' if missing)"""
    return siret.fillna("").astype(str).str[:9]


def complete_siren_from_siret(siren: pd.Series, siret: pd.Series) -> pd.Series:
    """empty siren ('' or NaN) replaced by the first 9 characters of the siret"""
    empty = siren.isna() | (siren == "")
    return siren.where(~empty, siren_from_siret(siret))


def split_siret_tuples(siret: pd.Series) -> tuple:
    """
    siret written as tuples ("('12345678900012', ' 98765432100034')") -> ("12345678900012, 98765432100034",
    "123456789, 987654321"); returns (siret, siren) with NaN for the other rows
    """
    is_tuple = siret.notna() & siret.astype(str).str.contains(RE_TUPLE)
    parts = siret[is_tuple].str.replace(r"\(\'|\'|\)", "", regex=True).str.split(",").apply(
        lambda l: [re.sub(r"\s+", "", x) for x in l])
    clean_siret = pd.Series(pd.NA, index=siret.index, dtype=object)
    siren = pd.Series(pd.NA, index=siret.index, dtype=object)
    clean_siret[is_tuple] = parts.apply(", ".join)
    siren[is_tuple] = parts.apply(lambda l: ", ".join(x[:9] for x in l))
    return clean_siret, siren
