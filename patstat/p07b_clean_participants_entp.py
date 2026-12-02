#!/usr/bin/env python
# coding: utf-8

import os

import numpy as np
import pandas as pd

from patstat import dtypes_patstat_declaration as types
from patstat.participants.identifiers import complete_siren_from_siret, clean_siren_value as clean_siren
from patstat.participants.names import normalize_pm
from patstat.participants.propagation import propagate

from utils import swift

# directory where the files are
DATA_PATH = os.getenv('MOUNTED_VOLUME_TEST')


# matcher SIREN


def key_filled(df: pd.DataFrame, key: list) -> pd.Series:
    """rows where all the columns of key are filled: part_entp is read with fillna(''), and propagate only
    looks at NaN; without this mask, rows without a corrected name (or without psn_id) in the same family share
    the empty key and swap country and siren (one applicant's siren transferred to another applicant of the family)"""
    return df[key].apply(lambda col: col.astype(str).str.strip() != "").all(axis=1)


def key_name(df: pd.DataFrame) -> pd.Series:
    """corrected name, or else normalised source name (prefixed so as not to be mistaken for a corrected name): two
    rows without a corrected name are matched only if their source names are identical once normalised"""
    nc = df["name_corrected"].astype(str).str.strip()
    src = "source:" + df["name_source"].fillna("").astype(str).map(normalize_pm)
    return nc.where(nc != "", src.where(src != "source:", ""))


def propagate_filled_key(df: pd.DataFrame, key: list, columns: list, **kwargs) -> pd.DataFrame:
    """propagate restricted to rows whose key is filled (donors and receivers)"""
    ok = key_filled(df, key)
    return propagate(df, key, columns, donors=ok, receivers=ok, **kwargs)


def get_clean_entp():
    # set working directory
    os.chdir(DATA_PATH)

    part_entp = pd.read_csv('part_entp.csv', sep='|', dtype=types.part_entp_types)

    for col in part_entp.columns:
        part_entp[col] = part_entp[col].fillna('')

    # on sélectionne les identifiants participants de la dernière version pour rechercher les siren correspondant

    siren_inpi_brevet = pd.read_csv('siren_inpi_brevet.csv', sep='|',
                                    dtype={'siren': str, 'nom': str, 'numpubli': str})
    # siren_inpi_generale = pd.read_csv('siren_inpi_generale.csv', sep='|',
    #                                   dtype={'siren': str, 'nom': str, 'numpubli': str})

    part_entp1 = part_entp.merge(siren_inpi_brevet.rename(columns={'siren': 'siren_nouv'}), how='left',
                                 left_on=['publication_number', 'name_source'],
                                 right_on=['numpubli', 'nom']).drop(
        columns={'nom', 'numpubli'}).drop_duplicates()
    # on élimine les anciens siren erronés
    part_entp1.loc[part_entp1["siren"].notna(), "virgule"] = part_entp1.loc[part_entp1["siren"].notna(), "siren"].apply(
        lambda a: "virgule" if ",, " in a else "non")
    part_entp1.loc[part_entp1["virgule"] == "non", 'siren'] = part_entp1.loc[
        part_entp1["virgule"] == "non", 'siren'].apply(clean_siren)

    part_entp1['siren_nouv'] = part_entp1['siren_nouv'].fillna('')
    part_entp1['siren_nouv'] = part_entp1['siren_nouv'].astype(str)
    part_entp1['siren'] = np.where(part_entp1['siren'].isna(), part_entp1['siren_nouv'], part_entp1['siren'])
    part_entp2 = part_entp1.drop(columns='siren_nouv').drop_duplicates().copy()

    part_entp2["siren"] = complete_siren_from_siret(part_entp2["siren"], part_entp2["siret"])

    # Identification des participants dont il manque les SIREN pour recherche semi_manuelle

    # part_missing = part_entp2.loc[
    #     (part_entp2["address_source"] != "") & (part_entp2["siren"].isna()) & (part_entp2["siret"] == "") & (
    #             part_entp2["id_paysage"] != "") & (part_entp2["rnsr"] != "") & (part_entp2["grid"] != "") & (
    #             part_entp2["idref"] != "") & (part_entp2["oc"] != "") & (part_entp2["ror"] != "")]
    #
    # missing_siren = part_missing[["psn_name", "psn_id", "name_source", "address_source", "key_appln_nr_person"]]
    # missing_siren["occurences"] = part_missing["key_appln_nr_person"].copy()
    #
    # missing_siren_table = missing_siren.groupby(
    #     ["psn_name", "psn_id", "name_source", "address_source", "key_appln_nr_person"]).nunique().reset_index()
    # missing_siren_table = missing_siren_table.sort_values("occurences", ascending=False)
    #
    # siren = pd.merge(missing_siren, siren_inpi_generale, left_on="name_source", right_on="nom", how="left")

    # extrapolations  -  les fonctions sont dans le fichier 'extrapolation_functions.py'

    # si on a le même nom dans la même famille, on extrapole le pays
    part_entp2["key_name"] = key_name(part_entp2)
    part_entp3 = propagate_filled_key(part_entp2, ['inpadoc_family_id', 'key_name'], ['country_corrected'],
                                      mode="unique")

    # si on a le même nom dans la même famille, on extrapole le siren
    part_entp4 = propagate_filled_key(part_entp3, ['inpadoc_family_id', 'key_name'], ['siren'], mode="unique")
    part_entp4 = part_entp4.drop(columns="key_name")

    # pour une liste de psn_id qui sont sûrs, on va extrapoler
    # - on extrapole mais on ne prend en compte les changements que pour les
    # psn_id dans la liste

    swift.download_object('patstat', 'psn_id_valids.txt', 'psn_id_valids.txt')
    psn_id_valids = pd.read_csv('psn_id_valids.txt', sep='|',
                                dtype={'psn_id': str}).drop_duplicates()
    set_psn_id_valids = set(psn_id_valids['psn_id'].str.strip())

    def psn_valid(df):
        # psn_id read as a number in part_entp: compare as text (otherwise no row is recognised)
        return df['psn_id'].map(lambda x: str(x).split('.')[0]).isin(set_psn_id_valids)

    part_entp4['name_psn'] = part_entp4['name_corrected']

    part_entp5 = propagate_filled_key(part_entp4, ['inpadoc_family_id', 'psn_id'], ['name_psn'], mode="majority",
                                      overwrite=True)

    part_entp5['name_corrected'] = np.where(psn_valid(part_entp5), part_entp5['name_psn'],
                                            part_entp5['name_corrected'])

    part_entp5['siren_psn'] = part_entp5['siren']
    part_entp_final = propagate_filled_key(part_entp5, ['psn_id'], ['siren_psn'], mode="majority", overwrite=True)

    # siren extrapolations by psn_id are not taken into account for foreign countries; SIREN already
    # present (part_entp, INPI, SIRET, same name in the family) are kept: some foreign companies have a
    # SIREN (establishment in France, e.g. Volkswagen AG 853801629)
    france = part_entp_final['country_corrected'].isin(['FR', ''])
    part_entp_final['siren'] = np.where(psn_valid(part_entp_final) & france,
                                        part_entp_final['siren_psn'], part_entp_final['siren'])

    part_entp_final = part_entp_final.drop(columns="virgule")

    part_entp_final.to_csv('part_entp_final.csv', sep='|', index=False)
    swift.upload_object('patstat', 'part_entp_final.csv')
