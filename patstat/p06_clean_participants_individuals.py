#!/usr/bin/env python
# coding: utf-8

import os

import numpy as np
import pandas as pd
import requests
import threading

from utils import swift

from patstat import p05b_clean_participants as cp
from patstat import dtypes_patstat_declaration as types
from patstat import text_functions as tf
from functools import partial

from patstat import parallel
from patstat.participants import names
from patstat.participants.propagation import propagate
from patstat.parallel import get_logger

subset_df = partial(parallel.subset_df, part=0.01)
res_futures = partial(parallel.res_futures, max_workers=101)

# directory where the files are
DATA_PATH = os.getenv('MOUNTED_VOLUME_TEST')

# Ensuite on va choisir pour chaque cluster mis en avant dans chaque famille,
# le nom qu'on va garder. On ne fait la sélection que sur les nouveaux clusters


def select_nice_name(name_table: pd.DataFrame, family_var: str, source_name_var: str, cluster_name_var: str,
                     office_var: str) -> pd.DataFrame:
    """   This function selects from a person participants table already clusterised the name to be
    kept among the different occurences from the same cluster

    param name_table: table with the participant names already clusterised
    type name_table: dataframe
    param family_var: family variable on which the clusterisation has been done
    type family_var: string
    param source_name_var: Original name of the person (PATSTAT's version)
    type source_name_var: string
    param cluster_name_var: The name of the cluster in the family (2 persons with the same cluster_name are meant to be
    the same)
    type cluster_name_var: string
    param office_var: the office where the application comes from
    type office_var: string

    :return:  a dataframe with one cluster name selected for each family

    """

    # on ne va faire tourner la sélection des bons noms que pour les noms qui ont été clusterisés dans cette version :
    # donc 'cluster_name_var'
    # n'est pas nul
    name_to_select = name_table[name_table[cluster_name_var] != '']
    df_select_name = name_to_select[
        [family_var, cluster_name_var, office_var, source_name_var]].copy().drop_duplicates()
    # on ajoute les variables de tri : le nom contient des initiales, de quel office provient le dossier ?
    df_select_name['init'] = df_select_name[source_name_var].apply(tf.remove_punctuations).apply(
        tf.remove_multiple_spaces) \
        .apply(tf.remove_first_end_spaces).apply(cp.get_initial_info)
    # on retient en dernier les informations des dossiers des offices russes et chinois pour le choix du bon nom
    # (ce sont des traductions automatiques
    # très erronnées)
    df_select_name['order'] = np.where(df_select_name[office_var].isin(['WO', 'EP', 'FR', 'CA', 'ES', 'US']),
                                       np.where(df_select_name['init'] == 0, 0, 1),
                                       np.where(df_select_name[office_var].isin(['RU', 'CN']), 99,
                                                np.where(df_select_name['init'] == 0, 2, 3)))
    # enfin on trie en fonction du numéro de sélection et on prend le premier pour chaque cluster de la famille
    df_name_nice = df_select_name.sort_values([family_var, cluster_name_var, 'order']) \
        .groupby([family_var, cluster_name_var]).first().reset_index()

    return df_name_nice


# Enfin on prend une belle orthographe
def clean_name_to_nice(name: str) -> str:
    """   This function transforms a name in a nice one for publication

    param name: the name to get pretty
    type name: string

    :return:  a string, the pretty name  - we keep "-" for exemple for double names ('Jean-Pierre)

    """

    # same titles removed as for deduplication (p05b)
    s1 = name
    for pattern in names.TITLE_PATTERNS:
        s1 = tf.remove_words(s1.lower(), pattern)
    string_clean = tf.remove_first_end_spaces(
        tf.remove_multiple_spaces(tf.remove_punctuations(s1.lower(), list_punct_except=["'", "-", "."])))

    return string_clean.title()


# On corrige le pays :
# on considère qu'un inventeur n'est rattaché qu'à un seul pays pour une invention donnée (même famille)
# - Il y a beaucoup d'erreurs dans les pays : ce sont sensés être les pays de l'adresse de l'inventeur,
# mais dans certains offices cette information est mal renseignée et ils mettent la nationalité de
# l'inventeur au lieu du pays de résidence. On va donc affecter pour une famille et un nom donné le même pays :
# celui qui a le plus d'occurences.


SEX_URL = "http://185.161.45.213/persons/persons/_gender"
SEX_TIMEOUT = 10
SEX_COLUMNS = ["name_corrige", "sex", "proba", "occurence", "error", "type_erreur"]


def get_sex_proba_from_name(name: str, session: requests.Session = None):
    """   This function uses a dataesr API to get sex from name : it can be a first name or complete name. It gets the
    first occurence : best result

    param name: the name to get sex from
    type name: string

    :return:  4 variables : 'sexe', 'proba' (vaut entre 0 et 1), 'occurences' (le nombre d'occurences dans la base de
    référence du prénom identifié dans la chaîne) et en dernier le résultat de l'appel API (detected, not_detected) ;
    a network or HTTP error (timeout, 429, 5xx...) is raised, to be counted and retried by the caller

    """
    get = session.get if session is not None else requests.get
    headers = {"Authorization": f"Basic {os.getenv('DATAESR')}"}
    # params: the name is encoded in the URL (&, #, + ...)
    r = get(SEX_URL, params={"q": name}, headers=headers, timeout=SEX_TIMEOUT)
    r.raise_for_status()
    resp = r.json()
    if resp.get('status') != 'detected':
        return "", "", "", "not_detected"
    first_occurr = resp['data'][0]['firstnames_detected'][0]
    sex = first_occurr['gender']
    # same rule for both sexes: proportion of the detected sex, without rounding
    proba = first_occurr.get(f'proportion_{sex}', 0.0) if sex in ('M', 'F') else 0.0
    occurrences = first_occurr['nb_occurrences_with_gender']
    return sex, proba, occurrences, 'detected'


def get_sex_from_name_set(df_nom: pd.DataFrame) -> pd.DataFrame:
    """   This function uses a dataesr API to get sex from name. It takes a set of names and returns a dataframe with
    API variables results for each name in the set; a name in error has error = 'erreur' and type_erreur filled
    (no name in the messages)

    param name: the set of names to get sex from
    type name: set

    :return:  a dataframe with the original name, and the results of sex API

    """
    logger = get_logger(threading.current_thread().name)
    logger.info("start query gender")
    rows = []
    with requests.Session() as session:
        for name in df_nom["name_corrige"]:
            try:
                sex, proba, occurence, status = get_sex_proba_from_name(name, session)
                rows.append((name, sex, proba, occurence, status, None))
            except Exception as exc:
                rows.append((name, "", "", "", "erreur", type(exc).__name__))
    logger.info("end query gender")
    return pd.DataFrame(rows, columns=SEX_COLUMNS)


def query_sex(names_df: pd.DataFrame) -> pd.DataFrame:
    """parallel queries on the distinct names; empty DataFrame with the right columns if there is no result"""
    if names_df.empty:
        return pd.DataFrame(columns=SEX_COLUMNS)
    res = res_futures(subset_df(names_df.reset_index(drop=True)), get_sex_from_name_set)
    return res if not res.empty else pd.DataFrame(columns=SEX_COLUMNS)


def sex_summary(res: pd.DataFrame, title: str) -> None:
    print(f"{title}: {len(res)} names; statuses {res['error'].value_counts().to_dict()}", flush=True)
    errors = res.loc[res["error"] == "erreur", "type_erreur"].value_counts()
    if not errors.empty:
        print(f"{title}: errors by type {errors.to_dict()}", flush=True)


def collect_sex(names_df: pd.DataFrame) -> pd.DataFrame:
    """first pass, second pass for the names in error, names still in error written to sex_erreurs.csv"""
    res = query_sex(names_df)
    sex_summary(res, "p06 sex first pass")
    in_error = res.loc[res["error"] == "erreur", ["name_corrige"]]
    if not in_error.empty:
        res2 = query_sex(in_error)
        sex_summary(res2, "p06 sex second pass")
        res = pd.concat([res.loc[res["error"] != "erreur"], res2], ignore_index=True)
    remaining = res.loc[res["error"] == "erreur"]
    remaining.to_csv("sex_erreurs.csv", sep="|", index=False)
    if not remaining.empty:
        print(f"p06 sex: {len(remaining)} names still in error, listed in sex_erreurs.csv", flush=True)
    return res


def get_clean_ind():
    # set working directory
    os.chdir(DATA_PATH)
    part_ind = pd.read_csv('part_ind.csv', sep='|', dtype=types.part_init_types,
                           encoding="utf-8", engine="python")

    part_ind["name_corrige"] = part_ind["name_corrige"].fillna("")

    part_ind.loc[part_ind["category_libelle"] == "", "category_libelle"] = "Personne physique"

    part_ind.loc[part_ind["esri"] == "", "esri"] = "AUTRE"

    part_ind_name_nice = select_nice_name(part_ind.loc[part_ind['name_corrige'] != ''],
                                          'docdb_family_id', 'name',
                                          'name_corrige', 'appln_auth')

    part_individuals = part_ind.merge(part_ind_name_nice[['docdb_family_id', 'name_corrige']],
                                      on=['docdb_family_id', 'name_corrige'], how='left')
    for col in part_individuals.columns:
        part_individuals[col] = part_individuals[col].fillna('')

    # pour les anciens clusters, on garde le old_name, qui était l'ancien nom du cluster de la version précédente

    part_individuals.loc[part_individuals["name_corrige"] == "", "name_corrige"] = part_individuals.loc[
        part_individuals["name_corrige"] == "", "old_name"]

    # part_individuals['name_corrected'] = np.where(part_individuals['new_name'] == '', part_individuals['old_name'],
    #                                               part_individuals['new_name'])

    part_individuals['name_corrige'] = part_individuals['name_corrige'].apply(clean_name_to_nice)

    # most frequent country for the same name in the family (empty values do not count)
    part_individuals = propagate(part_individuals, ['docdb_family_id', 'name_corrige'], ['country_corrected'],
                                mode="majority", overwrite=True)

    part_individuals_fin = part_individuals.copy()
    # Enfin on récupère le sexe par API pour les nouvelles personnes

    # only names whose sex is missing on at least one row are queried (the result is only used for those rows)
    table_to_get_sex = part_individuals.loc[
        (part_individuals['islatin']) & (part_individuals['name_corrige'] != '')
        & (part_individuals['sexe'] == '')].copy()

    df_get_sex = pd.DataFrame(data={"name_corrige": table_to_get_sex["name_corrige"].unique()})
    print(f"p06 sex: {len(df_get_sex)} distinct names without sex to query", flush=True)

    sex_table = collect_sex(df_get_sex)

    sex_table.to_csv('sex_table.csv', sep='|', index=False)

    sex_table = pd.read_csv('sex_table.csv', sep='|')

    # part_individuals = part_individuals.drop(columns="name")

    part_individuals_fin = part_individuals.merge(sex_table, on='name_corrige', how='left')

    for col in part_individuals_fin.columns:
        part_individuals_fin[col] = part_individuals_fin[col].fillna('')
        part_individuals_fin[col] = part_individuals_fin[col].astype(str)

    # mask computed on the merged table (its index is no longer that of part_individuals)
    sex_missing = part_individuals_fin["sexe"] == ""
    part_individuals_fin.loc[sex_missing, "sexe"] = part_individuals_fin.loc[sex_missing, "sex"]

    # part_individuals_fin['sexe'] = np.where(part_individuals_fin['sexe'] == '', part_individuals_fin['sex'],
    #                                        part_individuals_fin['sexe'])

    part_individuals_fin.to_csv('part_individuals.csv', sep='|', index=False)
    swift.upload_object('patstat', 'part_individuals.csv')

    # fin
