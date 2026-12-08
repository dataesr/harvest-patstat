#!/usr/bin/env python
# coding: utf-8


"""
Miscellaneous tools: saving objects (JSON) and processing addresses for geolocation (p09).
Name-cleaning functions are in patstat.participants.names.
"""

import json
import re

import pandas as pd

from patstat import text_functions as tf


def save_object(python_object, path):
    """Saves an object (lists, dicts, strings, numbers) as JSON

    :param python_object: the object to save
    :param path: the path of the JSON file
    :type path:str
    :return: None

    .. seealso:: load_object()
    """

    with open(path, "w", encoding="utf-8") as path_to_save:
        json.dump(python_object, path_to_save, ensure_ascii=False)


def load_object(path):
    """Loads an object saved by save_object()

    :param path: the path of the JSON file
    :type path:str
    :return: the object

    .. seealso:: save_object()
    """

    with open(path, encoding="utf-8") as path_to_load:
        return json.load(path_to_load)


def transform_address(address):
    adr_trans = re.sub(r'cedex(\s)?(\d)*', ' ', address)
    adr_trans = re.sub(r'c(\s)?s(\s)?(\d)+', ' ', adr_trans)
    adr_trans = re.sub(r'b(\s)?p\s(\d)+', ' ', adr_trans)
    adr_trans = re.sub(r'\sfr\s', ' ', adr_trans)
    adr_trans = re.sub(r'\sfr$', ' ', adr_trans)
    adr_trans = re.sub(r'^fr$', ' ', adr_trans)
    adr_trans = re.sub(r'\sbp(\s)?(\d)+', ' ', adr_trans)
    adr_trans = re.sub(r'\sf\s', ' ', adr_trans)
    adr_trans = tf.remove_first_end_spaces(tf.remove_multiple_spaces(adr_trans))
    return adr_trans


def get_dep_from_adresse(adresse):
    if re.findall(r'\d{5}', adresse):
        cp = tf.remove_first_end_spaces(tf.remove_multiple_spaces(re.findall(r'\d{5}', adresse)[-1]))
        return cp[0:2]
    else:
        return ''


def get_cpville_from_adresse(adresse):
    match = re.search(r"(?s:.*)(\d{5})", adresse)
    if match:
        cpville = adresse[match.end() - 5:]
        return tf.remove_first_end_spaces(tf.remove_multiple_spaces(cpville))
    else:
        return ''


def replace_saut_ligne(string_to_replace):
    string_cor = string_to_replace.replace('\n', ' ').replace('\t', ' ')

    return string_cor


def get_departement(cp):
    if cp:
        dep = cp[0:2]
        return dep
    else:
        return None


def get_df_from_list_adresses(list_adresses):
    # transformation de la string de listes en listes
    list_adr = [json.loads(idx.replace("'", '')) for idx in list_adresses if not (idx is None)]
    # transformation de la liste en tableau
    geocod_address = pd.DataFrame(list_adr)
    return geocod_address


def get_list_geocod_adresses(list_of_adresses):
    """former dataESR geocoder (API withdrawn): replace it before running p09_geoloc again"""
    raise NotImplementedError("the dataESR geocoder is no longer available: plug in another geocoder "
                              "(for example api-adresse.data.gouv.fr) before running p09_geoloc")
