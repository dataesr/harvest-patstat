#!/usr/bin/env python
# coding: utf-8

import os
from utils import swift

import pandas as pd

from patstat import dtypes_patstat_declaration as types
from patstat.participants.identifiers import split_siret_tuples

# directory where the files are
DATA_PATH = os.getenv('MOUNTED_VOLUME_TEST')


def part_final():
    # set working directory
    os.chdir(DATA_PATH)

    # load part_init, part, part_entp and part_individuals to merge them and create a single file with all participants
    part_init = pd.read_csv('part_init_p05.csv', sep='|', dtype=types.part_init_types, engine="python")
    part = pd.read_csv('part_p05.csv', sep='|', dtype=types.part_init_types, engine="python")

    part_entp = pd.read_csv('part_entp_final2.csv', sep='|',
                            dtype=types.part_entp_types, engine="python")[
        ['key_appln_nr_person', 'doc_std_name', "doc_std_name_id", 'country_corrected', 'siren',
         'siret', 'id_paysage', 'rnsr', 'grid', 'idref', 'oc', 'ror', 'sexe', 'name_corrected', 'name_corrige',
         'category_libelle', 'esri']].copy()

    part_indiv = pd.read_csv('part_individuals_p06b.csv', sep='|',
                             dtype=types.part_entp_types, engine="python")[
        ['key_appln_nr_person', 'country_corrected', 'doc_std_name', "doc_std_name_id", 'sexe',
         'siren', 'siret', 'id_paysage', 'rnsr',
         'grid', 'idref', 'oc', 'ror', 'name_corrected', 'name_corrige', 'category_libelle', 'esri']].copy()

    part_tmp = pd.concat([part_entp, part_indiv], sort=True)

    # keep only participants with ASCII names

    particip = part[part['islatin']][
        ['key_appln_nr_person', 'key_appln_nr', 'person_id', 'docdb_family_id', 'inpadoc_family_id',
         'earliest_filing_date', 'name_source', 'address_source',
         'country_source', 'appln_auth', 'type', 'islatin']].merge(part_tmp,
                                                                   on='key_appln_nr_person',
                                                                   how='left')

    for col in list(particip.columns):
        particip[col] = particip[col].fillna('')

    particip['id_personne'] = particip['key_appln_nr_person']

    # fill empty name_corrected with name_source
    particip.loc[particip["name_corrected"] == "", "name_corrected"] = particip.loc[
        particip["name_corrected"] == "", "name_corrige"]

    particip.loc[particip["name_corrected"] == "", "name_corrected"] = particip.loc[
        particip["name_corrected"] == "", "name_source"]

    # siret written as tuples "('...', '...')": cleaned list and matching siren
    siret_clean, siren_clean = split_siret_tuples(particip["siret"])
    particip.loc[siret_clean.notna(), "siret"] = siret_clean[siret_clean.notna()]
    particip.loc[siren_clean.notna(), "siren"] = siren_clean[siren_clean.notna()]

    particip.to_csv('part_p08.csv', sep='|', index=False, encoding="utf-8")
    # new part_p08.csv: the pre-harmonisation copy from the previous session (correctp08b) is stale
    for stale in ["part_p08_avant_harmonisation.csv", "part_init_p05_avant_harmonisation.csv"]:
        if os.path.exists(stale):
            os.remove(stale)
    swift.upload_object('patstat', 'part_p08.csv')

    # création de la table participants

    participants = particip[
        ['key_appln_nr', 'key_appln_nr_person', 'id_personne', 'type', 'sexe', 'doc_std_name',
         "doc_std_name_id", 'name_source', 'address_source',
         'country_source', 'country_corrected', 'name_corrected', 'category_libelle', 'esri']]

    participants.to_csv('participants.csv', sep='|', index=False, encoding="utf-8")
    swift.upload_object('patstat', 'participants.csv')

    # création de la table idext

    part_idext = particip[['key_appln_nr_person', 'siren', 'siret', 'id_paysage', 'rnsr', 'grid', 'idref', 'ror']]

    idext1 = pd.melt(frame=part_idext, id_vars='key_appln_nr_person', var_name='id_type', value_name='id_value')

    idext = idext1[idext1['id_value'] != '']

    idext.to_csv('idext.csv', sep='|', index=False)
    swift.upload_object('patstat', 'idext.csv')

    # création de la table role

    part_role = part_init[part_init['islatin']][['key_appln_nr_person', 'applt_seq_nr', 'invt_seq_nr']].rename(
        columns={'applt_seq_nr': 'dep', 'invt_seq_nr': 'inv'})

    role1 = pd.melt(frame=part_role, id_vars='key_appln_nr_person', var_name='role')

    role = role1[role1['value'] > 0].drop(columns={'value'})

    role.to_csv('role.csv', sep='|', index=False)
    swift.upload_object('patstat', 'role.csv')
