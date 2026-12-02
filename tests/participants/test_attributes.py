import numpy as np
import pandas as pd

from patstat.participants.attributes import paysage_category, complete_attributes, esri_from_category


def test_paysage_category():
    assert paysage_category("Université") == ("Université", "ESRI")
    assert paysage_category("Entreprise (ROR)") == ("Personne morale", "AUTRE")
    assert paysage_category("Établissement d'enseignement supérieur étranger") == ("Personne morale", "AUTRE")
    assert paysage_category("Établissement de santé (ROR)") == ("Personne morale", "AUTRE")
    assert paysage_category(None) == (None, None)


def test_esri_from_category():
    assert esri_from_category("Organisme de recherche") == "ESRI"
    assert esri_from_category("Personne morale") == "AUTRE"
    assert esri_from_category("Personne physique") == "AUTRE"
    assert esri_from_category("Université,, Organisme de recherche") is None
    assert esri_from_category(np.nan) is None


def test_complete_attributes():
    df = pd.DataFrame({
        "type": ["pp", "pp", "pm", "pm", "pm", "pm", "pm"],
        "id_paysage": [np.nan, np.nan, "Ab12", np.nan, np.nan, np.nan, "Cd34"],
        "category_libelle": [np.nan, "Université", np.nan, np.nan, "Personne morale", "Personne morale", np.nan],
        "esri": [np.nan, "ESRI", np.nan, np.nan, "ESRI", "ESRI", np.nan],
        "manual_correction": ["", "", "", "", "", "|esri|", "|category_libelle|"],
        "ids_added": [""] * 7})
    paysage = pd.DataFrame({"id_paysage": ["Ab12", "Cd34"], "category": ["Centre hospitalier", "Université"]})
    res = complete_attributes(df, paysage)
    # natural persons: fixed values
    assert res.loc[0, ["category_libelle", "esri"]].tolist() == ["Personne physique", "AUTRE"]
    assert res.loc[1, ["category_libelle", "esri"]].tolist() == ["Personne physique", "AUTRE"]
    # category of the Paysage record, esri derived
    assert res.loc[2, ["category_libelle", "esri"]].tolist() == ["Centre hospitalier", "ESRI"]
    assert "category_libelle:paysage" in res.loc[2, "ids_added"]
    # no information: "Personne morale" / AUTRE
    assert res.loc[3, ["category_libelle", "esri"]].tolist() == ["Personne morale", "AUTRE"]
    # inconsistent pair fixed, unless esri was corrected manually
    assert res.loc[4, "esri"] == "AUTRE" and res.loc[5, "esri"] == "ESRI"
    # category cleared manually: not filled
    assert pd.isna(res.loc[6, "category_libelle"])


def test_harmonize_ror_grid():
    from patstat.participants.attributes import harmonize_ror_grid
    df = pd.DataFrame({
        "type": ["pm", "pm", "pm", "pp", "pm", "pm", "pm"],
        "id_paysage": [np.nan, np.nan, np.nan, np.nan, "Ab12", "Ab12", "Ab12"],
        "ror": ["https://ror.org/02feahw73", "grid.424155.3", "409768520", "02feahw73", np.nan, "0aaaaaa11",
                "0bbbbbb22"],
        "grid": [np.nan, np.nan, np.nan, "grid.4444.0", np.nan, np.nan, np.nan],
        "manual_correction": ["", "", "", "", "", "", "|ror|"],
        "ids_added": [""] * 7, "ids_refused": [""] * 7})
    paysage = pd.DataFrame({"id_paysage": ["Ab12"], "ror": [" 05f82e368"], "grid": ["grid.7429.8"]})
    paysage["ror"] = paysage["ror"].str.strip()
    res = harmonize_ror_grid(df, paysage)
    assert res.loc[0, "ror"] == "02feahw73"                                   # prefix removed
    assert pd.isna(res.loc[1, "ror"]) and res.loc[1, "grid"] == "grid.424155.3"  # grid moved back to its column
    assert pd.isna(res.loc[2, "ror"]) and "ror:format=409768520" in res.loc[2, "ids_refused"]  # siren removed
    assert pd.isna(res.loc[3, "ror"]) and pd.isna(res.loc[3, "grid"])         # natural person
    assert res.loc[4, ["ror", "grid"]].tolist() == ["05f82e368", "grid.7429.8"]  # Paysage record: filled
    assert res.loc[5, "ror"] == "05f82e368" and "ror:paysage=0aaaaaa11" in res.loc[5, "ids_refused"]  # replaced
    assert res.loc[6, "ror"] == "0bbbbbb22"                                   # manual correction kept


def test_harmonize_entities_by_cluster():
    from patstat.participants.attributes import harmonize_entities
    df = pd.DataFrame({
        "key_appln_nr_person": [f"k{i}" for i in range(8)],
        "docdb_family_id": ["1"] * 5 + ["2"] * 3,
        "cluster_id": ["c1", "c1", "c1", "c2", "c2", "c3", "c3", "c4"],
        "type": ["pm", "pm", "pm", "pm", "pm", "pm", "pp", "pp"],
        "name_harmonized": ["Alpha", "Alpha", "Alpha", "Beta", "Beta", "Martin Paul", "Martin Paul", "Doe Jane"],
        "siren": ["900000019", "900000019", "111111111", "900000027", np.nan, "222222222", np.nan, np.nan],
        "id_paysage": [np.nan] * 8, "idref": [np.nan, np.nan, np.nan, "idref1", np.nan, np.nan, np.nan, np.nan],
        "ror": [np.nan] * 8, "grid": [np.nan] * 8, "rnsr": [np.nan] * 8, "oc": [np.nan] * 8,
        "category_libelle": ["Personne morale", "Université", "Personne morale", np.nan, "Personne morale",
                             "Personne morale", "Personne physique", "Personne physique"],
        "esri": ["AUTRE"] * 5 + ["AUTRE"] * 3,
        "manual_correction": ["", "|category_libelle|", "", "", "|idref|", "", "", ""],
        "ids_added": [""] * 8, "ids_refused": [""] * 8})
    res, gaps = harmonize_entities(df)
    # majority siren of the cluster
    assert res.loc[2, "siren"] == "900000019" and "siren:cluster=111111111" in res.loc[2, "ids_refused"]
    # manually corrected category: reference of the cluster, esri derived
    assert (res.loc[0:2, "category_libelle"] == "Université").all() and (res.loc[0:2, "esri"] == "ESRI").all()
    # siren filled within the cluster; idref cleared manually: stays empty
    assert res.loc[4, "siren"] == "900000027" and pd.isna(res.loc[4, "idref"])
    # company named after an inventor of the family: excluded
    assert res.loc[5, "ids_added"] == ""
    assert gaps.empty


def test_project_specific_category_kept():
    df = pd.DataFrame({"type": ["pm", "pm", "pm"], "id_paysage": ["U1", "U2", "R1"],
                       "category_libelle": ["Université de technologie", "Personne morale", "Institut Carnot"],
                       "esri": ["ESRI", "AUTRE", "ESRI"], "manual_correction": [""] * 3, "ids_added": [""] * 3})
    paysage = pd.DataFrame({"id_paysage": ["U1", "U2", "R1"],
                            "category": ["Institut ou école extérieur aux universités", "Structure de recherche",
                                          "Infrastructure de recherche (ROR)"]})
    res = complete_attributes(df, paysage)
    assert res.loc[0, "category_libelle"] == "Université de technologie"    # label absent from Paysage
    assert res.loc[1, ["category_libelle", "esri"]].tolist() == ["Structure de recherche", "ESRI"]
    assert res.loc[2, "category_libelle"] == "Institut Carnot"              # record with a ROR category
