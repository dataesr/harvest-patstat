"""
Very small synthetic dataset for the participants chain (p05 -> p08c).

    from generate import generate; generate("/path/root")   (called by run.py)

Creates in /path/root:
- data/: the DATA_PATH (MOUNTED_VOLUME_TEST) with every file read by p05, p05b, p06, p06b, p07b, p07c, p08 and
  p08c;
- corrections_familles_brevets.xlsx (read by p08c in the parent folder of DATA_PATH);
- sirene/unites_legales_historique.parquet (history of legal names, read by p08c).

A copy of the generated files is stored in tests/synthetic_dataset/files/ (same tree, plus CSV versions of the
corrections file and of the Sirene history); run.py regenerates its own.

All people and companies are fictitious (siren valid under Luhn but made up). Eleven families, about forty
participants; each family illustrates a case handled by the modified programs:

F1 900001  FR + EP + US: the US application lists the inventors in the other order and the history carried over
           the co-inventor's corrected name (with his idref) -> remove_shifted_names ("history" step);
           applicant ALPHA TECHNOLOGIES SAS with a siren in the history -> carried to FR / EP, p08c.
F2 900002  CN + WO: transliterated Chinese names, unrelated to the co-inventors -> kept;
           CN clustering by rank in p08c.
F3 900003  FR: old_name of the first inventor = name of the co-inventor (old_name leak -> p05b -> p08)
           -> old_name emptied; IdRef from the history for BERNARD Sophie; applicants university + CNRS.
F4 900004  EP + DE: natural-person applicant (invt_seq_nr = 0) with the same name as an inventor's corrected name
           -> left untouched.
F3 bis     DELTA SOLUTIONS SARL, known (country FR) without siren: siren read from the INPI XML (p07c).
F5 900005  FR, absent from the history: siren of BETA from siren_inpi_brevet.csv (p07b); EPSILON CONSEIL,
           second new applicant without siren, must not receive BETA's.
F7 900007  FR: applicant without siren whose INPI name differs (OMEGA INNOVATION SAS, rank 2) -> no siren
           assigned (approximate search of p07c).
F6 900006  FR + EP + HU: manual correction (idref emptied) in corrections_familles_brevets.xlsx (p08c step 0).
siren -> idref carry-over in p08c (safeguards A and B of propagation._idref_by_siren):
F8 900008  FR: OMICRON LABS, original siren and idref (donor).
F9 900009  EP: Omicron Laboratories, same siren without idref -> receives the idref (distinctive word "omicron");
           SIGMA PHARMA LTD wrongly carries the same siren -> idref refused (ids_refused idref:siren_name=...).
F10 900010 DE + US: KAPPA ROBOTICS has its idref and siren on the DE application, ZETA's (wrong) siren on the
           US application; two sirens in the cluster (no carry-over), a single idref -> idref added by p08c
           (family) on the US row.
F11 900011 FR: ZETA MOTORS, true holder of this siren, without idref -> Kappa's idref does not arrive through the
           siren (ids_refused idref:siren_chain=...).
"""
import json
import os
import shutil

import pandas as pd

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
MODEL = os.path.join(os.path.dirname(os.path.abspath(__file__)), "model_xgb_invt.json")


def luhn_siren(base8: str) -> str:
    """completes 8 digits with the Luhn check digit"""
    for d in "0123456789":
        s = base8 + d
        total = sum(int(c) if i % 2 == 0 else sum(divmod(int(c) * 2, 10)) for i, c in enumerate(s))
        if total % 10 == 0:
            return s


SIREN_ALPHA = luhn_siren("90000001")
SIREN_BETA = luhn_siren("90000002")
SIREN_UNIV = luhn_siren("90000003")
SIREN_GAMMA = luhn_siren("90000004")
SIREN_DELTA = luhn_siren("90000005")
SIREN_OMICRON = luhn_siren("90000008")
SIREN_ZETA = luhn_siren("90000009")
SIREN_KAPPA = luhn_siren("90000010")

# (family, office, number, filing date, CPC); appln_id and publication are derived
APPLICATIONS = [
    (900001, "FR", "2300001", "2023-01-10", "H01M  10/052"),
    (900001, "EP", "23150001", "2023-06-10", "H01M  10/052"),
    (900001, "US", "18100001", "2023-07-10", "H01M  10/052"),
    (900002, "CN", "202310000001", "2023-02-01", "G06N   3/08"),
    (900002, "WO", "CN2023000001", "2023-08-01", "G06N   3/08"),
    (900003, "FR", "2300003", "2023-03-15", "C12N  15/10"),
    (900004, "EP", "23150004", "2022-11-20", "A61B   5/00"),
    (900004, "DE", "102022000004", "2022-05-20", "A61B   5/00"),
    (900005, "FR", "2300005", "2023-04-05", "B65D  81/38"),
    (900006, "FR", "2300006", "2023-05-05", "F16H  57/02"),
    (900006, "EP", "23150006", "2023-11-05", "F16H  57/02"),
    (900007, "FR", "2300007", "2023-09-09", "H04L   9/32"),
    (900008, "FR", "2300008", "2022-02-02", "C07D 401/04"),
    (900009, "EP", "23150009", "2023-02-02", "C07D 401/04"),
    (900010, "DE", "102023000010", "2023-03-03", "B25J   9/16"),
    (900010, "US", "18100010", "2023-09-03", "B25J   9/16"),
    (900011, "FR", "2300011", "2023-04-04", "B60L  50/60"),
    # Hungarian validation: publication "E000006", non-numeric as in real data (without it, publication_number
    # would be read as an integer and the p07b join with siren_inpi_brevet.csv would fail)
    (900006, "HU", "E000006", "2023-12-05", "F16H  57/02"),
]

# participants: (application office, family, person_id, PATSTAT name, address, country, applt_seq_nr, invt_seq_nr,
#                PSN sector, psn_id)
PARTICIPANTS = [
    # F1: applicant + 2 inventors; US: inventor order reversed
    ("FR", 900001, 100001, "ALPHA TECHNOLOGIES SAS", "12 rue des Lilas, 75011 Paris", "FR", 1, 0, "COMPANY", 7000001),
    ("FR", 900001, 100002, "DUPONT Jean", "Paris", "FR", 0, 1, "INDIVIDUAL", 7000002),
    ("FR", 900001, 100003, "MARTIN Paul", "Lyon", "FR", 0, 2, "INDIVIDUAL", 7000003),
    ("EP", 900001, 100011, "Alpha Technologies", "Paris", "FR", 1, 0, "COMPANY", 7000001),
    ("EP", 900001, 100012, "Dupont, Jean", "Paris", "FR", 0, 1, "INDIVIDUAL", 7000002),
    ("EP", 900001, 100013, "Martin, Paul", "Lyon", "FR", 0, 2, "INDIVIDUAL", 7000003),
    ("US", 900001, 100021, "ALPHA TECHNOLOGIES", "Paris", "FR", 1, 0, "COMPANY", 7000001),
    ("US", 900001, 100023, "MARTIN PAUL", "Lyon", "FR", 0, 1, "INDIVIDUAL", 7000003),
    ("US", 900001, 100022, "DUPONT JEAN", "Paris", "FR", 0, 2, "INDIVIDUAL", 7000002),
    # F2: CN + WO, transliterated names
    ("CN", 900002, 200001, "BEIJING TEST UNIVERSITY", "Beijing", "CN", 1, 0, "UNIVERSITY", 7000101),
    ("CN", 900002, 200002, "WANG LI", "Beijing", "CN", 0, 1, "INDIVIDUAL", 7000102),
    ("CN", 900002, 200003, "ZHANG WEI", "Beijing", "CN", 0, 2, "INDIVIDUAL", 7000103),
    ("WO", 900002, 200011, "BEIJING TEST UNIVERSITY", "Beijing", "CN", 1, 0, "UNIVERSITY", 7000101),
    ("WO", 900002, 200012, "WANG, Li", "Beijing", "CN", 0, 1, "INDIVIDUAL", 7000102),
    ("WO", 900002, 200013, "ZHANG, Wei", "Beijing", "CN", 0, 2, "INDIVIDUAL", 7000103),
    # F3: university + research body, 2 inventors
    ("FR", 900003, 300001, "UNIVERSITE DE TESTVILLE", "Testville", "FR", 1, 0, "UNIVERSITY", 7000201),
    ("FR", 900003, 300002, "CENTRE NATIONAL DE LA RECHERCHE SCIENTIFIQUE", "Paris", "FR", 2, 0, "GOV NON-PROFIT",
     7000202),
    # third known applicant (country FR) without siren: siren read from the INPI XML by p07c
    ("FR", 900003, 300005, "DELTA SOLUTIONS SARL", "Testville", "FR", 3, 0, "COMPANY", 7000205),
    ("FR", 900003, 300003, "GARCIA Luis", "Testville", "FR", 0, 1, "INDIVIDUAL", 7000203),
    ("FR", 900003, 300004, "BERNARD Sophie", "Testville", "FR", 0, 2, "INDIVIDUAL", 7000204),
    # F4: natural-person applicant (inventor rank 0) + inventor
    ("EP", 900004, 400001, "PETIT Luc", "Nantes", "FR", 1, 0, "INDIVIDUAL", 7000301),
    ("EP", 900004, 400002, "MOREAU Claire", "Nantes", "FR", 0, 1, "INDIVIDUAL", 7000302),
    ("DE", 900004, 400011, "PETIT, Luc", "Nantes", "FR", 1, 0, "INDIVIDUAL", 7000301),
    ("DE", 900004, 400012, "MOREAU, Claire", "Nantes", "FR", 0, 1, "INDIVIDUAL", 7000302),
    # F5: new family, siren from INPI
    ("FR", 900005, 500001, "BETA INDUSTRIE", "Rennes", "FR", 1, 0, "COMPANY", 7000401),
    ("FR", 900005, 500002, "LEROY Emma", "Rennes", "FR", 0, 1, "INDIVIDUAL", 7000402),
    # second applicant, new, without siren: must NOT receive BETA's (p07b, empty name key)
    ("FR", 900005, 500003, "EPSILON CONSEIL", "Rennes", "FR", 2, 0, "COMPANY", 7000403),
    # F6: manual correction
    ("FR", 900006, 600001, "GAMMA MECANIQUE", "Lille", "FR", 1, 0, "COMPANY", 7000501),
    ("FR", 900006, 600002, "ROUX Marc", "Lille", "FR", 0, 1, "INDIVIDUAL", 7000502),
    ("EP", 900006, 600011, "Gamma Mecanique", "Lille", "FR", 1, 0, "COMPANY", 7000501),
    ("EP", 900006, 600012, "Roux, Marc", "Lille", "FR", 0, 1, "INDIVIDUAL", 7000502),
    ("HU", 900006, 600021, "Gamma Mecanique", "Lille", "FR", 1, 0, "COMPANY", 7000501),
    # F7: known applicant without siren, spelled differently and at another rank in the INPI XML (no exact match)
    ("FR", 900007, 700001, "OMEGA INNOVATION", "Bordeaux", "FR", 1, 0, "COMPANY", 7000601),
    ("FR", 900007, 700002, "FAURE Julien", "Bordeaux", "FR", 0, 1, "INDIVIDUAL", 7000602),
    # F8 to F11: siren -> idref carry-over in p08c
    ("FR", 900008, 800001, "OMICRON LABS", "Lyon", "FR", 1, 0, "COMPANY", 7000701),
    ("EP", 900009, 810001, "Omicron Laboratories", "Lyon", "FR", 1, 0, "COMPANY", 7000711),
    ("EP", 900009, 810002, "SIGMA PHARMA LTD", "London", "GB", 2, 0, "COMPANY", 7000712),
    ("DE", 900010, 820001, "KAPPA ROBOTICS", "Grenoble", "FR", 1, 0, "COMPANY", 7000721),
    ("US", 900010, 820011, "KAPPA ROBOTICS", "Grenoble", "FR", 1, 0, "COMPANY", 7000721),
    ("FR", 900011, 830001, "ZETA MOTORS", "Toulouse", "FR", 1, 0, "COMPANY", 7000731),
]

PATENT_COLUMNS = ["appln_id", "appln_auth", "appln_nr", "appln_kind", "appln_filing_date", "appln_filing_year",
                   "appln_nr_epodoc", "appln_nr_original", "ipr_type", "receiving_office", "internat_appln_id",
                   "int_phase", "reg_phase", "nat_phase", "earliest_filing_date", "earliest_filing_year",
                   "earliest_filing_id", "earliest_publn_date", "earliest_publn_year", "earliest_pat_publn_id",
                   "granted", "docdb_family_id", "inpadoc_family_id", "docdb_family_size", "nb_citing_docdb_fam",
                   "nb_applicants", "nb_inventors", "key_appln_nr", "oeb", "international", "appln_publn_id",
                   "appln_publn_number", "appln_publn_date", "publn_kind", "grant_publn_id", "grant_publn_number",
                   "grant_publn_date", "ispriority", "appln_title_lg", "appln_title", "appln_abstract_lg",
                   "appln_abstract"]

PART_INIT_COLUMNS = ["person_id", "docdb_family_id", "inpadoc_family_id", "applt_seq_nr", "doc_std_name",
                      "doc_std_name_id", "earliest_filing_date", "invt_seq_nr", "name_source", "address_source",
                      "country_source", "psn_sector", "psn_id", "psn_name", "publication_number", "appln_auth",
                      "appln_id", "appln_nr", "appln_kind", "receiving_office", "key_appln_nr_person", "key_appln_nr",
                      "old_name", "country_corrected", "siren", "siret", "id_paysage", "rnsr", "grid", "sexe",
                      "id_personne", "type", "idref", "oc", "ror", "name_corrected", "category_libelle", "esri",
                      "name_clean2", "islatin", "isascii", "name_clean"]

# history (part_init_p05.csv of the previous edition) by (office, person_id): corrected values
HISTORY = {
    ("FR", 100001): dict(name_corrected="Alpha Technologies", type="pm", siren=SIREN_ALPHA, country_corrected="FR",
                         category_libelle="Entreprise", old_name="Alpha Technologies"),
    ("FR", 100002): dict(name_corrected="Jean Dupont", type="pp", sexe="M", country_corrected="FR",
                         idref="idref900000011", old_name="Jean Dupont"),
    ("FR", 100003): dict(name_corrected="Paul Martin", type="pp", sexe="M", country_corrected="FR",
                         old_name="Paul Martin"),
    # US: co-inventor's corrected name and idref carried over by rank (shift) -> removed at the "history" step
    ("US", 100023): dict(name_corrected="Jean Dupont", type="pp", sexe="M", country_corrected="FR",
                         idref="idref900000011", old_name="Jean Dupont"),
    ("US", 100022): dict(name_corrected="Paul Martin", type="pp", sexe="M", country_corrected="FR",
                         old_name="Paul Martin"),
    ("CN", 200001): dict(name_corrected="Beijing Test University", type="pm", country_corrected="CN",
                         old_name="Beijing Test University"),
    ("CN", 200002): dict(name_corrected="Li Wang", type="pp", sexe="F", country_corrected="CN", old_name="Li Wang"),
    ("CN", 200003): dict(name_corrected="Wei Zhang", type="pp", sexe="M", country_corrected="CN",
                         old_name="Wei Zhang"),
    ("FR", 300001): dict(name_corrected="Université de Testville", type="pm", siren=SIREN_UNIV,
                         country_corrected="FR", category_libelle="Université", old_name="Université de Testville"),
    ("FR", 300002): dict(name_corrected="Centre national de la recherche scientifique", type="pm",
                         siren="180089013", country_corrected="FR", category_libelle="Organisme de recherche",
                         old_name="Centre national de la recherche scientifique"),
    ("FR", 300005): dict(name_corrected="Delta Solutions", type="pm", country_corrected="FR",
                         category_libelle="Entreprise", old_name="Delta Solutions"),
    # co-inventor's old_name (old_name leak) -> emptied; name_corrected empty
    ("FR", 300003): dict(type="pp", sexe="M", country_corrected="FR", old_name="Sophie Bernard"),
    ("FR", 300004): dict(name_corrected="Sophie Bernard", type="pp", sexe="F", country_corrected="FR",
                         idref="idref900000044", old_name="Sophie Bernard"),
    ("EP", 400001): dict(name_corrected="Luc Petit", type="pp", sexe="M", country_corrected="FR",
                         old_name="Luc Petit"),
    # corrected name equal to the natural-person applicant's name: case kept
    ("EP", 400002): dict(name_corrected="Luc Petit", type="pp", sexe="M", country_corrected="FR",
                         old_name="Luc Petit"),
    ("FR", 700001): dict(name_corrected="Omega Innovation", type="pm", country_corrected="FR",
                         category_libelle="Entreprise", old_name="Omega Innovation"),
    ("FR", 800001): dict(name_corrected="Omicron Labs", type="pm", siren=SIREN_OMICRON, idref="idref900000081",
                         country_corrected="FR", category_libelle="Entreprise", old_name="Omicron Labs"),
    ("EP", 810001): dict(name_corrected="Omicron Laboratories", type="pm", siren=SIREN_OMICRON,
                         country_corrected="FR", category_libelle="Entreprise", old_name="Omicron Laboratories"),
    ("EP", 810002): dict(name_corrected="Sigma Pharma", type="pm", siren=SIREN_OMICRON, country_corrected="GB",
                         category_libelle="Entreprise", old_name="Sigma Pharma"),
    ("DE", 820001): dict(name_corrected="Kappa Robotics", type="pm", idref="idref900000101", siren=SIREN_KAPPA,
                         country_corrected="FR",
                         category_libelle="Entreprise", old_name="Kappa Robotics"),
    ("US", 820011): dict(name_corrected="Kappa Robotics", type="pm", siren=SIREN_ZETA, country_corrected="FR",
                         category_libelle="Entreprise", old_name="Kappa Robotics"),
    ("FR", 830001): dict(name_corrected="Zeta Motors", type="pm", siren=SIREN_ZETA, country_corrected="FR",
                         category_libelle="Entreprise", old_name="Zeta Motors"),
    ("FR", 600001): dict(name_corrected="Gamma Mécanique", type="pm", siren=SIREN_GAMMA, country_corrected="FR",
                         category_libelle="Entreprise", old_name="Gamma Mécanique"),
    ("FR", 600002): dict(name_corrected="Marc Roux", type="pp", sexe="M", country_corrected="FR",
                         idref="idref900000066", old_name="Marc Roux"),
}


def application_key(auth, nr):
    """as in patent.csv: office + number + kind, padded with spaces ("CN202111449433A   ")"""
    return f"{auth}{nr}A   "


def build():
    applications_rows, publications = [], {}
    for i, (fam, auth, nr, date, cpc) in enumerate(APPLICATIONS, start=1):
        appln_id = 9000000 + i
        pub = nr[-7:] if nr.isdigit() else nr  # without office, like appln_publn_number of patent.csv
        publications[(fam, auth)] = (appln_id, nr, pub)
        applications_rows.append({
            "appln_id": appln_id, "appln_auth": auth, "appln_nr": nr, "appln_kind": "A ",
            "appln_filing_date": date, "appln_filing_year": int(date[:4]), "appln_nr_epodoc": f"{auth}{nr}",
            "appln_nr_original": nr, "ipr_type": "PI", "receiving_office": "RO" if auth == "WO" else "  ",
            "internat_appln_id": 0, "int_phase": "N", "reg_phase": 0, "nat_phase": 0,
            "earliest_filing_date": min(d for f, _, _, d, _ in APPLICATIONS if f == fam),
            "earliest_filing_year": int(min(d for f, _, _, d, _ in APPLICATIONS if f == fam)[:4]),
            "earliest_filing_id": appln_id, "earliest_publn_date": date, "earliest_publn_year": int(date[:4]),
            "earliest_pat_publn_id": 80000000 + i, "granted": "N", "docdb_family_id": fam, "inpadoc_family_id": fam,
            "docdb_family_size": sum(1 for f, *_ in APPLICATIONS if f == fam), "nb_citing_docdb_fam": 0,
            "nb_applicants": sum(1 for p in PARTICIPANTS if p[1] == fam and p[0] == auth and p[6] > 0),
            "nb_inventors": sum(1 for p in PARTICIPANTS if p[1] == fam and p[0] == auth and p[7] > 0),
            "key_appln_nr": application_key(auth, nr), "oeb": int(auth == "EP"), "international": int(auth == "WO"),
            "appln_publn_id": 80000000 + i, "appln_publn_number": pub, "appln_publn_date": date, "publn_kind": "A1",
            "grant_publn_id": "", "grant_publn_number": "", "grant_publn_date": "", "ispriority": int(i == 1),
            "appln_title_lg": "fr", "appln_title": f"Dispositif synthétique {fam}", "appln_abstract_lg": "fr",
            "appln_abstract": "Résumé fictif.",
        })
    patent = pd.DataFrame(applications_rows, columns=PATENT_COLUMNS)

    tls206, tls207, hist = [], [], []
    for auth, fam, pid, name, adr, country, applt, invt, sector, psn in PARTICIPANTS:
        appln_id, nr, pub = publications[(fam, auth)]
        std_id = 600000 + psn % 1000
        tls206.append({"person_id": pid, "person_name": name, "person_name_orig_lg": "", "person_address": adr,
                       "person_ctry_code": country, "nuts": "", "nuts_level": 9, "doc_std_name_id": std_id,
                       "doc_std_name": name.upper().replace(",", ""), "psn_id": psn,
                       "psn_name": name.upper().replace(",", ""), "psn_level": 2, "psn_sector": sector,
                       "han_id": 0, "han_name": "", "han_harmonized": 0})
        tls207.append({"person_id": pid, "appln_id": appln_id, "applt_seq_nr": applt, "invt_seq_nr": invt})
        values = HISTORY.get((auth, pid))
        if values is None:
            continue
        key = application_key(auth, nr)
        row = {c: "" for c in PART_INIT_COLUMNS}
        row.update({"person_id": pid, "docdb_family_id": fam, "inpadoc_family_id": fam, "applt_seq_nr": applt,
                   "doc_std_name": name.upper(), "doc_std_name_id": std_id,
                   "earliest_filing_date": patent.loc[patent["appln_id"] == appln_id,
                                                      "earliest_filing_date"].iloc[0],
                   "invt_seq_nr": invt, "name_source": name, "address_source": adr, "country_source": country,
                   "psn_sector": sector, "psn_id": psn, "psn_name": name.upper(), "publication_number": pub,
                   "appln_auth": auth, "appln_id": appln_id, "appln_nr": nr, "appln_kind": "A ",
                   "receiving_office": "RO" if auth == "WO" else "  ",
                   "key_appln_nr_person": f"{key}_{pid}_{applt}_{invt}", "key_appln_nr": key,
                   "islatin": True, "isascii": True})
        row.update(values)
        hist.append(row)
    return patent, pd.DataFrame(tls206), pd.DataFrame(tls207), pd.DataFrame(hist, columns=PART_INIT_COLUMNS), \
        publications


SIREN_INPI = {"ALPHA TECHNOLOGIES SAS": SIREN_ALPHA, "BETA INDUSTRIE": SIREN_BETA,
              "UNIVERSITE DE TESTVILLE": SIREN_UNIV, "GAMMA MECANIQUE": SIREN_GAMMA, "DELTA SOLUTIONS SARL": SIREN_DELTA,
              "OMEGA INNOVATION SAS": luhn_siren("90000006")}


def write_inpi_xml(path: str, applicants: list) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    blocks = []
    for _, _, _, name, adr, country, applt, _, sector, _ in applicants:
        if sector == "INDIVIDUAL":
            name_xml = (f"<last-name>{name.split()[0]}</last-name>"
                        f"<first-name>{' '.join(name.split()[1:])}</first-name>"
                        "<middle-name/>")
        else:
            # empty person-name tags: p07c expects these columns even in a batch without natural persons
            name_xml = f"<orgname>{name}</orgname><last-name/><first-name/><middle-name/>"
        iid = f"<iid>{SIREN_INPI[name]}</iid>" if name in SIREN_INPI else ""
        blocks.append(f'<applicant sequence="{applt}" app-type="applicant" designation="all" data-format="original">'
                      f'<addressbook lang="fr">{name_xml}{iid}<address><address-1>{adr}</address-1>'
                      f'<city>{adr.split()[-1]}</city><postcode>75000</postcode><country>{country}</country></address>'
                      f'</addressbook></applicant>')
    with open(path, "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?><fr-patent-document><fr-bibliographic-data><parties>'
                f'<applicants>{"".join(blocks)}</applicants></parties></fr-bibliographic-data></fr-patent-document>')


def generate(root: str) -> str:
    data_dir = os.path.join(root, "data")
    os.makedirs(os.path.join(data_dir, "tls206"), exist_ok=True)
    os.makedirs(os.path.join(data_dir, "tls207"), exist_ok=True)
    os.makedirs(os.path.join(root, "sirene"), exist_ok=True)
    patent, tls206, tls207, hist, publications = build()

    def write(df, name, sep="|"):
        df.to_csv(os.path.join(data_dir, name), sep=sep, index=False, encoding="utf-8")

    write(patent, "patent.csv")
    write(tls206, "tls206/tls206_part01.csv", sep=",")
    write(tls207, "tls207/tls207_part01.csv", sep=",")
    write(hist, "part_init_p05.csv")
    shutil.copy(MODEL, os.path.join(data_dir, "model_xgb_invt.json"))

    # p06: sex cache (empty: everything goes through the simulated API)
    write(pd.DataFrame(columns=["name_corrige", "sex", "proba", "occurence", "error", "type_erreur"]),
          "sex_table.csv")
    # p06b: family CPCs (thesis / patent subject check)
    write(pd.DataFrame([(fam, "section", cpc[:4].strip(), "libellé fictif") for fam, _, _, _, cpc in APPLICATIONS]
                       + [(fam, "groupe", cpc, "libellé fictif") for fam, _, _, _, cpc in APPLICATIONS],
                       columns=["docdb_family_id", "level", "code", "libelle"]).drop_duplicates(),
          "families_technologies.csv")
    # p07b: INPI siren by publication and valid psn_ids
    _, _, pub_beta = publications[(900005, "FR")]
    write(pd.DataFrame([{"numpubli": pub_beta, "nom": "BETA INDUSTRIE", "siren": SIREN_BETA}]),
          "siren_inpi_brevet.csv")
    write(pd.DataFrame({"psn_id": ["7000001", "7000201"]}), "psn_id_valids.txt")
    # p07c: INPI XML of the FR applications (INPI/<year>/<batch>/<publication>.xml), with the applicant's siren
    for (fam, auth), (_, _, pub) in publications.items():
        if auth != "FR":
            continue
        applicants = [p for p in PARTICIPANTS if p[0] == "FR" and p[1] == fam and p[6] > 0]
        if fam == 900007:
            applicants = [("FR", fam, 0, "OMEGA INNOVATION SAS", "Bordeaux", "FR", 2, 0, "COMPANY", 0)]
        write_inpi_xml(os.path.join(data_dir, "INPI", "2023", "FR_FRNEWST36_2023_01", f"{pub}.xml"), applicants)

    # p08c: manual corrections (idref emptied for ROUX Marc, F6, in both applications)
    keys_f6 = []
    for auth in ("FR", "EP"):
        _, nr, _ = publications[(900006, auth)]
        pid, applt, invt = (600002, 0, 1) if auth == "FR" else (600012, 0, 1)
        keys_f6.append(f"{application_key(auth, nr)}_{pid}_{applt}_{invt}")
    corr = pd.DataFrame([{"isin": "|".join(keys_f6), "cols": "idref", "vals": "",
                          "commentaire": "jeu synthétique : idref retiré"}])
    with pd.ExcelWriter(os.path.join(root, "corrections_familles_brevets.xlsx"), engine="openpyxl") as w:
        corr.to_excel(w, sheet_name="corrections_familles_brevets_py", index=False)

    # p08c: Paysage records (JSON dump, one record per line)
    # two successive records with the same name (merger in 2020): successions dated in p08c
    records = [
        {"id": "Tst00", "displayName": "Université de Testville", "creationDate": "1970-01-01",
         "closureDate": "2019-12-31", "currentName": {"usualName": "Université de Testville"},
         "category": {"usualNameFr": "Université"},
         "identifiers": [{"type": "siret", "value": luhn_siren("90000007") + "00011", "active": False}]},
        {"id": "Tst01", "displayName": "Université de Testville", "creationDate": "2020-01-01",
         "currentName": {"usualName": "Université de Testville", "officialName": "Université de Testville"},
         "category": {"usualNameFr": "Université"},
         "identifiers": [{"type": "siret", "value": SIREN_UNIV + "00011", "active": True},
                         {"type": "ror", "value": "0tst00001", "active": True}],
         "relations": [{"relationTag": "structure-predecesseur", "relatedObjectId": "Tst00", "resourceId": "Tst01",
                        "startDate": "2020-01-01"}]},
    ]
    with open(os.path.join(data_dir, "dump_paysage.txt"), "w", encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    # p08c: Sirene history (Alpha's change of legal name)
    pd.DataFrame({"siren": [SIREN_ALPHA, SIREN_ALPHA, SIREN_GAMMA],
                  "dateDebut": ["2010-01-01", "2022-06-01", "2005-01-01"],
                  "denominationUniteLegale": ["ALPHA SYSTEMES", "ALPHA TECHNOLOGIES", "GAMMA MECANIQUE"]}) \
        .to_parquet(os.path.join(root, "sirene", "unites_legales_historique.parquet"), index=False)
    return data_dir

