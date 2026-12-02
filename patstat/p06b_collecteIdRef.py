#!/usr/bin/env python
# coding: utf-8

import concurrent.futures
import multiprocessing
import os
import pandas as pd
import re
import threading
from patstat import pydref as pdref
from patstat import dtypes_patstat_declaration as types
from utils import swift
from functools import partial

from patstat import parallel
from patstat.parallel import get_logger

subset_df = partial(parallel.subset_df, part=0.01)

# parsing the XML records keeps the CPU busy: the threads of one process share a single core (GIL);
# names are therefore spread over N_PROCESSES processes, each with THREADS_PER_PROCESS threads for network waits
# (100 simultaneous requests in total, as before); N_PROCESSES = 1: everything in the current process
N_PROCESSES = int(os.getenv("P06B_PROCESSES", "4"))
THREADS_PER_PROCESS = int(os.getenv("P06B_THREADS", "25"))
# spawn: each process starts empty and only receives its list of names (no copy of the participants table)
MP_CONTEXT = "spawn"

# directory where the files are
DATA_PATH = os.getenv('MOUNTED_VOLUME_TEST')

# This program harvests inventors' IdRef based on their names via the ABES API.


RESULT_COLUMNS = ["name_corrige", "idref", "statut", "erreur", "naissance", "preuve", "notes", "deces", "nom_idref",
                "prenom_idref", "tef", "disciplines_these", "nb_solr"]

# thesis subject / patent subject: a thesis is evidence only if its domain (Dewey TEF class and discipline
# title) is compatible with the CPC classes of at least one family of the (name, person_id) pair.
# Checked samples: about 28 % namesakes among IdRef proven by a single thesis (e.g. biology thesis,
# antenna patents). Compatible CPC prefixes; "*": everything
CPC_CHEM = ["C", "A61K", "A61P", "A61Q", "A01N", "B01", "B05", "B29", "B32", "B82", "H01M", "H01L", "G01N", "G03",
            "D06", "D21"]
CPC_BIO = ["C12", "C07", "C40", "A61K", "A61P", "A61Q", "G01N", "A01", "A23", "G16B", "A61B", "A61L", "B01L"]
CPC_PHYS = ["G01", "G02", "G03", "G04", "G06", "G11", "G21", "H01", "H02", "H03", "H04", "H05", "H10", "B81", "B82",
            "F21", "C23", "C30", "B23K", "A61B", "A61N", "B64G", "C01", "C04", "C08", "C09"]
CPC_ENG = ["B", "E", "F", "G", "H", "C21", "C22", "C23", "C25", "A61B", "A61F", "A61M", "A61G", "A63", "A47", "A62",
           "D"]
CPC_IT = ["G06", "G16", "H04", "G05", "G08", "G09", "G10", "G11", "H03M", "A63F", "G01"]
CPC_MED = ["A61", "A62", "C07", "C12", "G01N", "G16H", "B01L", "A63B", "C40", "A23"]
CPC_BY_DEWEY = {
    "00": CPC_IT, "50": ["*"], "51": CPC_IT + CPC_PHYS, "52": CPC_PHYS + ["B64"], "53": CPC_PHYS,
    "54": CPC_CHEM, "55": CPC_PHYS + ["E21", "E02", "G01V", "G01W", "C10", "B09", "C02", "A01"], "56": CPC_BIO,
    "57": CPC_BIO, "58": CPC_BIO + ["C05"], "59": CPC_BIO, "60": ["*"], "61": CPC_MED, "62": CPC_ENG,
    "63": ["A01", "A23", "A21", "C12", "C05", "A22", "B01"], "64": ["A23", "A21", "A47J", "C12"], "65": ["G06Q"],
    "66": CPC_CHEM + CPC_BIO, "67": ["B", "C", "D"], "68": ["*"], "69": ["E", "F24", "B28", "C04"]}
# thesis discipline title (field 328 $c, normalised): word beginnings -> CPC prefixes added
CPC_BY_DISCIPLINE = [
    (("mecanique", "genie", "ingenieur", "materiaux", "energetique", "automatique", "electronique",
      "electrotechnique", "productique", "procedes", "acoustique", "aeronautique", "robotique", "thermique"), CPC_ENG),
    (("informatique", "signal", "image", "telecommunication", "reseaux"), CPC_IT),
    (("chimi", "polymere"), CPC_CHEM),
    (("biolog", "biochim", "microbio", "genetique", "pharmac", "immunolog", "virolog", "neurosciences"), CPC_BIO),
    (("medecine", "medical", "sante"), CPC_MED),
    (("physique", "optique", "photonique", "astrophysique"), CPC_PHYS)]
# single candidate discarded by pydref for lack of a scientific thesis or engineering evidence: recovered if its
# record cites an applicant of the patents of the (name, person_id) pair
STATUS_NO_EVIDENCE = "not_found_sans_preuve"
NOTES_SEP = " || "
# legal forms and stop words removed from applicant names before searching them in the record notes
LEGAL_FORMS = re.compile(r"\b(sas|sa|sarl|sasu|gmbh|ag|inc|ltd|llc|corp|corporation|company|co|plc|bv|nv|spa|"
                               r"srl|kk|the|cie|societe|ste|group|groupe|holding)\b")

# sample check (spring2026, 100 IdRef): about 20 % wrong IdRef (namesakes), 44 % when no inventor
# is in France; IdRef is only queried for person_id with at least one row in COUNTRY
COUNTRY = "FR"
# consistency with the birth year of the record: under AGE_MIN years old at a filing -> IdRef discarded (namesake);
# over AGE_MAX years old -> IdRef kept but flagged (an elderly inventor may be the right one: born 1929, filed 2013)
AGE_MIN = 16
AGE_MAX = 90
# death (field 103 $b of the record): a first filing more than DEATH_MARGIN year(s) after death -> living namesake;
# the pairs over AGE_MAX years old of the same IdRef are then discarded too (e.g. born 1918, died 2011,
# filings 2010-2016: a younger namesake is filing)
DEATH_MARGIN = 1
NEW_COLUMNS = ["name_corrige", "person_id", "idref", "preuve", "naissance", "deces", "nom_idref",
                     "prenom_idref", "forme_idref", "annee_min", "annee_max", "tef", "disciplines_these", "nb_solr"]
CHECK_COLUMNS = ["name_corrige", "person_id", "idref", "naissance", "deces", "annee_min", "annee_max", "motif"]

# 'ingenieur' evidence alone (keyword in the record): about 39 % namesakes in the checked sample. It is only
# kept if one of these confirmations exists for the IdRef (over all its pairs): name borne by a single IdRef
# record, academic applicant, or significant word of an applicant present in the record (rule B:
# 26 correct out of 28 kept, 4 namesakes out of 12)
ACADEMIC_APPLICANTS = re.compile(
    r"\b(cnrs|inserm|inra|inrae|inria|cea|commissariat|universite|university|universitat|universidad|ecole|school|"
    r"institut|institute|centre national|recherche|research|ifp|ifpen|onera|cnes|assistance publique|hopitaux|"
    r"hopital|hospital|chu)\b")
COMMON_APPLICANT_WORDS = {"societe", "france", "francaise", "group", "groupe", "industries", "industrie",
                         "international", "systems", "systemes", "technologies", "technology", "holding", "services",
                         "europe", "engineering", "solutions", "products", "produits", "compagnie", "generale",
                         "nationale", "national", "development", "developpement"}
ENGINEER_REASON = "engineer evidence not confirmed (name borne by several records, applicants non-academic and " \
                  "absent from the record)"


def year(date):
    """year (integer) of an ISO date of the record, None if missing"""
    text = (date or "")[:4] if isinstance(date, str) else ""
    return int(text) if text.isdigit() else None


def idref_form(last, first, birth, death) -> str:
    """name form as in IdRef: Last, First (birth-death)"""
    def txt(x):
        return "" if pd.isna(x) or x in ("", None) else str(x).strip()
    def yr(x):
        x = pd.to_numeric(x, errors="coerce")
        return "" if pd.isna(x) else str(int(x))
    form = ", ".join(t for t in (txt(last), txt(first)) if t)
    if yr(birth) or yr(death):
        form += f" ({yr(birth) or '....'}-{yr(death) or '....'})"
    return form


def query(df: pd.DataFrame) -> pd.DataFrame:
    """
    queries the ABES IdRef API for each distinct name of df (column name_corrige);
    returns one row per name: name_corrige, idref (if found), statut (found, not_found, not_found_ambiguous,
    not_found_sans_preuve or erreur), erreur (exception type: timeout, HTTP error...); for a
    candidate (found or not_found_sans_preuve): naissance (year from the record), preuve (these, ingenieur) and
    record notes (fields 340 and 300, separated by NOTES_SEP)
    """
    pydref = pdref.Pydref()
    logger = get_logger(threading.current_thread().name)
    logger.info("start")
    rows = []
    for name in df["name_corrige"]:
        try:
            result = pydref.identify(name)
            candidate = result.get("status") in ("found", STATUS_NO_EVIDENCE)
            rows.append((name, result.get("idref") if candidate else None, result.get("status", "not_found"), None,
                           year(result.get("birth_date")) if candidate else None,
                           result.get("preuve") if candidate else None,
                           NOTES_SEP.join(result.get("notes") or []) if candidate else None,
                           year(result.get("death_date")) if candidate else None,
                           result.get("last_name") if candidate else None,
                           result.get("first_name") if candidate else None,
                           ",".join(result.get("tef") or []) if candidate else None,
                           NOTES_SEP.join(result.get("disciplines_these") or []) if candidate else None,
                           result.get("nb_solr") if candidate else None))
        except Exception as exc:
            # no silent failure: the name is marked as erreur, counted and retried once in collecte
            rows.append((name, None, "erreur", type(exc).__name__) + (None,) * 9)
    logger.info("end")

    return pd.DataFrame(rows, columns=RESULT_COLUMNS)


def query_batch(names: pd.DataFrame) -> pd.DataFrame:
    """a batch of names in the current process, spread over THREADS_PER_PROCESS threads"""
    res = parallel.res_futures(subset_df(names.reset_index(drop=True)), query, max_workers=THREADS_PER_PROCESS)
    return res if not res.empty else pd.DataFrame(columns=RESULT_COLUMNS)


def query_names(names: pd.DataFrame) -> pd.DataFrame:
    """parallel queries on the distinct names (N_PROCESSES processes); empty DataFrame with the right columns if
    there is no result"""
    if names.empty:
        return pd.DataFrame(columns=RESULT_COLUMNS)
    names = names.reset_index(drop=True)
    n = max(1, min(N_PROCESSES, len(names)))
    if n == 1:
        return query_batch(names)
    batches = [names.iloc[i::n] for i in range(n)]
    res = []
    with concurrent.futures.ProcessPoolExecutor(max_workers=n,
                                                mp_context=multiprocessing.get_context(MP_CONTEXT)) as executor:
        for future in concurrent.futures.as_completed([executor.submit(query_batch, b) for b in batches]):
            try:
                res.append(future.result())
            except Exception as exc:
                # a lost process: its names are counted as errors (retried in the second pass)
                print(f"p06b: a batch failed ({type(exc).__name__})", flush=True)
    lost = names.loc[~names["name_corrige"].isin(pd.concat(res)["name_corrige"] if res else [])]
    if not lost.empty:
        res.append(pd.DataFrame({"name_corrige": lost["name_corrige"], "idref": None, "statut": "erreur",
                                 "erreur": "lost batch"}))
    res = [r for r in res if not r.empty]
    return pd.concat(res, ignore_index=True) if res else pd.DataFrame(columns=RESULT_COLUMNS)


def summary(res: pd.DataFrame, title: str) -> None:
    print(f"{title}: {len(res)} names; statuses {res['statut'].value_counts().to_dict()}", flush=True)
    errors = res.loc[res["statut"] == "erreur", "erreur"].value_counts()
    if not errors.empty:
        print(f"{title}: errors by type {errors.to_dict()}", flush=True)


def pairs_to_query(part: pd.DataFrame) -> pd.DataFrame:
    """
    (name_corrige, person_id) pairs without idref, name of at least two words, person_id with at least one row
    in COUNTRY; with the first and last filing year of the pair (all rows of the pair)
    """
    without = part.loc[part["idref"].isna() & part["name_corrige"].notna()].copy()
    without["year"] = pd.to_numeric(without["earliest_filing_date"].astype(str).str[:4], errors="coerce")
    without["country_ok"] = without["country_corrected"] == COUNTRY
    pairs = (without.groupby(["name_corrige", "person_id"], dropna=False)
             .agg(country_ok=("country_ok", "any"), annee_min=("year", "min"), annee_max=("year", "max"))
             .reset_index())
    several_words = pairs["name_corrige"].str.split().str.len() > 1
    print(f"p06b: {int((several_words & ~pairs['country_ok']).sum())} (name, person_id) pairs discarded "
          f"for lack of a {COUNTRY} row", flush=True)
    return pairs.loc[several_words & pairs["country_ok"]].drop(columns="country_ok").reset_index(drop=True)


def check_age(df: pd.DataFrame):
    """
    df: pairs with idref found, naissance, annee_min, annee_max;
    returns (kept, discarded: age < AGE_MIN at first filing, to check: age > AGE_MAX at last filing);
    without birth year or filing year, no check
    """
    age_min = df["annee_min"] - df["naissance"]
    age_max = df["annee_max"] - df["naissance"]
    discarded = df.loc[age_min < AGE_MIN].assign(motif=f"under {AGE_MIN} years old at first filing")
    kept = df.loc[~(age_min < AGE_MIN)]
    to_check = kept.loc[age_max > AGE_MAX].assign(motif=f"over {AGE_MAX} years old at last filing")
    return kept, discarded, to_check


def check_death(df: pd.DataFrame):
    """
    df: pairs with idref, naissance, deces, annee_min, annee_max; returns (kept, discarded, flagged):
    discarded if the first filing follows death by more than DEATH_MARGIN year(s), and, for an IdRef that has such
    pairs, those over AGE_MAX years old at last filing; flagged: kept pairs whose last filing follows death
    """
    death = pd.to_numeric(df["deces"], errors="coerce")
    year_min = pd.to_numeric(df["annee_min"], errors="coerce")
    year_max = pd.to_numeric(df["annee_max"], errors="coerce")
    age_max = year_max - pd.to_numeric(df["naissance"], errors="coerce")
    after = year_min > death + DEATH_MARGIN
    old = df["idref"].isin(set(df.loc[after, "idref"])) & (age_max > AGE_MAX) & ~after
    discarded = pd.concat([df.loc[after].assign(motif="first filing after death"),
                           df.loc[old].assign(motif=f"over {AGE_MAX} years old, namesake filing after death")])
    kept = df.loc[~(after | old)]
    flagged = kept.loc[year_max[kept.index] > death[kept.index] + DEATH_MARGIN].assign(
        motif="filings after death")
    return kept, discarded, flagged


def compatible_cpc(tef, disciplines) -> set:
    """CPC prefixes compatible with the theses (scientific Dewey TEF classes and discipline titles)"""
    prefixes = {p for c in tef if pdref.tef_scientific(c) for p in CPC_BY_DEWEY.get(c[:2], [])}
    text = " " + " ".join(pdref.normalize(" ".join(disciplines)).split())
    for words, cpc in CPC_BY_DISCIPLINE:
        if any(f" {m}" in text for m in words):
            prefixes |= set(cpc)
    return prefixes


def subject_consistent(tef, disciplines, cpc) -> bool:
    """
    true if one of the CPC codes of the families starts with a prefix compatible with the theses; also true without
    CPC code or without a usable thesis domain (no check possible)
    """
    prefixes = compatible_cpc(tef, disciplines)
    if not prefixes or "*" in prefixes or not cpc:
        return True
    return any(code.startswith(p) for code in cpc for p in prefixes)


def cpc_by_pair(part: pd.DataFrame, pairs: pd.DataFrame) -> pd.Series:
    """CPC codes (group level, families_technologies.csv) of the families of each pair; empty if unavailable"""
    if "docdb_family_id" not in part.columns or not os.path.isfile("families_technologies.csv") or pairs.empty:
        return pd.Series(dtype=object)
    rows = part.merge(pairs[["name_corrige", "person_id"]].drop_duplicates(), on=["name_corrige", "person_id"])[
        ["name_corrige", "person_id", "docdb_family_id"]].drop_duplicates()
    families = set(rows["docdb_family_id"].astype(str))
    tech = pd.concat(ch[ch["docdb_family_id"].isin(families) & (ch["level"] == "groupe")] for ch in pd.read_csv(
        "families_technologies.csv", sep="|", dtype=str, keep_default_na=False, chunksize=500_000,
        usecols=["docdb_family_id", "level", "code"]))
    rows = rows.assign(docdb_family_id=rows["docdb_family_id"].astype(str))
    return (rows.merge(tech[["docdb_family_id", "code"]], on="docdb_family_id")
            .groupby(["name_corrige", "person_id"])["code"].agg(set))


def check_subject(df: pd.DataFrame, cpc: pd.Series):
    """
    df: pairs with preuve, tef ("540,570"), disciplines_these (separated by NOTES_SEP), notes;
    pairs proven by a thesis whose subject matches no family switch to 'ingenieur' evidence
    if the notes allow it, otherwise they are discarded; returns (kept, discarded)
    """
    def as_list(x, sep):
        return [v for v in x.split(sep) if v] if isinstance(x, str) else []
    thesis = df["preuve"] == "these"
    inconsistent = pd.Series([
        not subject_consistent(as_list(t, ","), as_list(d, NOTES_SEP), cpc.get((n, p), set())) if th else False
        for th, t, d, n, p in zip(thesis, df["tef"], df["disciplines_these"], df["name_corrige"], df["person_id"])],
        index=df.index, dtype=bool)
    engineer = pd.Series([bool(pdref.engineer_evidence(as_list(n, NOTES_SEP))) for n in df["notes"]],
                         index=df.index, dtype=bool)
    df = df.copy()
    df.loc[inconsistent & engineer, "preuve"] = "ingenieur"
    discarded = df.loc[inconsistent & ~engineer].assign(motif="thesis subject unrelated to the patents")
    return df.loc[~(inconsistent & ~engineer)], discarded


def applicant_core(name: str) -> str:
    """normalised applicant name, without legal form"""
    return " ".join(LEGAL_FORMS.sub(" ", pdref.normalize(name)).split())


def applicant_cited(notes: str, applicants) -> bool:
    """true if one of the applicants (at least 3 characters once normalised) appears as whole words in the notes"""
    if not isinstance(notes, str) or not notes:
        return False
    text = " " + " ".join(pdref.normalize(notes).split()) + " "
    return any(len(c) >= 3 and f" {c} " in text for c in {applicant_core(d) for d in applicants if isinstance(d, str)})


def applicants_by_pair(part: pd.DataFrame, pairs: pd.DataFrame) -> pd.Series:
    """applicants (part_entp.csv) of the applications of each (name_corrige, person_id) pair; empty if unavailable"""
    if "key_appln_nr" not in part.columns or not os.path.isfile("part_entp.csv") or pairs.empty:
        return pd.Series(dtype=object)
    rows = part.merge(pairs[["name_corrige", "person_id"]], on=["name_corrige", "person_id"])[
        ["name_corrige", "person_id", "key_appln_nr"]]
    keys = set(rows["key_appln_nr"])
    entp = pd.concat(ch[ch["key_appln_nr"].isin(keys)] for ch in pd.read_csv(
        "part_entp.csv", sep="|", dtype=str, keep_default_na=False, chunksize=500_000,
        usecols=["key_appln_nr", "name_corrige", "name_source"]))
    entp["applicant"] = entp["name_corrige"].where(entp["name_corrige"] != "", entp["name_source"])
    return (rows.merge(entp[["key_appln_nr", "applicant"]], on="key_appln_nr")
            .groupby(["name_corrige", "person_id"])["applicant"].agg(set))


def academic_applicant(applicants) -> bool:
    """true if one of the applicants is a research organisation, a university, a school or a hospital"""
    return any(ACADEMIC_APPLICANTS.search(pdref.normalize(d)) for d in applicants if isinstance(d, str))


def applicant_word_cited(notes: str, applicants) -> bool:
    """true if a significant word (more than 3 letters, excluding legal forms and common words) of an applicant
    appears as a whole word in the notes"""
    if not isinstance(notes, str) or not notes:
        return False
    text = set(pdref.normalize(notes).split())
    words = {m for d in applicants if isinstance(d, str) for m in applicant_core(d).split()
             if len(m) > 3 and m not in COMMON_APPLICANT_WORDS}
    return bool(words & text)


def check_engineer(df: pd.DataFrame, applicants: pd.Series):
    """
    df: pairs with preuve, notes, nb_solr; applicants: applicants by (name_corrige, person_id) pair;
    an IdRef proven only by 'ingenieur' is kept if nb_solr <= 1, if one of the applicants of its pairs is
    academic or if a word of one of its applicants appears in the record; unknown nb_solr: pair kept (check
    not applicable); returns (kept, discarded)
    """
    ing = df["preuve"] == "ingenieur"
    if not ing.any():
        return df, df.iloc[0:0].assign(motif=pd.Series(dtype=str))
    app_idref = {}
    for i, n, p in zip(df.loc[ing, "idref"], df.loc[ing, "name_corrige"], df.loc[ing, "person_id"]):
        app_idref.setdefault(i, set()).update(applicants.get((n, p), set()))
    notes_idref = df.loc[ing].groupby("idref")["notes"].first()
    nb = pd.to_numeric(df["nb_solr"], errors="coerce")
    confirmed = {i: academic_applicant(d) or applicant_word_cited(notes_idref.get(i), d) for i, d in app_idref.items()}
    ok = ~ing | nb.isna() | (nb <= 1) | df["idref"].map(confirmed).fillna(False).astype(bool)
    return df.loc[ok], df.loc[~ok].assign(motif=ENGINEER_REASON)


def merge_idref(ori, dfref):
    ori2 = ori.rename(columns={"idref": "idref_original"})
    ori2 = pd.merge(ori2, dfref, on=["person_id", "name_corrige"], how="left")

    ori2.loc[(ori2["idref_original"].isna()) & (ori2["idref"].notna()), "idref2"] = ori2.loc[
        (ori2["idref_original"].isna()) & (ori2["idref"].notna()), "idref"]

    ori2.loc[ori2["idref_original"].notna(), "idref2"] = ori2.loc[
        ori2["idref_original"].notna(), "idref_original"]

    ori2 = ori2.drop(columns=["idref_original", "idref"]).rename(columns={"idref2": "idref"})

    return ori2


def write_csv(df: pd.DataFrame, file: str, append: bool) -> None:
    """writes df; append: after the existing file (without header), for resuming errors"""
    cont = append and os.path.isfile(file)
    if cont:
        existing = pd.read_csv(file, sep="|", encoding="utf-8", dtype=str, keep_default_na=False)
        if list(existing.columns) != list(df.columns):
            # file in an older format: rewritten entirely with the union of the columns
            pd.concat([existing, df], ignore_index=True).to_csv(file, sep="|", encoding="utf-8", index=False)
            return
    df.to_csv(file, sep="|", encoding="utf-8", index=False, mode="a" if cont else "w", header=not cont)


def collecte(resume: bool = False):
    """
    resume: only queries again the names of IdRef_erreurs.csv (timeouts of a previous run), starting from
    part_individuals_p06b.csv; IdRef_nouveaux, IdRef_ecartes_age and IdRef_a_verifier are appended to, IdRef_erreurs
    and part_individuals_p06b replaced
    """
    os.chdir(DATA_PATH)
    input_file = 'part_individuals_p06b.csv' if resume else 'part_individuals.csv'
    part = pd.read_csv(input_file, sep='|', encoding="utf-8", engine="python", dtype=types.part_entp_types)

    # if os.path.isfile("IdRef_identifies.csv"):
    #     idref = pd.read_csv("IdRef_identifies.csv", sep="|", encoding="utf-8", engine="python",
    #                         dtype=types.part_entp_types)
    #     part = merge_idref(part, idref)

    # (name, person_id) pairs without idref; each distinct name is queried only once, then the result
    # is carried over to all its person_id
    pairs = pairs_to_query(part)
    if resume:
        to_resume = pd.read_csv("IdRef_erreurs.csv", sep="|", encoding="utf-8", dtype=str)["name_corrige"]
        pairs = pairs.loc[pairs["name_corrige"].isin(set(to_resume))].reset_index(drop=True)
        print(f"p06b resume: {to_resume.nunique()} names in error to resume", flush=True)
    names = pairs[["name_corrige"]].drop_duplicates().reset_index(drop=True)
    print(f"p06b: {len(pairs)} (name, person_id) pairs without idref, {len(names)} distinct names to query",
          flush=True)

    res = query_names(names)
    summary(res, "p06b first pass")
    # second pass for the names in error (timeout, rate limit, server error)
    in_error = res.loc[res["statut"] == "erreur", ["name_corrige"]]
    if not in_error.empty:
        res2 = query_names(in_error.reset_index(drop=True))
        summary(res2, "p06b second pass")
        res = pd.concat([res.loc[res["statut"] != "erreur"], res2], ignore_index=True)
    remaining = res.loc[res["statut"] == "erreur"]
    remaining.to_csv("IdRef_erreurs.csv", sep="|", encoding="utf-8", index=False)
    if not remaining.empty:
        print(f"p06b: {len(remaining)} names still in error, listed in IdRef_erreurs.csv", flush=True)

    candidates = res.loc[res["statut"].isin(["found", STATUS_NO_EVIDENCE]),
                         ["name_corrige", "idref", "statut", "naissance", "preuve", "notes", "deces", "nom_idref",
                         "prenom_idref", "tef", "disciplines_these", "nb_solr"]].drop_duplicates(
        "name_corrige")
    candidates["naissance"] = pd.to_numeric(candidates["naissance"], errors="coerce")
    df_futures = pairs.merge(candidates, on="name_corrige", how="inner")

    # confirmation by a patent applicant cited in the record (employer, laboratory, university):
    # strongest evidence; also recovers the candidates discarded for lack of evidence
    applicants = applicants_by_pair(part, df_futures)
    keys = list(zip(df_futures["name_corrige"], df_futures["person_id"]))
    cited = pd.Series([applicant_cited(n, applicants.get(k, set())) for n, k in zip(df_futures["notes"], keys)],
                      index=df_futures.index, dtype=bool)
    df_futures.loc[cited, "preuve"] = "deposant"
    recovered = cited & (df_futures["statut"] == STATUS_NO_EVIDENCE)
    df_futures = df_futures.loc[(df_futures["statut"] == "found") | recovered]
    print(f"p06b: {int((candidates['statut'] == 'found').sum())} names found; {len(df_futures)} "
          f"(name, person_id) pairs, of which {int(cited.sum())} confirmed by an applicant cited in the record and "
          f"{int(recovered.sum())} recovered that way; birth year known for "
          f"{int(df_futures['naissance'].notna().sum())} pairs", flush=True)

    # thesis subject / patent subject (pairs confirmed by an applicant are no longer under 'these' evidence)
    df_futures, discarded_subject = check_subject(df_futures, cpc_by_pair(part, df_futures))
    write_csv(discarded_subject[CHECK_COLUMNS + ["tef", "disciplines_these"]], "IdRef_ecartes_sujet.csv", resume)
    print(f"p06b: {len(discarded_subject)} pairs discarded (thesis unrelated to the patents, "
          f"IdRef_ecartes_sujet.csv)", flush=True)

    # 'ingenieur' evidence alone: confirmed by a unique name in IdRef or by the applicants
    df_futures, discarded_eng = check_engineer(df_futures, applicants)
    write_csv(discarded_eng[CHECK_COLUMNS], "IdRef_ecartes_ingenieur.csv", resume)
    print(f"p06b: {len(discarded_eng)} pairs discarded (engineer evidence not confirmed, IdRef_ecartes_ingenieur.csv)",
          flush=True)

    df_futures, discarded, to_check = check_age(df_futures)
    df_futures, discarded_death, flagged = check_death(df_futures)
    to_check = pd.concat([to_check.loc[to_check.index.isin(df_futures.index)], flagged])
    columns = CHECK_COLUMNS
    write_csv(discarded[columns], "IdRef_ecartes_age.csv", resume)
    write_csv(discarded_death[columns], "IdRef_ecartes_deces.csv", resume)
    write_csv(to_check[columns], "IdRef_a_verifier.csv", resume)
    print(f"p06b: {len(discarded_death)} pairs discarded (filings after death, IdRef_ecartes_deces.csv)", flush=True)
    print(f"p06b: {len(discarded)} pairs discarded (under {AGE_MIN} years old, IdRef_ecartes_age.csv), "
          f"{len(to_check)} flagged (over {AGE_MAX} years old, IdRef_a_verifier.csv), "
          f"{len(df_futures)} pairs receive an idref", flush=True)
    print(f"p06b: evidence {df_futures['preuve'].fillna('(none)').value_counts().to_dict()}", flush=True)
    # IdRef assigned by this collection, with their evidence (deposant > these > ingenieur): confidence level
    df_futures = df_futures.assign(forme_idref=[idref_form(*v) for v in zip(
        df_futures["nom_idref"], df_futures["prenom_idref"], df_futures["naissance"], df_futures["deces"])])
    write_csv(df_futures[NEW_COLUMNS], "IdRef_nouveaux.csv", resume)
    df_futures = df_futures[["name_corrige", "person_id", "idref"]]

    part2 = merge_idref(part, df_futures)

    # idref known after the collection (part2), to reuse them in the next run
    idref_identifies = pd.DataFrame(
        part2.loc[
            (part2["idref"].notna()) & (part2["name_corrige"].notna()), ["name_corrige",
                                                                        "person_id", "idref"]].drop_duplicates())

    idref_identifies.to_csv("IdRef_identifies.csv", sep="|", encoding="utf-8", index=False)
    swift.upload_object('patstat', 'IdRef_identifies.csv')

    part2.to_csv('part_individuals_p06b.csv', sep='|', index=False)
    swift.upload_object('patstat', 'part_individuals_p06b.csv')

def read_record(idref: str) -> tuple:
    """(idref, last name, first name, birth, death) from the IdRef record; raises the network error"""
    pydref = pdref.Pydref()
    notice = pydref.get_idref_notice(idref.replace("idref", ""))
    if not notice:
        return idref, None, None, None, None
    soup = pdref.BeautifulSoup(notice, "lxml")
    name = pydref.get_name_from_idref_notice(soup)
    birth, death = pydref.get_birth_and_death_date_from_idref_notice(soup)
    return idref, name.get("last_name"), name.get("first_name"), year(birth), year(death)


def read_records(idrefs: list, threads: int = 24) -> pd.DataFrame:
    """records of several IdRef in parallel, two passes; the IdRef still in error are missing"""
    columns = ["idref", "nom_idref", "prenom_idref", "naissance", "deces"]
    read, remaining = [], list(idrefs)
    for pass_nr in (1, 2):
        errors = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=threads) as executor:
            futures = {executor.submit(read_record, i): i for i in remaining}
            for future in concurrent.futures.as_completed(futures):
                try:
                    read.append(future.result())
                except Exception:
                    errors.append(futures[future])
        print(f"p06b enrichment, pass {pass_nr}: {len(remaining) - len(errors)} records read, "
              f"{len(errors)} errors", flush=True)
        remaining = errors
        if not remaining:
            break
    return pd.DataFrame(read, columns=columns)


def enrich():
    """
    completes IdRef_nouveaux.csv (earlier runs): last name, first name and name form as in IdRef, birth and death
    read from the records; applies the death check: discarded pairs (IdRef_ecartes_deces.csv) lose
    their idref in part_individuals_p06b.csv and IdRef_identifies.csv; IdRef_a_verifier.csv is updated
    """
    os.chdir(DATA_PATH)
    nv = pd.read_csv("IdRef_nouveaux.csv", sep="|", encoding="utf-8", dtype=str, keep_default_na=False)
    for c in NEW_COLUMNS:
        if c not in nv.columns:
            nv[c] = ""
    to_read = sorted(set(nv.loc[nv["forme_idref"] == "", "idref"]))
    print(f"p06b enrichment: {nv['idref'].nunique()} IdRef, {len(to_read)} records to read", flush=True)
    records = read_records(to_read).set_index("idref")
    read = nv["idref"].isin(records.index)
    for c in ["nom_idref", "prenom_idref", "naissance", "deces"]:
        values = nv.loc[read, "idref"].map(records[c])
        nv.loc[read, c] = values.map(lambda x: "" if pd.isna(x) else (str(int(x)) if isinstance(x, float) else str(x)))
    nv.loc[read, "forme_idref"] = [idref_form(*v) for v in zip(
        nv.loc[read, "nom_idref"], nv.loc[read, "prenom_idref"], nv.loc[read, "naissance"], nv.loc[read, "deces"])]

    kept, discarded, flagged = check_death(nv)
    discarded[CHECK_COLUMNS].to_csv("IdRef_ecartes_deces.csv", sep="|", encoding="utf-8", index=False)
    kept[NEW_COLUMNS].to_csv("IdRef_nouveaux.csv", sep="|", encoding="utf-8", index=False)
    if os.path.isfile("IdRef_a_verifier.csv"):
        av = pd.read_csv("IdRef_a_verifier.csv", sep="|", encoding="utf-8", dtype=str, keep_default_na=False)
    else:
        av = pd.DataFrame(columns=CHECK_COLUMNS)
    key = ["name_corrige", "person_id", "idref"]
    removed = set(map(tuple, discarded[key].values))
    av = av.loc[[t not in removed for t in map(tuple, av[key].values)]]
    av = av.drop(columns=[c for c in ["deces"] if c in av.columns]).merge(
        kept[key + ["deces"]], on=key, how="left")
    av = pd.concat([av, flagged]).drop_duplicates(key + ["motif"])
    av.reindex(columns=CHECK_COLUMNS).to_csv("IdRef_a_verifier.csv", sep="|", encoding="utf-8", index=False)
    print(f"p06b enrichment: {len(discarded)} pairs discarded (filings after death), {len(flagged)} flagged, "
          f"{discarded['idref'].nunique()} IdRef concerned", flush=True)

    remove_idref(removed)


def remove_idref(removed: set) -> None:
    """
    removes the idref of the (name_corrige, person_id, idref) pairs from part_individuals_p06b.csv (read and
    rewritten in chunks, without changing the other values) and from IdRef_identifies.csv
    """
    key = ["name_corrige", "person_id", "idref"]
    if removed:
        temp = "part_individuals_p06b.csv.tmp"
        n_removed = 0
        for i, ch in enumerate(pd.read_csv("part_individuals_p06b.csv", sep="|", dtype=str, keep_default_na=False,
                                           chunksize=500_000)):
            mask = [t in removed for t in zip(ch["name_corrige"], ch["person_id"], ch["idref"])]
            n_removed += sum(mask)
            ch.loc[mask, "idref"] = ""
            ch.to_csv(temp, sep="|", index=False, mode="w" if i == 0 else "a", header=i == 0)
        os.replace(temp, "part_individuals_p06b.csv")
        ident = pd.read_csv("IdRef_identifies.csv", sep="|", encoding="utf-8", dtype=str, keep_default_na=False)
        ident = ident.loc[[t not in removed for t in map(tuple, ident[key].values)]]
        ident.to_csv("IdRef_identifies.csv", sep="|", encoding="utf-8", index=False)
        print(f"p06b enrichment: idref removed from {n_removed} rows of part_individuals_p06b.csv", flush=True)


def read_theses(idrefs: list, threads: int = 24) -> pd.DataFrame:
    """Dewey TEF classes and disciplines of the theses of each IdRef (two passes); IdRef in error are missing"""
    def one(idref):
        theses = pdref.Pydref().author_theses(idref.replace("idref", ""))
        return (idref, ",".join(sorted({c for t in theses for c in t["tef"]})),
                NOTES_SEP.join(sorted({x for t in theses for x in t["disciplines"]})))
    read, remaining = [], list(idrefs)
    for pass_nr in (1, 2):
        errors = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=threads) as executor:
            futures = {executor.submit(one, i): i for i in remaining}
            for future in concurrent.futures.as_completed(futures):
                try:
                    read.append(future.result())
                except Exception:
                    errors.append(futures[future])
        print(f"p06b subject, pass {pass_nr}: theses of {len(remaining) - len(errors)} IdRef read, "
              f"{len(errors)} errors", flush=True)
        remaining = errors
        if not remaining:
            break
    return pd.DataFrame(read, columns=["idref", "tef", "disciplines_these"])


def record_notes(idrefs: list, threads: int = 24) -> pd.Series:
    """notes (fields 340 and 300) of the records, joined by NOTES_SEP; IdRef in error are missing"""
    def one(idref):
        pydref = pdref.Pydref()
        notice = pydref.get_idref_notice(idref.replace("idref", ""))
        soup = pdref.BeautifulSoup(notice or "<r/>", "lxml")
        return idref, NOTES_SEP.join(pydref.get_description_from_idref_notice(soup)
                                     + pydref.get_notes_from_idref_notice(soup))
    res = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=threads) as executor:
        for future in concurrent.futures.as_completed([executor.submit(one, i) for i in idrefs]):
            try:
                i, n = future.result()
                res[i] = n
            except Exception:
                pass
    return pd.Series(res, dtype=object)


def check_subject_existing():
    """
    applies the thesis / patents subject check to the IdRef already assigned (IdRef_nouveaux.csv) proven by a
    thesis: reading the theses, CPC of the families, record notes for the inconsistent ones ('ingenieur' fallback);
    discarded pairs go to IdRef_ecartes_sujet.csv and are removed from part_individuals_p06b.csv and
    IdRef_identifies.csv
    """
    os.chdir(DATA_PATH)
    nv = pd.read_csv("IdRef_nouveaux.csv", sep="|", encoding="utf-8", dtype=str, keep_default_na=False)
    for c in NEW_COLUMNS:
        if c not in nv.columns:
            nv[c] = ""
    thesis = nv["preuve"] == "these"
    to_read = sorted(set(nv.loc[thesis & (nv["tef"] == ""), "idref"]))
    print(f"p06b subject: {int(thesis.sum())} pairs proven by a thesis, {nv.loc[thesis, 'idref'].nunique()} IdRef, "
          f"{len(to_read)} to read", flush=True)
    if to_read:
        read = read_theses(to_read).set_index("idref")
        m = nv["idref"].isin(read.index)
        nv.loc[m, "tef"] = nv.loc[m, "idref"].map(read["tef"])
        nv.loc[m, "disciplines_these"] = nv.loc[m, "idref"].map(read["disciplines_these"])
    part = pd.read_csv("part_individuals_p06b.csv", sep="|", dtype=str, keep_default_na=False,
                       usecols=["name_corrige", "person_id", "docdb_family_id"])
    cpc = cpc_by_pair(part, nv.loc[thesis])
    del part
    # notes read only for the inconsistent pairs ('ingenieur' fallback)
    nv["notes"] = ""
    without_notes, _ = check_subject(nv, cpc)
    to_note = sorted(set(nv.loc[~nv.index.isin(without_notes.index), "idref"]))
    print(f"p06b subject: {len(to_note)} inconsistent IdRef, reading their notes", flush=True)
    nv["notes"] = nv["idref"].map(record_notes(to_note)).fillna("")
    kept, discarded = check_subject(nv, cpc)
    discarded[CHECK_COLUMNS + ["tef", "disciplines_these"]].to_csv(
        "IdRef_ecartes_sujet.csv", sep="|", encoding="utf-8", index=False)
    kept[NEW_COLUMNS].to_csv("IdRef_nouveaux.csv", sep="|", encoding="utf-8", index=False)
    switched = int(((kept["preuve"] == "ingenieur") & thesis[kept.index]).sum())
    print(f"p06b subject: {len(discarded)} pairs discarded ({discarded['idref'].nunique()} IdRef), {switched} kept "
          f"thanks to the notes (ingenieur evidence)", flush=True)
    remove_idref(set(map(tuple, discarded[["name_corrige", "person_id", "idref"]].values)))


def solr_count_by_name(names: list, threads: int = 24) -> pd.Series:
    """number of IdRef records matching each name (same Solr query as the collection), two passes;
    names in error are missing"""
    def one(name):
        res = pdref.Pydref().query(name)
        return name, res.get("response", {}).get("numFound")
    read, remaining = {}, list(names)
    for pass_nr in (1, 2):
        errors = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=threads) as executor:
            futures = {executor.submit(one, n): n for n in remaining}
            for future in concurrent.futures.as_completed(futures):
                try:
                    n, v = future.result()
                    read[n] = v
                except Exception:
                    errors.append(futures[future])
        print(f"p06b engineer, pass {pass_nr}: {len(remaining) - len(errors)} names counted, {len(errors)} errors",
              flush=True)
        remaining = errors
        if not remaining:
            break
    return pd.Series(read, dtype=object)


def check_engineer_existing():
    """
    applies check_engineer to the IdRef already assigned (IdRef_nouveaux.csv) proven by 'ingenieur': Solr
    count of the names, record notes, applicants of the applications; discarded pairs go to
    IdRef_ecartes_ingenieur.csv and are removed from part_individuals_p06b.csv and IdRef_identifies.csv
    """
    os.chdir(DATA_PATH)
    nv = pd.read_csv("IdRef_nouveaux.csv", sep="|", encoding="utf-8", dtype=str, keep_default_na=False)
    for c in NEW_COLUMNS:
        if c not in nv.columns:
            nv[c] = ""
    ing = nv["preuve"] == "ingenieur"
    subset = nv.loc[ing]
    print(f"p06b engineer: {len(subset)} pairs, {subset['idref'].nunique()} IdRef, "
          f"{subset['name_corrige'].nunique()} names", flush=True)
    to_count = sorted(set(subset.loc[subset["nb_solr"] == "", "name_corrige"]))
    if to_count:
        nbs = solr_count_by_name(to_count)
        m = ing & (nv["nb_solr"] == "")
        nv.loc[m, "nb_solr"] = nv.loc[m, "name_corrige"].map(nbs).fillna("").astype(str)
    notes = record_notes(sorted(set(subset["idref"])))
    nv["notes"] = nv["idref"].map(notes).fillna("")
    part = pd.read_csv("part_individuals_p06b.csv", sep="|", dtype=str, keep_default_na=False,
                       usecols=["name_corrige", "person_id", "key_appln_nr"])
    applicants = applicants_by_pair(part, nv.loc[ing, ["name_corrige", "person_id"]].drop_duplicates())
    del part
    kept, discarded = check_engineer(nv, applicants)
    discarded[CHECK_COLUMNS + ["nb_solr"]].to_csv("IdRef_ecartes_ingenieur.csv", sep="|", encoding="utf-8",
                                                      index=False)
    kept[NEW_COLUMNS].to_csv("IdRef_nouveaux.csv", sep="|", encoding="utf-8", index=False)
    print(f"p06b engineer: {len(discarded)} pairs discarded ({discarded['idref'].nunique()} IdRef), "
          f"{int((kept['preuve'] == 'ingenieur').sum())} kept", flush=True)
    remove_idref(set(map(tuple, discarded[["name_corrige", "person_id", "idref"]].values)))
