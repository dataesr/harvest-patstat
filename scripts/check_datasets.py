"""
Quality checks of the datasets produced by harvest-patstat. Only aggregated counts are printed (no row values).

usage:
    python scripts/check_datasets.py DATA_DIR [--files patent.csv part_p08.csv ...]
                                     [--save summary.json] [--compare previous_summary.json] [--max-drop 0.02]

Checks:
- every file: expected columns, rows, fill rate and number of distinct values per column, duplicated rows,
  constant columns, spaces at the start/end, double encoding (mojibake), control characters, "nan"/"None" strings;
- per file (SPECS): unique keys, mandatory columns, formats (regex, multi-valued ids separated by ",, "),
  allowed values, dates (YYYY-MM-DD, range), SIREN/SIRET check digit, rules between columns of a row;
- between files (REFS): every key of a file exists in another one (applications, families, participants);
- with --compare: rows, distinct keys and filled values that fall by more than --max-drop since the previous run.

Large files are read by chunks; keys are kept as 64-bit hashes. Exit code 1 if an error-level check fails.
"""
import argparse
import datetime
import json
import os
import re
import sys

import numpy as np
import pandas as pd

ERROR, WARNING = "ERROR", "WARNING"
MULTI_SEP = ",, "
CHUNKSIZE = 500_000
TODAY = datetime.date.today().isoformat()
MAX_DATE = f"{datetime.date.today().year + 1}-12-31"
MIN_DATE = "1850-01-01"
UNKNOWN_DATE = "9999-12-31"  # PATSTAT value for an unknown date

# columns with free text: no distinct count (memory), text checks only
TEXT_COLUMNS = re.compile(r"title|abstract|name|address|libelle|adress|ville|city")
RE_MOJIBAKE = re.compile(r"Ã[\x80-\xbf©¨§ª«´¢®¯¹¼½¶]|â€|Â[\xa0-\xbf]|�")
RE_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
RE_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
NULL_STRINGS = {"nan", "NaN", "None", "NULL", "null", "<NA>", "NaT"}

COUNTRY_FILE = os.path.join(os.path.dirname(__file__), "..", "patstat", "participants", "data", "country_iso.csv")
COUNTRIES = None
if os.path.exists(COUNTRY_FILE):
    COUNTRIES = set(pd.read_csv(COUNTRY_FILE, comment="#", dtype=str, keep_default_na=False)["iso2"])

IDS = {
    "siren": r"^\d{9}$",
    "siret": r"^\d{14}$",
    "id_paysage": r"^[0-9A-Za-z]{5}$",
    "idref": r"^idref\d{8}[\dX]$",
    "ror": r"^0[a-z0-9]{6}\d{2}$",
    "grid": r"^grid\.\d+\.[0-9a-f]+$",
    "rnsr": r"^\d{9}[A-Z]$",
}
# PATSTAT codes outside ISO: regional offices and former countries
REGIONAL_FORMER_CODES = {"EP", "EM", "EA", "WO", "AP", "OA", "GC", "DD", "SU", "YU", "CS", "BU"}
YN = {"Y", "N"}
BOOL01 = {"0", "1"}


def luhn_ok(v: str) -> bool:
    """Luhn check digit (SIREN, SIRET) of a string of digits"""
    t = 0
    for i, ch in enumerate(reversed(v)):
        d = int(ch) * (2 if i % 2 else 1)
        t += d - 9 if d > 9 else d
    return t % 10 == 0


def single(s: pd.Series) -> pd.Series:
    """non-null values without the multi-value separator"""
    return s.notna() & ~s.fillna("").str.contains(MULTI_SEP, regex=False)


def num(s):
    return pd.to_numeric(s, errors="coerce")


# --- rules between the columns of a row: (label, severity, columns, function returning the rows in error) ---
def _key_consistent(d):
    return d["key_appln_nr"] != d["appln_auth"] + d["appln_nr"] + d["appln_kind"] + d["receiving_office"].fillna("")


def _person_key_consistent(d):
    prefix = d["key_appln_nr"] + "_" + d["person_id"] + "_"
    return ~pd.Series([k.startswith(p) for k, p in zip(d["key_appln_nr_person"].fillna(""), prefix.fillna(""))],
                      index=d.index)


def _siret_siren(d):
    ok = single(d["siren"]) & single(d["siret"])
    return ok & (d["siret"].str[:9] != d["siren"])


CPC_LEVELS = {"section": r"^[A-HY]$", "classe": r"^[A-HY]\d\d$", "ss_classe": r"^[A-HY]\d\d[A-Z]$",
              "groupe": r"^[A-HY]\d\d[A-Z]\d+/\d+$"}


def _cpc_level(d):
    ok = pd.Series(False, index=d.index)
    for level, rx in CPC_LEVELS.items():
        m = d["level"] == level
        ok[m] = d.loc[m, "code"].fillna("").str.match(rx).astype(bool)
    return ~ok.astype(bool)


PART_SPEC = dict(
    columns=["key_appln_nr_person", "key_appln_nr", "person_id", "docdb_family_id", "type", "country_corrected",
             "siren", "siret", "id_paysage", "idref", "ror", "grid", "sexe", "id_personne"],
    unique=[("key_appln_nr_person",), ("id_personne",)],
    not_null=["key_appln_nr_person", "key_appln_nr", "person_id", "docdb_family_id", "type"],
    values={"type": {"pp", "pm"}, "islatin": {"True", "False"}, "sexe": {"M", "F"}},
    countries=["country_corrected", "country_source"],
    formats={**IDS, "person_id": r"^\d+$", "docdb_family_id": r"^\d+$",
             "key_appln_nr_person": r"^[A-Z]{2}\S.*_\d+_\d+_\d+$"},
    multi=list(IDS),
    luhn=["siren", "siret"],
    dates=["earliest_filing_date"],
    spaces_ok=["key_appln_nr", "key_appln_nr_person", "id_personne", "country_source", "country_corrected"],
    rows=[
        ("key_appln_nr_person = key_appln_nr_person_id_...", ERROR,
         ["key_appln_nr_person", "key_appln_nr", "person_id"], _person_key_consistent),
        ("sexe filled for a legal person (pm)", WARNING, ["type", "sexe"],
         lambda d: (d["type"] == "pm") & d["sexe"].notna()),
        ("siren filled for a natural person (pp)", WARNING, ["type", "siren"],
         lambda d: (d["type"] == "pp") & d["siren"].notna()),
        ("id_paysage filled for a natural person (pp)", WARNING, ["type", "id_paysage"],
         lambda d: (d["type"] == "pp") & d["id_paysage"].notna()),
        ("siret does not start with the siren", WARNING, ["siren", "siret"], _siret_siren),
    ],
)

SPECS = {
    "patent_scope.csv": dict(
        unique=[("appln_id",)],
        not_null=["appln_id", "docdb_family_id", "key_appln_nr"],
        formats={"appln_id": r"^\d+$", "docdb_family_id": r"^\d+$"},
        dates=["appln_filing_date", "earliest_filing_date", "earliest_publn_date"],
        spaces_ok=["key_appln_nr", "appln_kind", "receiving_office"],
    ),
    "docdb_family_scope.csv": dict(unique=[("docdb_family_id",)], not_null=["docdb_family_id"],
                                   formats={"docdb_family_id": r"^\d+$"}),
    "titles.csv": dict(unique=[("appln_id",)], not_null=["appln_id", "appln_title"],
                       formats={"appln_title_lg": r"^[a-z]{2}$"}),
    "abstracts.csv": dict(unique=[("appln_id",)], not_null=["appln_id", "appln_abstract"],
                          formats={"appln_abstract_lg": r"^[a-z]{2}$"}),
    "publications.csv": dict(
        unique=[("pat_publn_id",)],
        not_null=["pat_publn_id", "appln_id", "publn_date"],
        values={"publn_first_grant": YN},
        dates=["publn_date"],
        spaces_ok=["publn_kind", "publn_lg"],
    ),
    "patent.csv": dict(
        columns=["appln_id", "appln_auth", "appln_nr", "appln_kind", "appln_filing_date", "docdb_family_id",
                 "key_appln_nr", "granted", "appln_title", "appln_abstract"],
        unique=[("appln_id",), ("key_appln_nr",)],
        not_null=["appln_id", "appln_auth", "appln_nr", "docdb_family_id", "key_appln_nr", "appln_filing_date"],
        values={"granted": YN, "int_phase": YN, "reg_phase": BOOL01, "nat_phase": BOOL01, "oeb": BOOL01,
                "international": BOOL01, "ispriority": BOOL01, "ipr_type": {"PI", "UM", "DP"}},
        formats={"appln_id": r"^\d+$", "docdb_family_id": r"^\d+$", "appln_auth": r"^[A-Z]{2}$",
                 "appln_filing_year": r"^\d{4}$", "earliest_filing_year": r"^\d{4}$",
                 "nb_applicants": r"^\d+$", "nb_inventors": r"^\d+$",
                 "appln_title_lg": r"^[a-z]{2}$", "appln_abstract_lg": r"^[a-z]{2}$"},
        dates=["appln_filing_date", "earliest_filing_date", "earliest_publn_date", "appln_publn_date",
               "grant_publn_date"],
        spaces_ok=["key_appln_nr", "appln_kind", "receiving_office", "publn_kind"],
        rows=[
            ("key_appln_nr = appln_auth + appln_nr + appln_kind + receiving_office", ERROR,
             ["key_appln_nr", "appln_auth", "appln_nr", "appln_kind", "receiving_office"], _key_consistent),
            ("appln_filing_year differs from appln_filing_date", ERROR, ["appln_filing_year", "appln_filing_date"],
             lambda d: d["appln_filing_date"].notna() & (d["appln_filing_year"] != d["appln_filing_date"].str[:4])),
            ("earliest_filing_date after appln_filing_date", WARNING, ["earliest_filing_date", "appln_filing_date"],
             lambda d: d["earliest_filing_date"].notna() & d["appln_filing_date"].notna()
             & (d["earliest_filing_date"].fillna("") > d["appln_filing_date"].fillna(""))),
            ("granted = Y without grant publication", WARNING, ["granted", "grant_publn_id"],
             lambda d: (d["granted"] == "Y") & d["grant_publn_id"].isna()),
            ("int_phase = Y and international = 0, or the opposite", WARNING, ["int_phase", "international"],
             lambda d: (d["int_phase"] == "Y") != (d["international"] == "1")),
            ("neither title nor abstract", WARNING, ["appln_title", "appln_abstract"],
             lambda d: d["appln_title"].isna() & d["appln_abstract"].isna()),
        ],
    ),
    "families.csv": dict(
        columns=["docdb_family_id", "inpadoc_family_id", "is_granted", "title_default", "abstract_default"],
        unique=[("docdb_family_id",)],
        not_null=["docdb_family_id", "inpadoc_family_id"],
        values={"is_oeb": BOOL01, "is_international": BOOL01, "is_granted": BOOL01},
        formats={"docdb_family_id": r"^\d+$", "inpadoc_family_id": r"^\d+$", "patents_count": r"^\d+$",
                 "design_patents_count": r"^\d+$", "utility_models_count": r"^\d+$",
                 "title_default_language": r"^[a-z]{2}$", "abstract_default_language": r"^[a-z]{2}$"},
        dates=["earliest_publn_date", "earliest_application_date", "date_first_granted"],
        rows=[
            ("no patent, utility model or design in the family", ERROR,
             ["patents_count"],
             lambda d: sum(num(d[c]).fillna(0) for c in ("patents_count", "utility_models_count",
                                                                 "design_patents_count") if c in d) < 1),
            ("is_granted = 1 without date_first_granted, or the opposite", WARNING,
             ["is_granted", "date_first_granted"],
             lambda d: (d["is_granted"] == "1") != d["date_first_granted"].notna()),
            ("no title (en, fr, default)", WARNING, ["title_en", "title_fr", "title_default"],
             lambda d: d["title_en"].isna() & d["title_fr"].isna() & d["title_default"].isna()),
            ("no abstract (en, fr, default)", WARNING, ["abstract_en", "abstract_fr", "abstract_default"],
             lambda d: d["abstract_en"].isna() & d["abstract_fr"].isna() & d["abstract_default"].isna()),
        ],
    ),
    "families_technologies.csv": dict(
        unique=[("docdb_family_id", "level", "code")],
        not_null=["docdb_family_id", "level", "code"],
        values={"level": {"section", "classe", "ss_classe", "groupe"}},
        rows=[("code format differs from its level", WARNING, ["level", "code"], _cpc_level)],
    ),
    "part_p08.csv": PART_SPEC,
    "part_p08_harmonise.csv": PART_SPEC,
    "participants.csv": dict(
        unique=[("key_appln_nr_person",)],
        not_null=["key_appln_nr", "key_appln_nr_person", "id_personne", "type"],
        values={"type": {"pp", "pm"}, "sexe": {"M", "F"}},
        countries=["country_corrected", "country_source"],
        spaces_ok=["key_appln_nr", "key_appln_nr_person", "id_personne", "country_source", "country_corrected"],
        rows=[("sexe filled for a legal person (pm)", WARNING, ["type", "sexe"],
               lambda d: (d["type"] == "pm") & d["sexe"].notna())],
    ),
    "role.csv": dict(unique=[("key_appln_nr_person", "role")], not_null=["key_appln_nr_person", "role"],
                     values={"role": {"dep", "inv"}}, spaces_ok=["key_appln_nr_person"]),
    "sex_table.csv": dict(unique=[("name_corrige",)], not_null=["name_corrige"], values={"sex": {"M", "F"}}),
}

# (child file, child columns, parent file, parent columns, severity): every child key must exist in the parent
REFS = [
    ("patent.csv", ("appln_id",), "patent_scope.csv", ("appln_id",), ERROR),
    ("patent.csv", ("docdb_family_id",), "docdb_family_scope.csv", ("docdb_family_id",), ERROR),
    ("patent.csv", ("docdb_family_id",), "families.csv", ("docdb_family_id",), ERROR),
    ("families.csv", ("docdb_family_id",), "patent.csv", ("docdb_family_id",), ERROR),
    ("families_technologies.csv", ("docdb_family_id",), "families.csv", ("docdb_family_id",), ERROR),
    ("families.csv", ("docdb_family_id",), "families_technologies.csv", ("docdb_family_id",), WARNING),
    ("titles.csv", ("appln_id",), "patent_scope.csv", ("appln_id",), ERROR),
    ("abstracts.csv", ("appln_id",), "patent_scope.csv", ("appln_id",), ERROR),
    ("publications.csv", ("appln_id",), "patent_scope.csv", ("appln_id",), ERROR),
    ("participants.csv", ("key_appln_nr",), "patent.csv", ("key_appln_nr",), ERROR),
    ("patent.csv", ("key_appln_nr",), "participants.csv", ("key_appln_nr",), WARNING),
    ("role.csv", ("key_appln_nr_person",), "participants.csv", ("key_appln_nr_person",), ERROR),
    ("participants.csv", ("key_appln_nr_person",), "role.csv", ("key_appln_nr_person",), ERROR),
    ("part_p08.csv", ("key_appln_nr",), "patent.csv", ("key_appln_nr",), ERROR),
    ("patent.csv", ("key_appln_nr",), "part_p08.csv", ("key_appln_nr",), WARNING),
    ("part_p08.csv", ("key_appln_nr", "docdb_family_id"), "patent.csv", ("key_appln_nr", "docdb_family_id"), ERROR),
    ("part_p08_harmonise.csv", ("key_appln_nr_person",), "part_p08.csv", ("key_appln_nr_person",), ERROR),
    ("part_p08.csv", ("key_appln_nr_person",), "part_p08_harmonise.csv", ("key_appln_nr_person",), ERROR),
]


class Report:
    def __init__(self):
        self.lines = []

    def add(self, severity, file, label, n, total=None):
        if n:
            pct = f" ({100 * n / total:.3g} %)" if total else ""
            self.lines.append((severity, file, f"{label}: {n:,}{pct}"))

    def errors(self):
        return sum(1 for s, _, _ in self.lines if s == ERROR)


def hashes(df, cols):
    """64-bit hash of the key (rows with a null value in the key are left out)"""
    sub = df[list(cols)].dropna()
    return pd.util.hash_pandas_object(sub, index=False).values


def check_file(path, spec, key_sets, report):
    name = os.path.basename(path)
    spec = spec or {}
    values = spec.get("values", {})
    formats = {c: re.compile(r) for c, r in spec.get("formats", {}).items()}
    multi = set(spec.get("multi", []))
    spaces_ok = set(spec.get("spaces_ok", []))
    stats = None
    keys = {k: [] for k in key_sets}
    row_hashes = []
    rows = 0
    counters = {}

    def count(label, severity, n):
        if n:
            counters[(severity, label)] = counters.get((severity, label), 0) + int(n)

    reader = pd.read_csv(path, sep="|", dtype=str, keep_default_na=False, na_values=[""], chunksize=CHUNKSIZE)
    for d in reader:
        if stats is None:
            missing = [c for c in spec.get("columns", []) + spec.get("not_null", []) if c not in d.columns]
            for c in sorted(set(missing)):
                report.add(ERROR, name, f"missing column {c}", 1)
            stats = {c: {"filled": 0, "distinct": [] if not TEXT_COLUMNS.search(c) else None} for c in d.columns}
        rows += len(d)
        row_hashes.append(pd.util.hash_pandas_object(d, index=False).values)
        for k in keys:
            if all(c in d.columns for c in k):
                keys[k].append(hashes(d, k))
        for c in d.columns:
            # checks are made on the distinct values of the chunk, weighted by their number of rows
            vc = d[c].value_counts()
            v = pd.Series(vc.index, dtype=object)
            w = vc.values
            st = stats[c]
            st["filled"] += int(w.sum())
            if st["distinct"] is not None:
                st["distinct"].append(pd.util.hash_pandas_object(v, index=False).values)
            if v.empty:
                continue

            def wcount(label, severity, mask):
                count(label, severity, w[np.asarray(mask, dtype=bool)].sum())

            if c not in spaces_ok:
                wcount(f"{c}: spaces at the start/end or double spaces", WARNING,
                       v.str.contains(r"^\s|\s$|\s{2}", regex=True))
            wcount(f"{c}: double encoding (mojibake)", WARNING, v.str.contains(RE_MOJIBAKE))
            wcount(f"{c}: control characters", WARNING, v.str.contains(RE_CONTROL))
            wcount(f"{c}: 'nan'/'None' written as text", ERROR, v.isin(NULL_STRINGS))
            if c in values:
                wcount(f"{c}: value outside {sorted(values[c])}", ERROR, ~v.isin(values[c]))
            if c in formats:
                rx = formats[c]
                if c in multi:
                    several = v.str.contains(MULTI_SEP, regex=False)
                    wcount(f"{c}: several values (separator '{MULTI_SEP}')", WARNING, several)
                    bad = v.map(lambda x: not all(rx.match(p) for p in x.split(MULTI_SEP)))
                else:
                    bad = ~v.str.match(rx)
                wcount(f"{c}: format {rx.pattern} not followed", ERROR, bad)
            if c in spec.get("luhn", []):
                wcount(f"{c}: wrong check digit (Luhn)", WARNING, v.map(
                    lambda x: any(p.isdigit() and not luhn_ok(p) for p in x.split(MULTI_SEP))))
            if c in spec.get("countries", []) and COUNTRIES:
                t = v.str.strip()
                wcount(f"{c}: blank value", WARNING, t == "")
                not_iso = ~t.isin(COUNTRIES) & (t != "")
                wcount(f"{c}: regional office or former country code", WARNING, not_iso & t.isin(REGIONAL_FORMER_CODES))
                wcount(f"{c}: not an ISO alpha-2 code", ERROR, not_iso & ~t.isin(REGIONAL_FORMER_CODES))
            if c in spec.get("dates", []):
                bad = ~v.str.match(RE_DATE)
                wcount(f"{c}: not YYYY-MM-DD", ERROR, bad)
                wcount(f"{c}: {UNKNOWN_DATE} (unknown date)", WARNING, v == UNKNOWN_DATE)
                ok = ~bad & (v != UNKNOWN_DATE)
                wcount(f"{c}: invalid date", ERROR,
                       ok & pd.to_datetime(v.where(ok), errors="coerce", format="%Y-%m-%d").isna())
                wcount(f"{c}: before {MIN_DATE} or after {MAX_DATE}", ERROR, ok & ((v < MIN_DATE) | (v > MAX_DATE)))
        for c in spec.get("not_null", []):
            if c in d.columns:
                count(f"{c}: empty", ERROR, d[c].isna().sum())
        for label, severity, cols, fn in spec.get("rows", []):
            if all(c in d.columns for c in cols):
                try:
                    count(label, severity, np.asarray(fn(d), dtype=bool).sum())
                except Exception as e:  # a faulty rule must not stop the other checks
                    count(f"rule '{label}' failed ({type(e).__name__})", ERROR, 1)

    if stats is None:
        report.add(ERROR, name, "empty file", 1)
        return None

    for (severity, label), n in counters.items():
        report.add(severity, name, label, n, rows)
    all_rows = np.concatenate(row_hashes)
    report.add(WARNING, name, "duplicated rows", int(len(all_rows) - len(np.unique(all_rows))), rows)
    summary = {"rows": rows, "columns": {}, "keys": {}}
    for c, st in stats.items():
        distinct = len(np.unique(np.concatenate(st["distinct"]))) if st["distinct"] else None
        summary["columns"][c] = {"filled": st["filled"], "distinct": distinct}
        if st["filled"] == 0:
            report.add(WARNING, name, f"{c}: column always empty", 1)
        elif distinct == 1 and rows > 1:
            report.add(WARNING, name, f"{c}: constant column", 1)
    key_hashes = {}
    for k, arrays in keys.items():
        if not arrays:
            continue
        h = np.concatenate(arrays)
        u = np.unique(h)
        key_hashes[k] = u
        summary["keys"]["+".join(k)] = len(u)
        if k in [tuple(x) for x in spec.get("unique", [])]:
            report.add(ERROR, name, f"duplicated key {'+'.join(k)}", int(len(h) - len(u)), rows)
    return summary, key_hashes


def print_summary(name, summary):
    print(f"\n== {name}: {summary['rows']:,} rows")
    width = max(len(c) for c in summary["columns"])
    for c, st in summary["columns"].items():
        fill = 100 * st["filled"] / summary["rows"] if summary["rows"] else 0
        distinct = f"{st['distinct']:>12,}" if st["distinct"] is not None else f"{'(text)':>12}"
        print(f"   {c:<{width}}  filled {fill:6.2f} %  distinct {distinct}")


def compare(previous, current, max_drop, report):
    for name, cur in current.items():
        old = previous.get(name)
        if not old:
            continue

        def drop(label, a, b):
            if a and b is not None and (a - b) / a > max_drop:
                report.add(WARNING, name, f"{label} {a:,} -> {b:,} (-{100 * (a - b) / a:.2f} %) since the previous run", 1)
        drop("rows", old["rows"], cur["rows"])
        for k, n in cur["keys"].items():
            drop(f"distinct {k}", old["keys"].get(k), n)
        for c, st in cur["columns"].items():
            o = old["columns"].get(c)
            if o is None:
                report.add(WARNING, name, f"new column {c}", 1)
            else:
                drop(f"{c} filled", o["filled"], st["filled"])
        for c in set(old["columns"]) - set(cur["columns"]):
            report.add(ERROR, name, f"column {c} disappeared since the previous run", 1)
    for name in set(previous) - set(current):
        report.add(WARNING, name, "file checked in the previous run but not in this one", 1)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data_dir")
    parser.add_argument("--files", nargs="*", help="files to check (default: every file of SPECS found)")
    parser.add_argument("--save", help="write the summary (rows, fill rates, distinct keys) to this JSON file")
    parser.add_argument("--compare", help="summary JSON of a previous run")
    parser.add_argument("--max-drop", type=float, default=0.02, help="tolerated fall since the previous run (0.02)")
    args = parser.parse_args(argv)

    files = args.files or [f for f in SPECS if os.path.exists(os.path.join(args.data_dir, f))]
    report = Report()
    summaries, all_keys = {}, {}
    needed = {}
    for child, ccols, parent, pcols, _ in REFS:
        needed.setdefault(child, set()).add(ccols)
        needed.setdefault(parent, set()).add(pcols)
    for f in files:
        path = os.path.join(args.data_dir, f)
        if not os.path.exists(path):
            report.add(ERROR, f, "file missing", 1)
            continue
        spec = SPECS.get(f, {})
        key_sets = {tuple(k) for k in spec.get("unique", [])} | needed.get(f, set())
        print(f"reading {f} ...", file=sys.stderr, flush=True)
        try:
            res = check_file(path, spec, key_sets, report)
        except (pd.errors.ParserError, UnicodeDecodeError) as e:
            report.add(ERROR, f, f"unreadable ({type(e).__name__}: {str(e)[:120]})", 1)
            continue
        if res:
            summaries[f], all_keys[f] = res
            print_summary(f, summaries[f])

    print("\n== links between files")
    for child, ccols, parent, pcols, severity in REFS:
        if child in all_keys and parent in all_keys and ccols in all_keys[child] and pcols in all_keys[parent]:
            c, p = all_keys[child][ccols], all_keys[parent][pcols]
            missing = int((~np.isin(c, p)).sum())
            label = f"{'+'.join(ccols)} absent from {parent}"
            print(f"   {child}: {label}: {missing:,} / {len(c):,}")
            report.add(severity, child, label, missing, len(c))

    if args.compare:
        with open(args.compare) as fp:
            compare(json.load(fp), summaries, args.max_drop, report)
    if args.save:
        with open(args.save, "w") as fp:
            json.dump(summaries, fp, indent=1)

    print("\n== problems")
    for severity, f, text in sorted(report.lines, key=lambda x: (x[0] != ERROR, x[1], x[2])):
        print(f"   [{severity}] {f}: {text}")
    if not report.lines:
        print("   none")
    print(f"\n{report.errors()} error(s), {len(report.lines) - report.errors()} warning(s)")
    return 1 if report.errors() else 0


if __name__ == "__main__":
    sys.exit(main())
