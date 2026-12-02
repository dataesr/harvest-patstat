"""
Extracts the applicants (name, siren, country) from the local INPI XML files -> inpi_deposants.parquet.
"""
import os
import sys
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
# data folder (same variable as the pipeline); Sirene and INPI next to it
if not os.getenv("MOUNTED_VOLUME_TEST"):
    sys.exit("set MOUNTED_VOLUME_TEST (data folder)")
D = os.environ["MOUNTED_VOLUME_TEST"].rstrip("/")
import html, os, re, sys, time, zipfile
from multiprocessing import Pool
import pandas as pd

INPI_ROOT = os.path.join(os.path.dirname(D), "INPI")
YEARS = sys.argv[1:]
OUTPUT = f"{D}/inpi_deposants" + ("_" + "_".join(YEARS) if YEARS else "") + ".parquet"

RE_APPL = re.compile(rb"<(?:fr-)?application-reference[^>]*>\s*<document-id>\s*<country>(\w*)</country>\s*<doc-number>([^<]*)</doc-number>(?:\s*<kind>[^<]*</kind>)?\s*(?:<date>(\d*)</date>)?", re.S)
RE_ROOT = re.compile(rb"<fr-patent-document([^>]*)>", re.S)
RE_DOCNUM = re.compile(rb"\bdoc-number=\"([^\"]*)\"")
RE_KIND = re.compile(rb"\bkind=\"([^\"]*)\"")
RE_STATUS = re.compile(rb"status=\"([^\"]*)\"")
RE_BOPI = re.compile(rb"<fr-bopinum>([^<]*)</fr-bopinum>")
RE_APPLICANTS = re.compile(rb"<applicants>(.*?)</applicants>", re.S)
RE_APPLICANT = re.compile(rb"<applicant\b([^>]*)>(.*?)</applicant>", re.S)
RE_SEQ = re.compile(rb"sequence=\"(\d+)\"")


def field(block, tag):
    m = re.search(rb"<" + tag + rb">([^<]*)</" + tag + rb">", block)
    return html.unescape(m.group(1).decode("utf-8", "replace")).strip() if m else ""


def attr(regex, root):
    m = regex.search(root.group(1)) if root else None
    return m.group(1).decode() if m else ""


def parse(content, source):
    rows = []
    r = RE_ROOT.search(content)
    a = RE_APPL.search(content)
    b = RE_BOPI.search(content)
    blocks = RE_APPLICANTS.search(content)
    if not blocks:
        return rows
    for attrs, body in RE_APPLICANT.findall(blocks.group(1)):
        s = RE_SEQ.search(attrs)
        rows.append({
            "fichier": source,
            "pub": attr(RE_DOCNUM, r), "kind": attr(RE_KIND, r), "status": attr(RE_STATUS, r),
            "appln_nr": a.group(2).decode().strip() if a else "", "appln_date": (a.group(3) or b"").decode() if a else "",
            "bopi": b.group(1).decode() if b else "", "sequence": s.group(1).decode() if s else "",
            "orgname": field(body, b"orgname"), "last_name": field(body, b"last-name"),
            "first_name": field(body, b"first-name"), "siren": field(body, b"iid"),
            "pays": field(body, b"country")})
    return rows


def process(task):
    kind, path = task
    rows = []
    try:
        if kind == "dir":
            for e in os.scandir(path):
                if e.name.endswith(".xml"):
                    with open(e.path, "rb") as f:
                        rows += parse(f.read(), os.path.basename(path))
        else:
            with zipfile.ZipFile(path) as z:
                for n in z.namelist():
                    if n.endswith(".xml"):
                        rows += parse(z.read(n), os.path.basename(path))
    except Exception as ex:
        print("error", path, ex, flush=True)
    return rows


def tasks():
    res = []
    for root, dirs, files in os.walk(INPI_ROOT):
        # new publications only (AMD updates are ~30 times more numerous)
        dirs[:] = [d for d in dirs if "AMD" not in d]
        files = [f for f in files if "AMD" not in f]
        if YEARS and not any(f"/{a}" in root or f"_{a}_" in root for a in YEARS) and root != INPI_ROOT:
            continue
        if YEARS and root == INPI_ROOT:
            files = [f for f in files if any(f"_{a}_" in f for a in YEARS)]
        xml = any(f.endswith(".xml") for f in files)
        if xml:
            res.append(("dir", root))
        for f in files:
            if f.endswith(".zip") and not os.path.isdir(os.path.join(root, f[:-4])):
                res.append(("zip", os.path.join(root, f)))
    return res


# worker processes created by fork (Linux): this code is not re-run in the Pool processes
t = time.time()
tt = tasks()
print(len(tt), "folders/zip", sum(1 for g, _ in tt if g == "zip"), "zip", flush=True)
all_rows = []
with Pool(8) as p:
    for k, l in enumerate(p.imap_unordered(process, tt, chunksize=4), 1):
        all_rows += l
        if k % 100 == 0:
            print(k, len(all_rows), round(time.time() - t), "s", flush=True)
df = pd.DataFrame(all_rows)
df.to_parquet(OUTPUT)
print("done", len(df), "rows", df["siren"].ne("").sum(), "with siren", round(time.time() - t), "s", flush=True)
