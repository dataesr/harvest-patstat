"""
Check of the PATSTAT tables before p01: every table must be complete and come from a single delivery.

- with DATA_PATH/patstat_delivery.json (written by collectePatstatCompleteBDDS after the download): each table has
  as many csv files as zips in the delivery (one csv per zip after dezippage), and the delivery is the edition
  written in patstat_edition_downloaded.txt;
- the csv parts of a table follow each other: a table is sorted by its first column (identifier), so a missing or
  truncated part leaves a gap of millions of identifiers between the end of one part and the start of the next.

Only the start and the end of each file are read. PATSTAT_SKIP_TLS_CHECK=1 disables the check (to be used only
after checking the files by hand).
"""
import glob
import json
import os

DELIVERY_FILE = "patstat_delivery.json"
EDITION_FILE = "patstat_edition_downloaded.txt"
# identifiers are not contiguous: a few missing numbers between two parts are normal, a missing part is not
MIN_GAP = 100_000
TAIL_BYTES = 200_000


class IncompleteTablesError(Exception):
    pass


def first_last_ids(path: str) -> tuple:
    """first and last identifier (first column) of a csv file with a header; None when not numeric"""
    with open(path, "rb") as f:
        f.readline()
        first = f.readline().split(b",")[0].strip(b'"')
        f.seek(max(0, os.path.getsize(path) - TAIL_BYTES))
        tail = f.read().splitlines()
    # the table is sorted: the last identifier is the largest one at the start of a line of the tail (a line of a
    # multi-line text starting with a small number is not taken)
    candidates = [l.split(b",")[0].strip(b'"') for l in tail[1:]]
    last = max((int(c) for c in candidates if c.isdigit()), default=None)
    return (int(first) if first.isdigit() else None), last


def table_problems(table_dir: str, expected_parts: int = None) -> list:
    table = os.path.basename(table_dir.rstrip("/"))
    files = sorted(glob.glob(os.path.join(table_dir, "*.csv")))
    if not files:
        return [f"{table}: no csv file"]
    problems = []
    if expected_parts is not None and len(files) != expected_parts:
        problems.append(f"{table}: {len(files)} csv files, {expected_parts} parts in the delivery")
    ranges = []
    for path in files:
        if os.path.getsize(path) == 0:
            problems.append(f"{table}: {os.path.basename(path)} is empty")
            continue
        first, last = first_last_ids(path)
        if first is not None and last is not None:
            ranges.append((first, last, os.path.basename(path)))
    ranges.sort()
    for (a1, b1, n1), (a2, b2, n2) in zip(ranges, ranges[1:]):
        if a2 - b1 > MIN_GAP:
            problems.append(f"{table}: gap between {n1} (ends at {b1}) and {n2} (starts at {a2})")
        elif a2 < b1:
            problems.append(f"{table}: {n1} and {n2} overlap ({a2} < {b1})")
    return problems


def check_tables(data_path: str) -> list:
    """list of problems (empty if the tables are complete)"""
    problems = []
    delivery_path = os.path.join(data_path, DELIVERY_FILE)
    if os.path.exists(delivery_path):
        with open(delivery_path) as f:
            delivery = json.load(f)
        edition_path = os.path.join(data_path, EDITION_FILE)
        if os.path.exists(edition_path):
            with open(edition_path) as f:
                edition = f.read().strip()
            if edition != str(delivery.get("edition")):
                problems.append(f"{DELIVERY_FILE} describes edition {delivery.get('edition')}, "
                                f"{EDITION_FILE} says {edition}")
        expected = delivery.get("parts", {})
    else:
        problems.append(f"{DELIVERY_FILE} missing: the number of parts of each table cannot be checked "
                        f"(download the tables again with harvest_patstat)")
        expected = {}
    tables = sorted(set(expected) | {os.path.basename(d) for d in glob.glob(os.path.join(data_path, "tls*"))
                                     if os.path.isdir(d)})
    for table in tables:
        problems += table_problems(os.path.join(data_path, table), expected.get(table))
    return problems


def require_complete_tables(data_path: str) -> None:
    """raises IncompleteTablesError if a table is incomplete or comes from another delivery"""
    if os.getenv("PATSTAT_SKIP_TLS_CHECK") == "1":
        print("PATSTAT_SKIP_TLS_CHECK=1: PATSTAT tables not checked", flush=True)
        return
    problems = check_tables(data_path)
    if problems:
        raise IncompleteTablesError("PATSTAT tables incomplete, p01 not started:\n  " + "\n  ".join(problems))
    print("PATSTAT tables complete", flush=True)
