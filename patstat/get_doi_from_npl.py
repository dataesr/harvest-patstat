import os
import re
import pandas as pd
import json
from timeit import default_timer as timer
from patstat.parallel import get_logger

DATA_PATH = os.getenv('MOUNTED_VOLUME_TEST')

DOI_REGEX = "10.\\d{4,9}/[-._;()/:a-z0-9A-Z]+"
DOI_PATTERN = re.compile(DOI_REGEX)

URI = os.getenv("MONGO_CITPAT")


def extract_dois(txt):
    return DOI_PATTERN.findall(txt)


def parse_npl(files=None):
    """
    npl_publn_id -> DOI links from all parts of tls214 (the previous version only read
    tls214_part01.csv); DOIs found in npl_biblio only apply to the row where they are found
    """
    if files is None:
        files = sorted(f for f in os.listdir(f"{DATA_PATH}tls214") if f.endswith(".csv"))
    elif isinstance(files, str):
        files = [files]
    plog = get_logger("Parse tls214")
    plog.info("Create directory")
    new_directory = f'{DATA_PATH}link_publ_doi'
    os.system(f'rm -rf {new_directory}')
    os.system(f'mkdir -p {new_directory}')
    link_publication_doi = []
    dic_key = {}
    for file in files:
        plog.info(f"Get DOI by chunk : {file}")
        df = pd.read_csv(f'{DATA_PATH}tls214/{file}', chunksize=10000)
        for c in df:
            for row in c.itertuples():
                current_publication_id = row.npl_publn_id
                if isinstance(row.npl_doi, str) and '10.' in row.npl_doi:
                    dic_key[str(current_publication_id) + "_" + str(row.npl_doi.strip().lower())] = {
                        'cited_npl_publn_id': current_publication_id, 'doi': row.npl_doi.strip().lower()}
                    doi_found = extract_dois(row.npl_biblio) if isinstance(row.npl_biblio, str) else []
                    for doi in doi_found:
                        dic_key[str(current_publication_id) + "_" + str(doi.strip().lower())] = {
                            'cited_npl_publn_id': current_publication_id, 'doi': doi.strip().lower()}

    for key in dic_key.keys():
        link_publication_doi.append(dic_key[key])

    plog.info("Write JSON DOI")
    with open(f"{DATA_PATH}link_publ_doi/link_publication_doi.json", "w") as f:
        json.dump(link_publication_doi, f, indent=1)


def load_pbln_doi_to_mongo():
    """Import collection data into mongo db.

    """
    parse_npl()

    impmongo = get_logger(f"Import mongo doi_pat_publn")

    os.chdir(f"{DATA_PATH}link_publ_doi/")

    import_timer = timer()
    impmongo.info(f"File link_publication_doi.json loading started")
    mongoimport = f"mongoimport '{URI}' --db='citpat' --collection='doi_pat_publn' --file='link_publication_doi.json' \
    --jsonArray --authenticationDatabase=admin"
    os.system(mongoimport)
    impmongo.info(f"File link_publication_doi.json loaded in {(timer() - import_timer):.2f}")
