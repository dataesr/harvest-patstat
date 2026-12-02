"""
Local run of the pipeline, without Flask, Redis or Swift (PATSTAT_NO_SWIFT=1: Swift calls disabled).

    .venv/bin/python scripts/run_local.py

- DATA_PATH: MOUNTED_VOLUME_TEST variable (environment or .env.local), required;
- API keys: read from .env.local (one NAME=value line each, not versioned); see .env.local.example;
- log: run_local_<date>.log in DATA_PATH, in addition to the console;
- OPTIONS: steps of create_task_all; PUBLIS: DOI and publications, run afterwards.
"""
import logging
import os
import sys
import time
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.environ.setdefault("PATSTAT_NO_SWIFT", "1")  # before any patstat / utils import

OPTIONS = {'harvest_inpi': False,
           'unzip_inpi': False,
           'harvest_patstat': False,
           'lib_cpc': False,
           'p01_p04': False,
           'rec': False,
           'p05': False,
           'p05b': True,
           'p06': False,
           'p07': False,
           'p07c': False,
           'p08': False,
           'p08_participants_final': False,
           'export_scanr': False,
           'geo': False,
           'create_dataesr': False,
           'create_mongo': False,
           "create_doi": False,
           'dwnp08': False,
           "correctp08b": False,
           'getp08b': False}

# DOI and publications, after the pipeline: npl -> DOI links (tls214, without loading into Mongo), patents citing
# these DOIs (publi_brevets.csv), then OpenAlex information (publi_oa.csv)
PUBLIS = {'doi_links': False, 'doi': False, 'oa': False}

# API keys required by the enabled steps
KEYS = {"p06": ["DATAESR"], "p07c": ["KEY_OPS_OEB", "SIRENE_API_KEY"], "getp08b": ["PAYSAGE_API_KEY", "GGSHT"],
        "create_dataesr": ["ODS_API_KEY"], "create_mongo": ["MONGO_URI", "MONGO_CITPAT"],
        "oa": ["OPENALEX_API_KEY", "PAYSAGE_API_DUMP"]}


def load_env(path: str) -> None:
    """one NAME=value per line; variables already defined in the environment take precedence"""
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                name, value = line.split("=", 1)
                os.environ.setdefault(name.strip(), value.strip().strip('"').strip("'"))


# run
load_env(os.path.join(ROOT, ".env.local"))
if not os.getenv("MOUNTED_VOLUME_TEST"):
    sys.exit("set MOUNTED_VOLUME_TEST (data folder) in the environment or in .env.local")
data_path = os.environ["MOUNTED_VOLUME_TEST"]
if not data_path.endswith("/"):
    os.environ["MOUNTED_VOLUME_TEST"] = data_path = data_path + "/"

missing = sorted({c for step, keys in KEYS.items() if {**OPTIONS, **PUBLIS}.get(step, True) for c in keys
                  if not os.getenv(c)})
if missing:
    sys.exit(f"missing variables (to put in .env.local): {', '.join(missing)}")

log_file = os.path.join(data_path, f"run_local_{datetime.now():%Y%m%d_%H%M}.log")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s",
                    handlers=[logging.StreamHandler(), logging.FileHandler(log_file, encoding="utf-8")])
logging.info("DATA_PATH %s; steps: %s; publications: %s", data_path, [k for k, v in OPTIONS.items() if v],
             [k for k, v in PUBLIS.items() if v])

# import after MOUNTED_VOLUME_TEST is set: the modules read it at import time
from application.server.main.tasks import create_task_all, create_task_publis
from patstat import get_doi_from_npl
start = time.time()
create_task_all(OPTIONS)
if PUBLIS["doi_links"]:
    get_doi_from_npl.parse_npl()
    logging.info("DOI links: link_publ_doi/link_publication_doi.json")
if PUBLIS["doi"] or PUBLIS["oa"]:
    os.chdir(data_path)
    create_task_publis({"doi": PUBLIS["doi"], "oa": PUBLIS["oa"]})
    logging.info("publications: publi_brevets.csv, publi_oa.csv")
logging.info("done in %.0f min", (time.time() - start) / 60)

