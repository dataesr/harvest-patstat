# !/usr/bin/env python
# coding: utf-8

# Ce programme permet de requêter l'API de Patstat et de télécharger les fichiers zippés.
# This script collects PATSTAT Global data from EPO's API, download and write zipped folders

import glob
import json
import os
import re
import shutil

import requests
from retry import retry

from application.server.main.logger import get_logger
from patstat import api_access

DATA_PATH = os.getenv('MOUNTED_VOLUME_TEST')

URL_PATSTAT = "https://publication-bdds.apps.epo.org/bdds/bdds-bff-service/prod/api/"
URL_FILES = "external/subscribedProducts/17"
URL_LOADING = "products/17"
URL_BDDS = "https://login.epo.org/oauth2/aus3up3nz0N133c0V417/v1/token"

logger = get_logger(__name__)


def authenticate() -> tuple:
    """
    fonction pour s'authentifier sur l'API Patstat
    function to authenticate on PATSTAT API
    returns (value of the Authorization header, token lifetime in seconds; 1 hr at most)
    """
    res = requests.post(URL_BDDS, headers={'Authorization': os.getenv("AUTHORIZATION"),
                                           'Content-Type': 'application/x-www-form-urlencoded'},
                        data={'grant_type': 'password', 'username': os.getenv("USERNAME"),
                              "password": os.getenv("PASSWORD"),
                              "scope": "openid"}, timeout=api_access.TIMEOUT)
    if res.status_code != 200:
        raise ConnectionError(f"Failed while trying to authenticate: {api_access.error_summary(res)}")
    print("Successfully authenticated", flush=True)
    res_json = res.json()
    return f"{res_json.get('token_type')} {res_json.get('access_token')}", res_json.get("expires_in")


def connexion_api() -> str:
    """value of the Authorization header (compatibility)"""
    return authenticate()[0]


# token shared by all requests, renewed 5 min before it expires or on a 401 response
TOKENS = api_access.TokenManager(authenticate)
SESSION = api_access.create_session()


def get_url(url: str, strm: bool):
    """
    fonction pour faire les requêtes GET sur l'API Patstat
    function that produces a GET request and check if it's successful
    """
    response = api_access.get(SESSION, TOKENS, url, stream=strm)
    print("URL successfully accessed", flush=True)
    return response


@retry(tries=3, delay=60, backoff=5)
def ed_number(url_17: str):
    """
    Authenticate, get edition number and infos on the files
    url_17: URL of the page with infos on the PATSTAT files
    Get edition number and dictionary with info on the files
    """
    ed = get_url(url_17, False).json()
    edit = ed.get("deliveries")[1].get("deliveryId")
    list_keys = list(ed.get("deliveries")[1].keys())
    res = [re.match(r"^(?!delivery).+", l) for l in list_keys]
    tag_fi = [m.group(0) for m in res if m][0]
    fils = ed.get("deliveries")[1].get(tag_fi)

    return edit, fils


def announced_size(item: dict):
    """file size if the API description gives it"""
    for key in ("itemSize", "fileSize", "size", "itemFileSize"):
        if isinstance(item.get(key), int):
            return item[key]
    return None


def download_checked(url: str, destination: str, item: dict, checksum: str = None, attempts: int = 3):
    """
    downloads a zip (complete and readable) and compares its SHA-1 with the announced one; on a difference, the file
    is downloaded again from zero (a .part left by another edition may have been resumed); if the server sends the
    same file twice, the announced checksum is wrong (EPO side): the file is kept with a warning and its SHA-1 is
    returned; raises DownloadError if the downloads keep differing
    """
    name = os.path.basename(destination)
    previous = None
    for _ in range(attempts):
        api_access.download(SESSION, TOKENS, url, destination, expected_size=announced_size(item))
        if not checksum:
            return None
        received = api_access.file_sha1(destination)
        if received == checksum:
            return None
        if received == previous:
            print(f"WARNING {name}: same file received twice with SHA-1 {received}, announced {checksum}; "
                  f"announced checksum considered wrong, file kept", flush=True)
            return received
        print(f"{name}: SHA-1 {received} differs from the announced one {checksum}, new download from zero",
              flush=True)
        previous = received
        os.remove(destination)
    raise api_access.DownloadError(f"{name}: SHA-1 differs from the announced one after {attempts} downloads")


@retry(tries=3, delay=60, backoff=2)
def download_write(ed: int, liste: list, folder: str = None):
    """
    # fonction pour télécharger les fichiers zip et les enregistrer en local
    # function to dowload, name and write the zipped folders
    ed: edition number
    liste: list of dictionaries with info on the files
    each file goes through <name>.part and is renamed only once complete and checked; a zip already there is kept
    only if its SHA-1 is the one announced for this delivery (fileChecksum): the zips have the same names from one
    edition to the next, so a zip left by another edition must not be taken for a file of this one; without
    checksum, a readable zip is kept; the token is renewed before it expires and on a 401 response
    returns the files kept although their SHA-1 differs from the announced one (see download_checked)
    """
    folder = folder or DATA_PATH
    mismatches = {}
    for item in liste:
        nb = item.get("itemId")
        url = f"{URL_PATSTAT}{URL_LOADING}/delivery/{ed}/file/{nb}/download"
        name = item.get("itemName")
        checksum = (item.get("fileChecksum") or "").strip().upper() or None
        destination = os.path.join(folder, name)
        if os.path.exists(destination):
            if checksum:
                if api_access.file_sha1(destination) == checksum:
                    continue
                print(f"{name}: SHA-1 differs from delivery {ed} (other edition or damaged file), "
                      f"downloading it again", flush=True)
            elif api_access.readable_zip(destination):
                continue
            else:
                print(f"{name}: incomplete or unreadable zip, downloading it again", flush=True)
            os.remove(destination)
        print(f"{ed} {name}", flush=True)
        received = download_checked(url, destination, item, checksum)
        if received:
            mismatches[name] = {"announced": checksum, "received": received}
    print("All the files have been successfully loaded.", flush=True)
    return mismatches


def delete_folders(pth, reg, reg2):
    """
    Delete folders based on their name (regex)
    """
    folds = glob.glob(pth + reg)
    res = [fld for fld in folds if re.match(reg2, fld)]
    if res:
        print(res, flush=True)
        for fld in res:
            shutil.rmtree(fld)


def delete_files(pth, reg):
    """
    Delete files based on their name (regex)
    """
    files = glob.glob(pth + reg)
    files.sort()
    print(files, flush=True)
    if files:
        for file in files:
            print(file, flush=True)
            os.remove(file)


# number of the edition whose files are in DATA_PATH (to resume an interrupted download)
EDITION_FILE = "patstat_edition_downloaded.txt"
# delivery downloaded: edition, number of parts of each table, checksums (read by tls_check before p01)
DELIVERY_FILE = "patstat_delivery.json"


def write_delivery(edition, list_files: list, folder: str = None, mismatches: dict = None) -> dict:
    """describes the downloaded delivery: each zip gives one csv once unzipped (dezippage); mismatches: files kept
    although their SHA-1 differs from the announced one"""
    parts = {}
    for item in list_files:
        table = re.match(r"(tls\d{3})_", item["itemName"]).group(1)
        parts[table] = parts.get(table, 0) + 1
    delivery = {"edition": str(edition), "parts": parts,
                "files": {item["itemName"]: item.get("fileChecksum") for item in list_files},
                "checksum_mismatches": mismatches or {}}
    with open(os.path.join(folder or DATA_PATH, DELIVERY_FILE), "w") as f:
        json.dump(delivery, f, indent=1)
    return delivery


def current_edition():
    path = os.path.join(DATA_PATH, EDITION_FILE)
    if os.path.exists(path):
        with open(path) as f:
            return f.read().strip()
    return None


def harvest_patstat():
    # get edition number and the file id numbers and names
    logger.debug(f"url ed_number: {URL_PATSTAT + URL_FILES}")
    edition, list_files = ed_number(URL_PATSTAT + URL_FILES)
    list_files = [_zip for _zip in list_files if
                  re.match(r"tls(204|211|201|206|207|209|225|224|203|202|212|214|229|231|902)_",
                           _zip["itemName"])]

    # set working directory
    os.chdir(DATA_PATH)

    # remove folders and files previous run; if the download of the same edition was interrupted, the zips already
    # there are kept (download_write keeps the zips whose SHA-1 matches this delivery and resumes the .part files)
    if current_edition() == str(edition):
        print(f"edition {edition} already started: resuming the download", flush=True)
    else:
        delete_folders(DATA_PATH, r"tls*", r"\/data\/tls\d{3}$")
        delete_files(DATA_PATH, r"tls*")
        delete_files(DATA_PATH, r"index_documentation_scripts_PATSTAT_Global_*")
        delete_files(DATA_PATH, r"data_PATSTAT_Global_*")
        if os.path.exists(os.path.join(DATA_PATH, DELIVERY_FILE)):
            os.remove(os.path.join(DATA_PATH, DELIVERY_FILE))
        with open(os.path.join(DATA_PATH, EDITION_FILE), "w") as f:
            f.write(str(edition))

    list_dir = os.listdir(DATA_PATH)
    print(list_dir)

    # # téléchargement et écriture des fichiers zip
    # download and write zipped files
    mismatches = download_write(edition, list_files)
    write_delivery(edition, list_files, mismatches=mismatches)
