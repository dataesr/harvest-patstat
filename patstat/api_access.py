"""
Access to token-based (OAuth) and public APIs: token lifetime, HTTP session with retries, safe downloads.

- TokenManager: keeps the token and its expiry date, renews it before it expires and, on a 401 response, asks for a
  new one and sends the request again once.
- create_session: requests.Session that retries network errors and 429 / 5xx responses by itself.
- download: writes to <file>.part, resumes an interrupted download (Range header if the server accepts it), checks
  the announced size, the SHA-1 checksum if one is given (otherwise the zip), then renames to <file>; a file that is
  present is therefore complete.

Nothing secret is written to the logs: no token, no credentials, no response body.
"""
import hashlib
import os
import threading
import time
import zipfile

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from application.server.main.logger import get_logger

logger = get_logger(__name__)

# timeouts (connection, read between two packets) in seconds
TIMEOUT = (30, 600)
CHUNK_SIZE = 8 * 1024 * 1024
NETWORK_ERRORS = (requests.exceptions.ConnectionError, requests.exceptions.Timeout,
                  requests.exceptions.ChunkedEncodingError)


class DownloadError(Exception):
    pass


class TokenManager:
    """
    fetch: function without argument returning (value of the Authorization header, lifetime in seconds);
    the lifetime may be None (default_lifetime is then used).
    margin: the token is renewed when less than `margin` seconds are left.
    """

    def __init__(self, fetch, margin: int = 300, default_lifetime: int = 3600, clock=time.monotonic):
        self._fetch = fetch
        self._margin = margin
        self._default_lifetime = default_lifetime
        self._clock = clock
        self._token = None
        self._expiry = 0.0
        self._lock = threading.Lock()

    def token(self, force: bool = False) -> str:
        with self._lock:
            if force or self._token is None or self._clock() >= self._expiry - self._margin:
                value, lifetime = self._fetch()
                lifetime = int(lifetime) if lifetime else self._default_lifetime
                self._token = value
                self._expiry = self._clock() + lifetime
                logger.debug(f"new token, valid for {lifetime} s")
            return self._token

    def invalidate(self):
        with self._lock:
            self._token = None


def create_session(tries: int = 5, backoff: float = 2.0) -> requests.Session:
    """session retrying connection errors and 429 / 5xx responses (growing wait, Retry-After)"""
    retry = Retry(total=tries, connect=tries, read=tries, status=tries, backoff_factor=backoff,
                  status_forcelist=(429, 500, 502, 503, 504), allowed_methods=frozenset({"GET", "POST"}),
                  respect_retry_after_header=True, raise_on_status=False)
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def error_summary(response: requests.Response) -> str:
    """HTTP code and, for an OAuth error, its short code; never the whole body"""
    detail = ""
    try:
        body = response.json()
        if isinstance(body, dict) and isinstance(body.get("error"), str):
            detail = f" ({body['error']})"
    except ValueError:
        pass
    return f"HTTP {response.status_code}{detail}"


def get(session: requests.Session, tokens, url: str, stream: bool = False, headers: dict = None,
        timeout=TIMEOUT, ok_codes=(200,)) -> requests.Response:
    """authenticated GET (tokens=None: no authentication); on 401, new token and a second try;
    raises ConnectionError otherwise"""
    for attempt in range(2):
        h = dict(headers or {})
        if tokens is not None:
            h["Authorization"] = tokens.token(force=attempt > 0)
        response = session.get(url, headers=h, stream=stream, timeout=timeout)
        if response.status_code == 401 and attempt == 0 and tokens is not None:
            logger.debug("401: token refused or expired, new authentication")
            response.close()
            tokens.invalidate()
            continue
        if response.status_code not in ok_codes:
            message = error_summary(response)
            response.close()
            raise ConnectionError(f"request failed: {message}")
        return response
    raise ConnectionError("request failed: HTTP 401 after a new authentication")


def readable_zip(path: str, full: bool = False) -> bool:
    """full=False: only opens the central directory (detects a truncated file, fast);
    full=True: also checks the CRC of every file in the archive"""
    try:
        with zipfile.ZipFile(path) as z:
            return z.testzip() is None if full else True
    except (zipfile.BadZipFile, OSError):
        return False


def file_sha1(path: str) -> str:
    """SHA-1 of a file, upper-case hexadecimal (format of the checksums announced by the EPO)"""
    digest = hashlib.sha1()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(CHUNK_SIZE), b""):
            digest.update(chunk)
    return digest.hexdigest().upper()


def _total_size(response: requests.Response, already: int):
    """complete size announced by the server (Content-Range for a 206 response, Content-Length otherwise)"""
    if response.status_code == 206:
        content_range = response.headers.get("Content-Range", "")
        total = content_range.rsplit("/", 1)[-1] if "/" in content_range else ""
        return int(total) if total.isdigit() else None
    length = response.headers.get("Content-Length")
    return int(length) if length and length.isdigit() and already == 0 else None


def download(session: requests.Session, tokens, url: str, destination: str, expected_size: int = None,
             check_zip: bool = True, attempts: int = 5, wait: float = 30, timeout=TIMEOUT,
             expected_sha1: str = None) -> str:
    """
    downloads url into destination through destination + ".part"; resumes where the download stopped if the
    server accepts the Range header (otherwise starts again from zero); attempts: number of resumptions after a
    cut; raises DownloadError if the file stays incomplete, if its SHA-1 differs from expected_sha1 or (without
    expected_sha1) if the zip cannot be read; the .part file is deleted when the checksum or the zip is wrong
    """
    partial = destination + ".part"
    name = os.path.basename(destination)
    total = expected_size
    for attempt in range(1, attempts + 1):
        already = os.path.getsize(partial) if os.path.exists(partial) else 0
        if total is not None and already == total:
            break
        if total is not None and already > total:
            os.remove(partial)
            already = 0
        headers = {"Range": f"bytes={already}-"} if already else {}
        try:
            response = get(session, tokens, url, stream=True, headers=headers, timeout=timeout,
                           ok_codes=(200, 206, 416))
            if response.status_code == 416:
                # range refused: the partial file is already complete or inconsistent; start again cleanly
                response.close()
                if total is not None and already == total:
                    break
                os.remove(partial)
                continue
            if response.status_code == 200 and already:
                logger.debug(f"{name}: resumption refused by the server, full download")
                already = 0
            total = total or _total_size(response, already)
            mode = "ab" if response.status_code == 206 else "wb"
            with response, open(partial, mode) as f:
                for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                    if chunk:
                        f.write(chunk)
            size = os.path.getsize(partial)
            if total is None or size == total:
                break
            logger.debug(f"{name}: {size}/{total} bytes, resuming")
        except NETWORK_ERRORS as e:
            logger.debug(f"{name}: cut ({type(e).__name__}), attempt {attempt}/{attempts}")
        if attempt < attempts:
            time.sleep(wait * attempt)
    size = os.path.getsize(partial) if os.path.exists(partial) else 0
    if total is not None and size != total:
        raise DownloadError(f"{name} incomplete: {size}/{total} bytes")
    if not os.path.exists(partial):
        raise DownloadError(f"{name}: nothing was downloaded")
    if expected_sha1:
        if file_sha1(partial) != expected_sha1.strip().upper():
            os.remove(partial)
            raise DownloadError(f"{name}: SHA-1 differs from the announced one, file deleted")
    elif check_zip and not readable_zip(partial, full=True):
        os.remove(partial)
        raise DownloadError(f"{name}: unreadable zip, file deleted")
    os.replace(partial, destination)
    return destination
