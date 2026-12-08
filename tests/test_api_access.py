"""Tests of patstat.api_access against a fake local API (expiring tokens, cuts, resumption with Range)."""
import hashlib
import io
import json
import os
import threading
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from patstat import api_access


def make_zip(size: int = 300_000) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_STORED) as z:
        z.writestr("tls999_part01.csv", os.urandom(size))
    return buffer.getvalue()


class FakeAPI:
    """numbered tokens; options: first token refused, cut after n bytes, Range accepted or not"""

    def __init__(self, content: bytes, cut_after: int = None, cuts: int = 0, range_ok: bool = True,
                 refuse_first_token: bool = False, with_length: bool = True):
        self.content = content
        self.cut_after = cut_after
        self.cuts = cuts
        self.range_ok = range_ok
        self.refuse_first_token = refuse_first_token
        self.with_length = with_length
        self.tokens_issued = 0
        self.requests_seen = []
        api = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                token = self.headers.get("Authorization")
                api.requests_seen.append((self.path, token, self.headers.get("Range")))
                if token is None or (api.refuse_first_token and token == "Bearer j1"):
                    self.send_response(401)
                    self.send_header("Content-Type", "application/json")
                    body = json.dumps({"error": "invalid_token", "error_description": "secret detail"}).encode()
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                start = 0
                range_header = self.headers.get("Range")
                if range_header and api.range_ok:
                    start = int(range_header.split("=")[1].split("-")[0])
                    if start >= len(api.content):
                        self.send_response(416)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes {start}-{len(api.content) - 1}/{len(api.content)}")
                else:
                    self.send_response(200)
                rest = api.content[start:]
                if api.with_length:
                    self.send_header("Content-Length", str(len(rest)))
                self.end_headers()
                if api.cuts > 0 and api.cut_after:
                    api.cuts -= 1
                    self.wfile.write(rest[:api.cut_after])
                    self.wfile.flush()
                    self.connection.shutdown(2)
                    return
                self.wfile.write(rest)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/fichier.zip"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def fetch(self):
        self.tokens_issued += 1
        return f"Bearer j{self.tokens_issued}", 3600

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def content():
    return make_zip()


def _session():
    return api_access.create_session(tries=0)


def test_token_renewed_before_expiry():
    now = [0.0]
    issued = []

    def fetch():
        issued.append(1)
        return f"Bearer {len(issued)}", 3600

    g = api_access.TokenManager(fetch, margin=300, clock=lambda: now[0])
    assert g.token() == "Bearer 1"
    now[0] = 3200
    assert g.token() == "Bearer 1"
    now[0] = 3301
    assert g.token() == "Bearer 2"
    assert g.token(force=True) == "Bearer 3"


def test_token_without_lifetime():
    g = api_access.TokenManager(lambda: ("Bearer x", None), margin=0, default_lifetime=10, clock=lambda: 5.0)
    g.token()
    assert g._expiry == 15.0


def test_401_new_token_and_second_try(content, tmp_path):
    api = FakeAPI(content, refuse_first_token=True)
    try:
        g = api_access.TokenManager(api.fetch)
        dest = str(tmp_path / "f.zip")
        api_access.download(_session(), g, api.url, dest, wait=0)
        assert open(dest, "rb").read() == content
        assert [r[1] for r in api.requests_seen] == ["Bearer j1", "Bearer j2"]
    finally:
        api.close()


def test_persistent_401_message_without_secret(content):
    api = FakeAPI(content)
    try:
        g = api_access.TokenManager(lambda: (None, 3600))
        with pytest.raises(ConnectionError) as e:
            api_access.get(_session(), g, api.url)
        assert "401" in str(e.value) and "secret" not in str(e.value)
    finally:
        api.close()


def test_cut_resumed_with_range(content, tmp_path):
    api = FakeAPI(content, cut_after=100_000, cuts=2)
    try:
        g = api_access.TokenManager(api.fetch)
        dest = str(tmp_path / "f.zip")
        api_access.download(_session(), g, api.url, dest, wait=0)
        assert open(dest, "rb").read() == content
        assert not os.path.exists(dest + ".part")
        range_headers = [r[2] for r in api.requests_seen]
        assert range_headers[0] is None and range_headers[1] == "bytes=100000-" and range_headers[2] == "bytes=200000-"
    finally:
        api.close()


def test_cut_without_range_starts_again(content, tmp_path):
    api = FakeAPI(content, cut_after=100_000, cuts=1, range_ok=False)
    try:
        g = api_access.TokenManager(api.fetch)
        dest = str(tmp_path / "f.zip")
        api_access.download(_session(), g, api.url, dest, wait=0)
        assert open(dest, "rb").read() == content
    finally:
        api.close()


def test_too_many_cuts_no_final_file(content, tmp_path):
    api = FakeAPI(content, cut_after=1000, cuts=10, range_ok=False)
    try:
        g = api_access.TokenManager(api.fetch)
        dest = str(tmp_path / "f.zip")
        with pytest.raises(api_access.DownloadError):
            api_access.download(_session(), g, api.url, dest, attempts=3, wait=0)
        assert not os.path.exists(dest)
    finally:
        api.close()


def test_truncated_zip_without_length_rejected(content, tmp_path):
    api = FakeAPI(content, cut_after=100_000, cuts=10, range_ok=False, with_length=False)
    try:
        g = api_access.TokenManager(api.fetch)
        dest = str(tmp_path / "f.zip")
        with pytest.raises(api_access.DownloadError):
            api_access.download(_session(), g, api.url, dest, attempts=2, wait=0)
        assert not os.path.exists(dest) and not os.path.exists(dest + ".part")
    finally:
        api.close()


def test_readable_zip(content, tmp_path):
    full = tmp_path / "a.zip"
    full.write_bytes(content)
    truncated = tmp_path / "b.zip"
    truncated.write_bytes(content[:len(content) // 2])
    assert api_access.readable_zip(str(full), full=True)
    assert not api_access.readable_zip(str(truncated))


def test_download_write_skips_complete_zips(content, tmp_path, monkeypatch):
    from patstat import collectePatstatCompleteBDDS as bdds
    api = FakeAPI(content)
    try:
        monkeypatch.setattr(bdds, "TOKENS", api_access.TokenManager(api.fetch))
        monkeypatch.setattr(bdds, "SESSION", _session())
        monkeypatch.setattr(bdds, "URL_PATSTAT", api.url.rsplit("/", 1)[0] + "/")
        (tmp_path / "complete.zip").write_bytes(content)
        (tmp_path / "truncated.zip").write_bytes(content[:5000])
        items = [{"itemId": 1, "itemName": "complete.zip"}, {"itemId": 2, "itemName": "truncated.zip"},
                 {"itemId": 3, "itemName": "missing.zip"}]
        bdds.download_write(17, items, str(tmp_path))
        assert len(api.requests_seen) == 2
        for name in ("complete.zip", "truncated.zip", "missing.zip"):
            assert api_access.readable_zip(str(tmp_path / name), full=True)
    finally:
        api.close()


def test_harvest_patstat_keeps_zips_of_the_same_edition(content, tmp_path, monkeypatch):
    from patstat import collectePatstatCompleteBDDS as bdds
    monkeypatch.setattr(bdds, "DATA_PATH", str(tmp_path) + "/")
    calls = []
    monkeypatch.setattr(bdds, "ed_number", lambda url: (42, [{"itemId": 1, "itemName": "tls201_part01.zip"}]))
    monkeypatch.setattr(bdds, "download_write", lambda ed, items: calls.append((ed, items)))
    monkeypatch.chdir(tmp_path)
    (tmp_path / "tls201_part01.zip").write_bytes(content)
    bdds.harvest_patstat()  # no edition file: previous edition deleted
    assert not (tmp_path / "tls201_part01.zip").exists()
    assert bdds.current_edition() == "42"
    (tmp_path / "tls201_part01.zip").write_bytes(content)
    bdds.harvest_patstat()  # same edition: resumption, nothing deleted
    assert (tmp_path / "tls201_part01.zip").exists()
    (tmp_path / bdds.EDITION_FILE).write_text("41")
    bdds.harvest_patstat()  # other edition: deletion
    assert not (tmp_path / "tls201_part01.zip").exists()
    assert len(calls) == 3


def test_sha1_checked(content, tmp_path):
    api = FakeAPI(content)
    try:
        g = api_access.TokenManager(api.fetch)
        good = str(tmp_path / "good.zip")
        api_access.download(_session(), g, api.url, good, wait=0,
                            expected_sha1=hashlib.sha1(content).hexdigest().lower())
        assert api_access.file_sha1(good) == hashlib.sha1(content).hexdigest().upper()
        bad = str(tmp_path / "bad.zip")
        with pytest.raises(api_access.DownloadError, match="SHA-1"):
            api_access.download(_session(), g, api.url, bad, wait=0, expected_sha1="0" * 40)
        assert not os.path.exists(bad) and not os.path.exists(bad + ".part")
    finally:
        api.close()
