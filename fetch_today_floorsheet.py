#!/usr/bin/env python3
"""
Fetch today's NEPSE floor sheet (all transactions) directly from the
NEPSE Official API (nepalstock.com) -- no third-party repo involved at runtime.

Endpoint:
  POST https://www.nepalstock.com/api/nots/nepse-data/floorsheet?page=0&size=500&sort=contractId,desc

Auth flow (same as NEPSE's own website; token/payload logic follows the
yonepse official_api client, MIT-licensed):
  GET  /api/authenticate/prove          -> salts + tokens
  WASM parse of token (nepse.wasm embedded below as base64, no download)
  GET  /api/nots/nepse-data/market-open -> market_open_id (for payload id)
  POST /api/nots/nepse-data/floorsheet  -> {"id": <payload_id>}, paginated

Note: NEPSE's endpoint has no date parameter and returns the latest trading
day. Before market open / on holidays it returns the previous business day;
the output is named after the businessDate actually returned.

Requires:  pip install requests wasmtime
           (in Colab: !pip install -q requests wasmtime)

Examples:
  python fetch_today_floorsheet.py                        # CSV (default)
  python fetch_today_floorsheet.py --format json
  python fetch_today_floorsheet.py --symbol NABIL -o nabil.csv
  python fetch_today_floorsheet.py --output-dir floorsheet   # -> floorsheet/YYYY-MM-DD.csv (for scheduled day-wise saves)
"""

import argparse
import base64
import csv
import json
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

ROOT_URL = "https://www.nepalstock.com"
AUTH_API = "/api/authenticate/prove"
MARKET_OPEN_API = "/api/nots/nepse-data/market-open"
FLOOR_SHEET_API = "/api/nots/nepse-data/floorsheet"

FIELDS = ["contract_id", "date", "stock_id", "symbol", "security_name",
          "buyer", "buyer_name", "seller", "seller_name",
          "qty", "rate", "amount", "time"]

# PayloadParser.dummyData (must match NEPSE's website logic; 100 entries)
DUMMY_DATA = [147, 117, 239, 143, 157, 312, 161, 612, 512, 804, 411, 527, 170, 511, 421, 667, 764, 621,
              301, 106, 133, 793, 411, 511, 312, 423, 344, 346, 653, 758, 342, 222, 236, 811, 711, 611,
              122, 447, 128, 199, 183, 135, 489, 703, 800, 745, 152, 863, 134, 211, 142, 564, 375, 793,
              212, 153, 138, 153, 648, 611, 151, 649, 318, 143, 117, 756, 119, 141, 717, 113, 112, 146,
              162, 660, 693, 261, 362, 354, 251, 641, 157, 178, 631, 192, 734, 445, 192, 883, 187, 122,
              591, 731, 852, 384, 565, 596, 451, 772, 624, 691]

# NEPSE auth WASM module (4,826 bytes), embedded so no download is needed.
WASM_B64 = "KG1vZHVsZQogICh0YWJsZSAkX2luZGlyZWN0X2Z1bmN0aW9uX3RhYmxlICg7MDspIChleHBvcnQgIl9pbmRpcmVjdF9mdW5jdGlvbl90YWJsZSIpIDIgMiBmdW5jcmVmKQogIChtZW1vcnkgJG1lbW9yeSAoOzA7KSAoZXhwb3J0ICJtZW1vcnkiKSAyNTYgMjU2KQogIChnbG9iYWwgJGdsb2JhbDAgKG11dCBpMzIpIChpMzIuY29uc3QgNjY3MzYpKQogIChlbGVtICRlbGVtMCAoaTMyLmNvbnN0IDEpIGZ1bmNyZWYgKHJlZi5mdW5jICRfaW5pdGlhbGl6ZSkpCiAgKGZ1bmMgJF9pbml0aWFsaXplICg7MDspIChleHBvcnQgIl9pbml0aWFsaXplIikKICAgIG5vcAogICkKICAoZnVuYyAkX3JkeCAoOzE7KSAoZXhwb3J0ICJfcmR4IikgKGV4cG9ydCAiX2NkeCIpIChwYXJhbSAkdmFyMCBpMzIpIChwYXJhbSAkdmFyMSBpMzIpIChwYXJhbSAkdmFyMiBpMzIpIChwYXJhbSAkdmFyMyBpMzIpIChwYXJhbSAkdmFyNCBpMzIpIChyZXN1bHQgaTMyKQogICAgbG9jYWwuZ2V0ICR2YXIxCiAgICBpMzIuY29uc3QgMTAwCiAgICBpMzIuZGl2X3MKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLnJlbV9zCiAgICBsb2NhbC5nZXQgJHZhcjEKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLmRpdl9zCiAgICBsb2NhbC50ZWUgJHZhcjAKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLnJlbV9zCiAgICBpMzIuYWRkCiAgICBsb2NhbC50ZWUgJHZhcjIKICAgIGxvY2FsLmdldCAkdmFyMgogICAgbG9jYWwuZ2V0ICR2YXIxCiAgICBsb2NhbC5nZXQgJHZhcjAKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLm11bAogICAgaTMyLnN1YgogICAgaTMyLmFkZAogICAgaTMyLmNvbnN0IDIKICAgIGkzMi5zaGwKICAgIGkzMi5jb25zdCAxMDI0CiAgICBpMzIuYWRkCiAgICBpMzIubG9hZAogICAgaTMyLmFkZAogICAgaTMyLmNvbnN0IDIyCiAgICBpMzIuYWRkCiAgKQogIChmdW5jICRjZHggKDsyOykgKGV4cG9ydCAiY2R4IikgKHBhcmFtICR2YXIwIGkzMikgKHBhcmFtICR2YXIxIGkzMikgKHBhcmFtICR2YXIyIGkzMikgKHBhcmFtICR2YXIzIGkzMikgKHBhcmFtICR2YXI0IGkzMikgKHJlc3VsdCBpMzIpCiAgICBsb2NhbC5nZXQgJHZhcjEKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLmRpdl9zCiAgICBsb2NhbC50ZWUgJHZhcjAKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLnJlbV9zCiAgICBsb2NhbC5nZXQgJHZhcjEKICAgIGxvY2FsLmdldCAkdmFyMAogICAgaTMyLmNvbnN0IDEwCiAgICBpMzIubXVsCiAgICBpMzIuc3ViCiAgICBpMzIuYWRkCiAgICBsb2NhbC5nZXQgJHZhcjEKICAgIGkzMi5jb25zdCAxMDAKICAgIGkzMi5kaXZfcwogICAgaTMyLmNvbnN0IDEwCiAgICBpMzIucmVtX3MKICAgIGkzMi5hZGQKICAgIGkzMi5jb25zdCAyCiAgICBpMzIuc2hsCiAgICBpMzIuY29uc3QgMTAyNAogICAgaTMyLmFkZAogICAgaTMyLmxvYWQKICAgIGkzMi5jb25zdCAyMgogICAgaTMyLmFkZAogICkKICAoZnVuYyAkcmR4ICg7MzspIChleHBvcnQgInJkeCIpIChwYXJhbSAkdmFyMCBpMzIpIChwYXJhbSAkdmFyMSBpMzIpIChwYXJhbSAkdmFyMiBpMzIpIChwYXJhbSAkdmFyMyBpMzIpIChwYXJhbSAkdmFyNCBpMzIpIChyZXN1bHQgaTMyKQogICAgbG9jYWwuZ2V0ICR2YXIxCiAgICBpMzIuY29uc3QgMTAwCiAgICBpMzIuZGl2X3MKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLnJlbV9zCiAgICBsb2NhbC5nZXQgJHZhcjEKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLmRpdl9zCiAgICBsb2NhbC50ZWUgJHZhcjAKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLnJlbV9zCiAgICBpMzIuYWRkCiAgICBsb2NhbC50ZWUgJHZhcjIKICAgIGxvY2FsLmdldCAkdmFyMgogICAgbG9jYWwuZ2V0ICR2YXIxCiAgICBsb2NhbC5nZXQgJHZhcjAKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLm11bAogICAgaTMyLnN1YgogICAgaTMyLmFkZAogICAgaTMyLmNvbnN0IDIKICAgIGkzMi5zaGwKICAgIGkzMi5jb25zdCAxMDI0CiAgICBpMzIuYWRkCiAgICBpMzIubG9hZAogICAgaTMyLmFkZAogICAgaTMyLmNvbnN0IDMyCiAgICBpMzIuYWRkCiAgKQogIChmdW5jICRiZHggKDs0OykgKGV4cG9ydCAiYmR4IikgKHBhcmFtICR2YXIwIGkzMikgKHBhcmFtICR2YXIxIGkzMikgKHBhcmFtICR2YXIyIGkzMikgKHBhcmFtICR2YXIzIGkzMikgKHBhcmFtICR2YXI0IGkzMikgKHJlc3VsdCBpMzIpCiAgICBsb2NhbC5nZXQgJHZhcjEKICAgIGkzMi5jb25zdCAxMDAKICAgIGkzMi5kaXZfcwogICAgaTMyLmNvbnN0IDEwCiAgICBpMzIucmVtX3MKICAgIGxvY2FsLmdldCAkdmFyMQogICAgaTMyLmNvbnN0IDEwCiAgICBpMzIuZGl2X3MKICAgIGxvY2FsLnRlZSAkdmFyMAogICAgaTMyLmNvbnN0IDEwCiAgICBpMzIucmVtX3MKICAgIGkzMi5hZGQKICAgIGxvY2FsLnRlZSAkdmFyMgogICAgbG9jYWwuZ2V0ICR2YXIyCiAgICBsb2NhbC5nZXQgJHZhcjEKICAgIGxvY2FsLmdldCAkdmFyMAogICAgaTMyLmNvbnN0IDEwCiAgICBpMzIubXVsCiAgICBpMzIuc3ViCiAgICBpMzIuYWRkCiAgICBpMzIuY29uc3QgMgogICAgaTMyLnNobAogICAgaTMyLmNvbnN0IDEwMjQKICAgIGkzMi5hZGQKICAgIGkzMi5sb2FkCiAgICBpMzIuYWRkCiAgICBpMzIuY29uc3QgNjAKICAgIGkzMi5hZGQKICApCiAgKGZ1bmMgJG5keCAoOzU7KSAoZXhwb3J0ICJuZHgiKSAocGFyYW0gJHZhcjAgaTMyKSAocGFyYW0gJHZhcjEgaTMyKSAocGFyYW0gJHZhcjIgaTMyKSAocGFyYW0gJHZhcjMgaTMyKSAocGFyYW0gJHZhcjQgaTMyKSAocmVzdWx0IGkzMikKICAgIGxvY2FsLmdldCAkdmFyMQogICAgaTMyLmNvbnN0IDEwCiAgICBpMzIuZGl2X3MKICAgIGxvY2FsLnRlZSAkdmFyMAogICAgaTMyLmNvbnN0IDEwCiAgICBpMzIucmVtX3MKICAgIGxvY2FsLnRlZSAkdmFyMgogICAgbG9jYWwuZ2V0ICR2YXIyCiAgICBsb2NhbC5nZXQgJHZhcjEKICAgIGxvY2FsLmdldCAkdmFyMAogICAgaTMyLmNvbnN0IDEwCiAgICBpMzIubXVsCiAgICBpMzIuc3ViCiAgICBpMzIuYWRkCiAgICBsb2NhbC5nZXQgJHZhcjEKICAgIGkzMi5jb25zdCAxMDAKICAgIGkzMi5kaXZfcwogICAgaTMyLmNvbnN0IDEwCiAgICBpMzIucmVtX3MKICAgIGkzMi5hZGQKICAgIGkzMi5jb25zdCAyCiAgICBpMzIuc2hsCiAgICBpMzIuY29uc3QgMTAyNAogICAgaTMyLmFkZAogICAgaTMyLmxvYWQKICAgIGkzMi5hZGQKICAgIGkzMi5jb25zdCA4OAogICAgaTMyLmFkZAogICkKICAoZnVuYyAkbWR4ICg7NjspIChleHBvcnQgIm1keCIpIChwYXJhbSAkdmFyMCBpMzIpIChwYXJhbSAkdmFyMSBpMzIpIChwYXJhbSAkdmFyMiBpMzIpIChwYXJhbSAkdmFyMyBpMzIpIChwYXJhbSAkdmFyNCBpMzIpIChyZXN1bHQgaTMyKQogICAgbG9jYWwuZ2V0ICR2YXIxCiAgICBpMzIuY29uc3QgMTAwCiAgICBpMzIuZGl2X3MKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLnJlbV9zCiAgICBsb2NhbC50ZWUgJHZhcjAKICAgIGxvY2FsLmdldCAkdmFyMAogICAgbG9jYWwuZ2V0ICR2YXIxCiAgICBpMzIuY29uc3QgMTAKICAgIGkzMi5kaXZfcwogICAgbG9jYWwudGVlICR2YXIyCiAgICBpMzIuY29uc3QgMTAKICAgIGkzMi5yZW1fcwogICAgbG9jYWwuZ2V0ICR2YXIxCiAgICBsb2NhbC5nZXQgJHZhcjIKICAgIGkzMi5jb25zdCAxMAogICAgaTMyLm11bAogICAgaTMyLnN1YgogICAgaTMyLmFkZAogICAgaTMyLmFkZAogICAgaTMyLmNvbnN0IDIKICAgIGkzMi5zaGwKICAgIGkzMi5jb25zdCAxMDI0CiAgICBpMzIuYWRkCiAgICBpMzIubG9hZAogICAgaTMyLmFkZAogICAgaTMyLmNvbnN0IDExMAogICAgaTMyLmFkZAogICkKICAoZnVuYyAkc3RhY2tTYXZlICg7NzspIChleHBvcnQgInN0YWNrU2F2ZSIpIChyZXN1bHQgaTMyKQogICAgZ2xvYmFsLmdldCAkZ2xvYmFsMAogICkKICAoZnVuYyAkc3RhY2tSZXN0b3JlICg7ODspIChleHBvcnQgInN0YWNrUmVzdG9yZSIpIChwYXJhbSAkdmFyMCBpMzIpCiAgICBsb2NhbC5nZXQgJHZhcjAKICAgIGdsb2JhbC5zZXQgJGdsb2JhbDAKICApCiAgKGZ1bmMgJHN0YWNrQWxsb2MgKDs5OykgKGV4cG9ydCAic3RhY2tBbGxvYyIpIChwYXJhbSAkdmFyMCBpMzIpIChyZXN1bHQgaTMyKQogICAgZ2xvYmFsLmdldCAkZ2xvYmFsMAogICAgbG9jYWwuZ2V0ICR2YXIwCiAgICBpMzIuc3ViCiAgICBpMzIuY29uc3QgLTE2CiAgICBpMzIuYW5kCiAgICBsb2NhbC50ZWUgJHZhcjAKICAgIGdsb2JhbC5zZXQgJGdsb2JhbDAKICAgIGxvY2FsLmdldCAkdmFyMAogICkKICAoZnVuYyAkX2Vycm5vX2xvY2F0aW9uICg7MTA7KSAoZXhwb3J0ICJfZXJybm9fbG9jYXRpb24iKSAocmVzdWx0IGkzMikKICAgIGkzMi5jb25zdCAxMTg0CiAgKQogIChkYXRhIChpMzIuY29uc3QgMTAyNCkgIlwwNVwwMFwwMFwwMFwwOFwwMFwwMFwwMFwwNFwwMFwwMFwwMFwwN1wwMFwwMFwwMFwwOVwwMFwwMFwwMFwwNFwwMFwwMFwwMFwwNlwwMFwwMFwwMFwwOVwwMFwwMFwwMFwwNVwwMFwwMFwwMFwwNVwwMFwwMFwwMFwwNlwwMFwwMFwwMFwwNVwwMFwwMFwwMFwwM1wwMFwwMFwwMFwwNVwwMFwwMFwwMFwwNFwwMFwwMFwwMFwwNFwwMFwwMFwwMFwwOVwwMFwwMFwwMFwwNlwwMFwwMFwwMFwwNlwwMFwwMFwwMFwwOFwwMFwwMFwwMFwwOFwwMFwwMFwwMFwwNlwwMFwwMFwwMFwwOFwwMFwwMFwwMFwwNlwwMFwwMFwwMFwwNVwwMFwwMFwwMFwwOFwwMFwwMFwwMFwwNFwwMFwwMFwwMFwwOVwwMFwwMFwwMFwwNVwwMFwwMFwwMFwwOVwwMFwwMFwwMFwwOFwwMFwwMFwwMFwwNVwwMFwwMFwwMFwwM1wwMFwwMFwwMFwwNFwwMFwwMFwwMFwwN1wwMFwwMFwwMFwwN1wwMFwwMFwwMFwwNFwwMFwwMFwwMFwwN1wwMFwwMFwwMFwwM1wwMFwwMFwwMFwwOSIpCik="


def eprint(*args):
    print(*args, file=sys.stderr)


def as_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


class NepseLiveClient:
    """Minimal NEPSE API session for the floor-sheet endpoint."""

    def __init__(self, verify_ssl=True):
        try:
            import requests
            from wasmtime import Instance, Module, Store
        except ImportError as exc:
            raise RuntimeError(
                "Live NEPSE mode needs extra packages: pip install requests wasmtime "
                "(in Colab: !pip install -q requests wasmtime)"
            ) from exc
        self.requests = requests
        self.store = Store()
        module = Module(self.store.engine, base64.b64decode(WASM_B64))
        instance = Instance(self.store, module, [])
        exports = instance.exports(self.store)
        self._cdx, self._rdx = exports["cdx"], exports["rdx"]
        self._bdx, self._ndx, self._mdx = exports["bdx"], exports["ndx"], exports["mdx"]
        self.access_token = None
        self.token_details = None
        self._market_open_id = None
        self.session = requests.Session()
        self.session.verify = verify_ssl
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:89.0) Gecko/20100101 Firefox/89.0",
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.5",
            "Connection": "keep-alive",
            "Referer": f"{ROOT_URL}/",
        })

    def _parse_token(self, token_response):
        s = self.store
        n = self._cdx(s, token_response["salt1"], token_response["salt2"], token_response["salt3"], token_response["salt4"], token_response["salt5"])
        l = self._rdx(s, token_response["salt1"], token_response["salt2"], token_response["salt4"], token_response["salt3"], token_response["salt5"])
        o = self._bdx(s, token_response["salt1"], token_response["salt2"], token_response["salt4"], token_response["salt3"], token_response["salt5"])
        p = self._ndx(s, token_response["salt1"], token_response["salt2"], token_response["salt4"], token_response["salt3"], token_response["salt5"])
        q = self._mdx(s, token_response["salt1"], token_response["salt2"], token_response["salt4"], token_response["salt3"], token_response["salt5"])
        i = self._cdx(s, token_response["salt2"], token_response["salt1"], token_response["salt3"], token_response["salt5"], token_response["salt4"])
        r = self._rdx(s, token_response["salt2"], token_response["salt1"], token_response["salt3"], token_response["salt5"], token_response["salt4"])
        sb = self._bdx(s, token_response["salt2"], token_response["salt1"], token_response["salt3"], token_response["salt5"], token_response["salt4"])
        t = self._ndx(s, token_response["salt2"], token_response["salt1"], token_response["salt3"], token_response["salt5"], token_response["salt4"])
        u = self._mdx(s, token_response["salt2"], token_response["salt1"], token_response["salt3"], token_response["salt5"], token_response["salt4"])
        at, rt = token_response["accessToken"], token_response["refreshToken"]
        access = at[0:n] + at[n+1:l] + at[l+1:o] + at[o+1:p] + at[p+1:q] + at[q+1:]
        refresh = rt[0:i] + rt[i+1:r] + rt[r+1:sb] + rt[sb+1:t] + rt[t+1:u] + rt[u+1:]
        return access, refresh

    def _get_access_token(self):
        if self.access_token:
            return
        resp = self.session.request("GET", ROOT_URL + AUTH_API)
        resp.raise_for_status()
        token_response = resp.json()
        for i in range(1, 6):
            token_response[f"salt{i}"] = int(token_response[f"salt{i}"])
        self.access_token, _ = self._parse_token(token_response)
        self.token_details = token_response

    def _fetch_market_open_id(self):
        if self._market_open_id is not None:
            return self._market_open_id
        self._get_access_token()
        resp = self.session.get(ROOT_URL + MARKET_OPEN_API,
                                headers={"Authorization": f"Salter {self.access_token}"})
        resp.raise_for_status()
        self._market_open_id = resp.json()["id"]
        return self._market_open_id

    def _payload_id(self):
        # 'floor-sheet' variant (threshold 4 instead of 5)
        given_id = self._fetch_market_open_id()
        today = datetime.now().day
        payload_id = DUMMY_DATA[given_id] + given_id + 2 * today
        index_value = 1 if payload_id % 10 < 4 else 3
        return (payload_id
                + self.token_details.get(f"salt{index_value+1}", 0) * today
                - self.token_details.get(f"salt{index_value}", 0))

    def _refresh_token(self):
        self.access_token = None
        self._market_open_id = None
        self._get_access_token()

    def _post_floorsheet_page(self, page, size, attempts=3):
        # NEPSE occasionally returns transient 404/5xx mid-pagination; retry
        # the page with a refreshed token instead of aborting the fetch.
        import time
        params = {"page": str(page), "size": str(size), "sort": "contractId,desc"}
        last_exc = None
        for attempt in range(1, attempts + 1):
            self._get_access_token()
            headers = {"Authorization": f"Salter {self.access_token}"}
            try:
                resp = self.session.post(ROOT_URL + FLOOR_SHEET_API,
                                         json={"id": self._payload_id()},
                                         params=params, headers=headers, timeout=60)
            except self.requests.RequestException as exc:
                last_exc = exc
                resp = None
            if resp is not None and resp.status_code == 200:
                return resp.json()
            if resp is not None and resp.status_code == 400:
                resp.raise_for_status()  # genuine bad request: do not retry
            if resp is not None:
                last_exc = self.requests.HTTPError(
                    f"HTTP {resp.status_code} for URL: {resp.url}", response=resp)
            if attempt < attempts:
                eprint(f"warning: page {page} attempt {attempt}/{attempts} failed ({last_exc}); "
                       "refreshing token and retrying...")
                time.sleep(2 * attempt)
                self._refresh_token()
        raise RuntimeError(f"floor-sheet page {page} failed after {attempts} attempts: {last_exc}")

    def fetch_all(self, page_size=500):
        records, page = [], 0
        while True:
            result = self._post_floorsheet_page(page, page_size)
            floorsheets = result.get("floorsheets", {}) if isinstance(result, dict) else {}
            content = floorsheets.get("content", [])
            if not content:
                break
            for c in content:
                records.append({
                    "contract_id": c.get("contractId"),
                    "date": c.get("businessDate", ""),
                    "stock_id": c.get("stockId"),
                    "symbol": c.get("stockSymbol", ""),
                    "security_name": c.get("securityName", ""),
                    "buyer": as_int(c.get("buyerMemberId")),
                    "buyer_name": c.get("buyerBrokerName", ""),
                    "seller": as_int(c.get("sellerMemberId")),
                    "seller_name": c.get("sellerBrokerName", ""),
                    "qty": c.get("contractQuantity"),
                    "rate": c.get("contractRate"),
                    "amount": c.get("contractAmount"),
                    "time": c.get("tradeTime", ""),
                })
            if page >= floorsheets.get("totalPages", 1) - 1:
                break
            page += 1
            print(f"\r  fetched {len(records)} trades so far (page {page})...",
                  end="", file=sys.stderr, flush=True)
        print(file=sys.stderr)
        totals = {"trades": len(records),
                  "qty": sum(r["qty"] or 0 for r in records),
                  "amount": sum(r["amount"] or 0 for r in records)}
        return records, totals


def write_output(records, totals, day, fmt, out_path):
    path = out_path
    if fmt == "csv":
        with open(path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows({k: r.get(k, "") for k in FIELDS} for r in records)
    else:
        payload = {
            "date": day,
            "source": "NEPSE Official API (nepalstock.com), fetched live",
            "totalTrades": totals.get("trades", len(records)),
            "totalQty": totals.get("qty"),
            "totalAmount": totals.get("amount"),
            "columns": FIELDS,
            "records": records,
        }
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, separators=(",", ":"))


def _clean_argv(argv):
    """Strip Jupyter/Colab kernel-launch args (-f <kernel>.json) from argv.

    When run inside a notebook kernel instead of as a subprocess, sys.argv
    belongs to the kernel launcher and argparse would reject '-f'. This
    script has no -f option, so dropping that pair is safe. Explicit argv
    (tests/API use) is passed through unchanged.
    """
    if argv is not None:
        return argv
    args = sys.argv[1:]
    cleaned, i = [], 0
    while i < len(args):
        if args[i] == "-f" and i + 1 < len(args) and args[i + 1].endswith(".json"):
            i += 2
            continue
        cleaned.append(args[i])
        i += 1
    return cleaned


def main(argv=None):
    argv = _clean_argv(argv)
    p = argparse.ArgumentParser(prog="fetch_today_floorsheet.py",
                                description="Fetch today's NEPSE floor sheet directly from nepalstock.com (CSV by default).")
    p.add_argument("--format", choices=["json", "csv"], default="csv",
                   help="output format (default: csv; use --format json for JSON)")
    p.add_argument("--output", "-o", help="output file (default: floorsheet_<businessDate>.<ext>)")
    p.add_argument("--output-dir", help="save day-wise as <dir>/<businessDate>.<ext> (overrides -o)")
    p.add_argument("--symbol", help="keep only this stock symbol, e.g. NABIL")
    p.add_argument("--insecure", action="store_true", help="skip SSL verification")
    args = p.parse_args(argv)

    try:
        client = NepseLiveClient(verify_ssl=not args.insecure)
        records, totals = client.fetch_all()
    except Exception as exc:
        eprint(f"error: fetching today's floor sheet failed: {exc}")
        return 1

    if not records:
        eprint("error: NEPSE returned no trades (market closed / holiday, or pre-open).")
        return 1

    # Name the output after the businessDate NEPSE actually returned
    # (previous trading day when run pre-open/weekend).
    day = Counter(r["date"] for r in records if r["date"]).most_common(1)[0][0]

    if args.symbol:
        sym = args.symbol.upper()
        records = [r for r in records if (r.get("symbol") or "").upper() == sym]

    ext = "csv" if args.format == "csv" else "json"
    if args.output_dir:
        out_dir = Path(args.output_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"{day}.{ext}"
    else:
        out_path = Path(args.output) if args.output else Path(f"floorsheet_{day}.{ext}")
    write_output(records, totals, day, args.format, out_path)
    print(f"{day}  source=nepse live (nepalstock.com)  trades={len(records)}  "
          f"qty={totals.get('qty')}  amount={totals.get('amount')}  -> {out_path}")
    return 0


if __name__ == "__main__":
    # Inside a Jupyter/Colab kernel (pasted into a cell / exec()'d), sys.exit()
    # surfaces as a SystemExit traceback; just run main() and swallow it there.
    # As a normal subprocess (!python fetch_today_floorsheet.py ...) exit codes propagate.
    try:
        _in_kernel = get_ipython() is not None  # noqa: F821 - only defined under IPython
    except Exception:
        _in_kernel = False
    if _in_kernel:
        try:
            main()
        except SystemExit:
            pass
    else:
        sys.exit(main())
