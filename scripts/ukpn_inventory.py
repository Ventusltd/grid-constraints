"""Authenticated UKPN inventory and bounded export measurement.
No response bodies, row values, secrets or restricted data are persisted.
"""
import csv
import datetime as dt
import hashlib
import io
import json
import os
import re
import tempfile
import time
import urllib.error
import urllib.request

BASE = "https://ukpowernetworks.opendatasoft.com/api/explore/v2.1/catalog/datasets/"
DATASETS = (
    "ukpn-constraints-real-time-meter-readings",
    "ukpn-constraint-breaches-history",
    "ukpn-real-time-curtailment-data",
    "ukpn-curtailment-events-site-specific",
)
MAX_BYTES = 512 * 1024 * 1024
KEY = os.environ.get("UKPN_API_KEY", "").strip()
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None
OPENER = urllib.request.build_opener(NoRedirect())
def open_source(path):
    for attempt in range(3):
        try:
            return OPENER.open(urllib.request.Request(BASE + path, headers={
                "Authorization": "Apikey " + KEY, "Accept-Encoding": "identity",
                "User-Agent": "GlobalGrid2050-GC50/1.0",
            }), timeout=90)
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 502, 503, 504) or attempt == 2:
                raise
        except (OSError, TimeoutError):
            if attempt == 2:
                raise
        time.sleep(2 ** attempt)
def get_json(path):
    with open_source(path) as response:
        raw = response.read(4 * 1024 * 1024 + 1)
    if len(raw) > 4 * 1024 * 1024:
        raise ValueError("metadata exceeded bound")
    return json.loads(raw)
def status(e):
    return {"status": "http_error", "http_status": e.code} if isinstance(e, urllib.error.HTTPError) else {"status": type(e).__name__}
def field_inventory(metadata):
    result = []
    for field in metadata.get("fields", []):
        name, kind = field.get("name"), field.get("type")
        if isinstance(name, str) and re.fullmatch(r"[A-Za-z0-9_]{1,100}", name):
            result.append({"name": name, "type": kind if kind in ("text","int","double","date","datetime","boolean","geo_point_2d","geo_shape","decimal","integer") else "other"})
    return result
def measure_export(dataset):
    # Temporary file is never uploaded or printed; deleted when context exits.
    digest = hashlib.sha256()
    size = 0
    with tempfile.TemporaryFile() as tmp:
        with open_source(dataset + "/exports/csv") as response:
            mime = response.headers.get_content_type()
            if mime not in ("text/csv", "application/csv", "application/octet-stream", "text/plain"):
                raise ValueError("unexpected export content type")
            while True:
                block = response.read(1024 * 1024)
                if not block:
                    break
                size += len(block)
                if size > MAX_BYTES:
                    raise ValueError("export exceeded configured 512 MiB limit")
                digest.update(block)
                tmp.write(block)
        tmp.seek(0)
        with io.TextIOWrapper(tmp, encoding="utf-8-sig", newline="") as text:
            sample = text.read(32768)
            text.seek(0)
            try:
                dialect = csv.Sniffer().sniff(sample, delimiters=",;\t")
            except csv.Error:
                dialect = csv.excel
            rows = csv.reader(text, dialect)
            header = next(rows, None)
            if not header:
                raise ValueError("empty export")
            count = sum(1 for row in rows if row)
    return {"status":"measured_not_published","csv_bytes":size,"csv_rows":count,"sha256":digest.hexdigest()}
def auth_diagnostic():
    # Public catalogue control distinguishes invalid credentials from dataset access.
    base = BASE.rstrip("/")
    target = base + "?limit=1"
    def probe(auth):
        headers = {"Accept": "application/json", "User-Agent": "GlobalGrid2050-GC50/1.0"}
        if auth:
            headers["Authorization"] = "Apikey " + KEY
        try:
            with OPENER.open(urllib.request.Request(target, headers=headers), timeout=30) as response:
                return {"http_status": response.status}
        except urllib.error.HTTPError as e:
            return {"http_status": e.code}
        except Exception as e:
            return {"status": type(e).__name__}
    return {"catalogue_anonymous": probe(False), "catalogue_authenticated": probe(True)}
def main():
    if not KEY:
        print("UKPN_API_KEY missing")
        return 2
    receipt = {"schema":"gc50.acquisition-receipt.v1","utc":dt.datetime.now(dt.timezone.utc).isoformat(),"datasets":[]}
    receipt["authentication_control"] = auth_diagnostic()
    print(json.dumps({"authentication_control": receipt["authentication_control"]}), flush=True)
    for dataset in DATASETS:
        entry = {"id":dataset}
        try:
            metadata = get_json(dataset)
            entry["metadata"] = {"status":"ok","fields":field_inventory(metadata)}
        except Exception as e:
            entry["metadata"] = status(e)
        try:
            # limit=0 asks for a count, not customer records.
            record = get_json(dataset + "/records?limit=0")
            count = record.get("total_count")
            entry["records"] = {"status":"ok","total_count":count if type(count) is int else None}
        except Exception as e:
            entry["records"] = status(e)
        if dataset in DATASETS[:2] and entry["records"]["status"] == "ok":
            try:
                entry["export"] = measure_export(dataset)
            except Exception as e:
                entry["export"] = status(e)
        else:
            entry["export"] = {"status":"not_exported_pending_scope_review"}
        receipt["datasets"].append(entry)
        print(json.dumps(entry, separators=(",",":")), flush=True)
    os.makedirs("receipts", exist_ok=True)
    with open("receipts/ukpn-inventory.json","w",encoding="utf-8") as out:
        json.dump(receipt,out,indent=2)
        out.write("\n")
    return 0 if all(e["records"]["status"]=="ok" for e in receipt["datasets"][:2]) else 1
if __name__ == "__main__":
    raise SystemExit(main())
