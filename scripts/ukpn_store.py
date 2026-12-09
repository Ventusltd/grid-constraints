"""Store licensed, projected UKPN snapshots with exact row and byte receipts.
Only explicitly allowlisted fields are persisted. No raw exports in git.
"""
import csv
import datetime as dt
import gzip
import hashlib
import io
import json
from pathlib import Path
import sys
import urllib.parse
import ukpn_inventory as api

FIELDS = {
    "ukpn-constraints-real-time-meter-readings": [
        "timestamp", "constraint_id", "present_amps_value", "trim_amps",
        "release_limit_amps", "breach_flag", "utilisation_percentage",
    ],
    "ukpn-constraint-breaches-history": [
        "start_time_utc", "end_time_utc", "duration_hours",
        "total_der_access_reduction_kwh", "event_id", "constraint_id",
        "constraint_voltage_kv",
    ],
}
LICENCE = "https://creativecommons.org/licenses/by/4.0/"
def snapshot(dataset, fields, dest):
    metadata = api.get_json(dataset)
    names = {field.get("name") for field in metadata.get("fields", [])}
    if not set(fields) <= names:
        raise ValueError("source schema changed")
    before = api.get_json(dataset + "/records?limit=0").get("total_count")
    if type(before) is not int or before <= 0:
        raise ValueError("unverified source count")
    # Only selected columns are requested from the publisher.
    query = urllib.parse.urlencode({"select": ",".join(fields), "use_labels": "false"})
    path = dataset + "/exports/csv?" + query
    with api.open_source(path) as response:
        if response.headers.get_content_type() not in (
            "text/csv", "application/csv", "application/octet-stream", "text/plain"
        ):
            raise ValueError("unexpected content type")
        raw = response.read(api.MAX_BYTES + 1)
    if len(raw) > api.MAX_BYTES:
        raise ValueError("export exceeded bound")
    content = raw.decode("utf-8-sig")
    dialect = csv.Sniffer().sniff(content[:32768], delimiters=",;\t")
    reader = csv.DictReader(io.StringIO(content, newline=""), dialect=dialect)
    # Fail closed if the server ignored the projection or changed labels.
    if set(reader.fieldnames or []) != set(fields) or len(reader.fieldnames or []) != len(fields):
        raise ValueError("projected export header mismatch")
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    count = 0
    for row in reader:
        if None in row or any(row[f] is None for f in fields):
            raise ValueError("malformed CSV")
        writer.writerow({f: row[f] for f in fields})
        count += 1
    after = api.get_json(dataset + "/records?limit=0").get("total_count")
    if count <= 0 or count not in (before, after):
        raise ValueError("source count mismatch")
    encoded = output.getvalue().encode("utf-8")
    packed = gzip.compress(encoded, compresslevel=9, mtime=0)
    if len(packed) >= 90_000_000:
        raise ValueError("partition exceeds 90 MB")
    if gzip.decompress(packed) != encoded:
        raise ValueError("round trip failure")
    filename = dataset + ".csv.gz"
    (dest / filename).write_bytes(packed)
    return {
        "dataset": dataset, "source": "https://ukpowernetworks.opendatasoft.com/explore/assets/" + dataset + "/",
        "attribution": "UK Power Networks, CC BY 4.0; field-projected CSV, compressed by GlobalGrid2050",
        "licence": LICENCE, "fields": fields, "omitted_fields": sorted(names-set(fields)),
        "rows": count, "source_count_before": before, "source_count_after": after,
        "download_bytes": len(raw), "csv_bytes": len(encoded), "stored_bytes": len(packed),
        "sha256": hashlib.sha256(packed).hexdigest(), "path": filename,
    }
def main():
    if not api.KEY:
        print("UKPN_API_KEY missing")
        return 2
    now = dt.datetime.now(dt.timezone.utc)
    dest = Path("data/ukpn/snapshots") / now.strftime("%Y%m%dT%H%M%SZ")
    dest.mkdir(parents=True, exist_ok=False)
    results = []
    for dataset, fields in FIELDS.items():
        try:
            result = snapshot(dataset, fields, dest)
        except Exception as e:
            print(json.dumps({"dataset":dataset, "failure":api.status(e)}), flush=True)
            return 1
        results.append(result)
        print(json.dumps(result, separators=(",",":")), flush=True)
    receipt = {"schema":"gc50.projected-snapshot.v1","captured_utc":now.isoformat(),
               "datasets":results,"rows":sum(r["rows"] for r in results),
               "stored_bytes":sum(r["stored_bytes"] for r in results),
               "notes":"Live feed is a snapshot, not an established minute-by-minute historical archive. Customer names and unreviewed free-text fields omitted. Site-specific data held pending public_flag semantics and redistribution review."}
    (dest/"manifest.json").write_text(json.dumps(receipt,indent=2)+"\n",encoding="utf-8")
    print("GC50_STORAGE_RECEIPT "+json.dumps(receipt,separators=(",",":")),flush=True)
    # Measure site-specific export separately; never persist its raw records.
    try:
        site = api.measure_export("ukpn-curtailment-events-site-specific")
        print("GC50_SITE_MEASUREMENT "+json.dumps(site,separators=(",",":")),flush=True)
    except Exception as e:
        print("GC50_SITE_MEASUREMENT "+json.dumps(api.status(e)),flush=True)
    return 0
if __name__ == "__main__":
    sys.exit(main())
