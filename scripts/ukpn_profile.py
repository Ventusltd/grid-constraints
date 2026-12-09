"""GC-50 Turn 05: reproducible, offline audit of the committed projected snapshot."""
import csv
import collections
import datetime as dt
import decimal
import gzip
import hashlib
import io
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
SNAP = ROOT / "data/ukpn/snapshots/20261209T132432Z"
OUT = ROOT / "reports/ukpn/20261209T132432Z-profile.json"
SPECS = {
    "ukpn-constraints-real-time-meter-readings": {
        "times": ["timestamp"],
        "numeric": {"present_amps_value":"A", "trim_amps":"A", "release_limit_amps":"A", "utilisation_percentage":"percent"},
        "keys": [["constraint_id"], ["constraint_id","timestamp"]],
        "categories": ["breach_flag"]
    },
    "ukpn-constraint-breaches-history": {
        "times": ["start_time_utc","end_time_utc"],
        "numeric": {"duration_hours":"h", "total_der_access_reduction_kwh":"kWh", "constraint_voltage_kv":"kV"},
        "keys": [["event_id"], ["constraint_id","start_time_utc","end_time_utc"], ["constraint_id","event_id"]],
        "categories": ["constraint_voltage_kv"]
    }
}
def parse_time(v):
    t = dt.datetime.fromisoformat(v.replace("Z","+00:00"))
    if t.tzinfo is None:
        raise ValueError("no timezone")
    return t.astimezone(dt.timezone.utc)
def percentile(values, p):
    return values[(len(values)-1)*p//100] if values else None
def number(v):
    d = decimal.Decimal(v)
    if not d.is_finite():
        raise ValueError("not finite")
    return d
def key_stats(rows, fields):
    c = collections.Counter(tuple(r[f] for f in fields) for r in rows if all(r[f] != "" for f in fields))
    return {"fields": fields, "distinct_complete_keys":len(c), "missing_key_rows":len(rows)-sum(c.values()),
            "duplicate_key_rows":sum(n-1 for n in c.values()), "duplicate_key_groups":sum(n>1 for n in c.values())}
def profile(entry):
    dataset = entry["dataset"]
    spec = SPECS[dataset]
    packed = (SNAP / entry["path"]).read_bytes()
    assert len(packed) == entry["stored_bytes"]
    assert hashlib.sha256(packed).hexdigest() == entry["sha256"]
    raw = gzip.decompress(packed)
    assert len(raw) == entry["csv_bytes"]
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8"), newline=""))
    assert reader.fieldnames == entry["fields"]
    rows = list(reader)
    assert len(rows) == entry["rows"] and all(None not in r and all(v is not None for v in r.values()) for r in rows)
    result = {"dataset":dataset,"rows":len(rows),"sha256":entry["sha256"],"stored_bytes":len(packed),
              "fields":reader.fieldnames,
              "null_or_empty":{f:sum(not r[f].strip() for r in rows) for f in reader.fieldnames},
              "exact_duplicate_rows":len(rows)-len({tuple(r[f] for f in reader.fieldnames) for r in rows}),
              "keys":[key_stats(rows,k) for k in spec["keys"]],
              "distinct_constraint_ids":len({r["constraint_id"] for r in rows if r["constraint_id"]}),
              "timestamps":{},"numeric":{},"categories":{}}
    parsed = {}
    for field in spec["times"]:
        timestamps = []
        invalid = 0
        for row in rows:
            try:
                timestamps.append(parse_time(row[field]) if row[field] else None)
            except (ValueError,OverflowError):
                timestamps.append(None)
                invalid += 1
        parsed[field] = timestamps
        present = sorted(t for t in timestamps if t is not None)
        dates = collections.Counter(t.date().isoformat() for t in present)
        months = collections.Counter(t.strftime("%Y-%m") for t in present)
        result["timestamps"][field] = {"valid":len(present),"invalid_nonempty":invalid,
            "min_utc":present[0].isoformat() if present else None,"max_utc":present[-1].isoformat() if present else None,
            "distinct_timestamps":len(set(present)),"distinct_utc_days":len(dates),"monthly_rows":dict(sorted(months.items()))}
    for field, unit in spec["numeric"].items():
        values = []
        invalid = 0
        for row in rows:
            if not row[field].strip():
                continue
            try:
                values.append(number(row[field]))
            except (decimal.InvalidOperation,ValueError):
                invalid += 1
        values.sort()
        result["numeric"][field] = {"unit":unit,"valid":len(values),"invalid_nonempty":invalid,
            "negative":sum(v<0 for v in values),"zero":sum(v==0 for v in values),
            "min":str(values[0]) if values else None,"max":str(values[-1]) if values else None,
            "p50":str(percentile(values,50)) if values else None,
            "p95":str(percentile(values,95)) if values else None}
    for f in spec["categories"]:
        result["categories"][f]=dict(sorted(collections.Counter(r[f] for r in rows).items()))
    if dataset.endswith("breaches-history"):
        comparable=negative=mismatch=0
        for row, a,b in zip(rows,parsed["start_time_utc"],parsed["end_time_utc"]):
            if a is None or b is None: continue
            negative+=b<a
            if not row["duration_hours"]: continue
            try: expected=number(row["duration_hours"])
            except (ValueError,decimal.InvalidOperation): continue
            comparable+=1
            mismatch+=abs(decimal.Decimal(str((b-a).total_seconds()))/3600-expected)>decimal.Decimal("0.01")
        result["duration_audit"]={"comparable":comparable,"end_before_start":negative,
                                  "difference_over_0_01h":mismatch}
    else:
        by_id=collections.defaultdict(set)
        for row,t in zip(rows,parsed["timestamp"]):
            if t is not None and row["constraint_id"]: by_id[row["constraint_id"]].add(t)
        gaps=[]
        for times in by_id.values():
            seq=sorted(times)
            gaps.extend(int((b-a).total_seconds()) for a,b in zip(seq,seq[1:]))
        result["within_constraint_timestamp_gaps"]={"pairs":len(gaps),"min_s":min(gaps,default=None),
            "max_s":max(gaps,default=None),"exact_60s":sum(g==60 for g in gaps),
            "warning":"Single snapshot cannot establish ongoing cadence or historical availability."}
        result["utilisation_over_100_percent"]=sum(number(r["utilisation_percentage"])>100 for r in rows if r["utilisation_percentage"].strip())
    return result
def main():
    manifest=json.loads((SNAP/"manifest.json").read_text())
    profiles=[profile(e) for e in manifest["datasets"]]
    assert sum(p["rows"] for p in profiles)==manifest["rows"]
    assert sum(p["stored_bytes"] for p in profiles)==manifest["stored_bytes"]
    report={"schema":"gc50.source-profile.v1","snapshot":SNAP.name,"snapshot_commit":"ad4064f3e110e55a73e6d2d335a88de1303ab5e9",
            "capture_utc":manifest["captured_utc"],"rows":manifest["rows"],"stored_bytes":manifest["stored_bytes"],
            "profiles":profiles,"method":"Read-only audit of immutable projected source CSVs; decimal stats, UTC timestamps, exact row and candidate-key duplicates. No imputation, deduplication, aggregation or inferred engineering limits.",
            "gates":["Retain all source observations pending duplicate-key semantics review.",
            "Do not treat sum of historic kWh as unique energy loss until event grain is established.",
            "A real-time snapshot is not a continuous time series.",
            "Site-specific dataset and fourth candidate endpoint remain unresolved; excluded."]}
    output=json.dumps(report,indent=2,sort_keys=True)+"\n"
    if "--check" in sys.argv:
        assert OUT.read_text()==output,"report is not reproducible"
    else:
        OUT.parent.mkdir(parents=True,exist_ok=True)
        OUT.write_text(output)
    print("GC50_PROFILE "+json.dumps(report,separators=(",",":")),flush=True)
if __name__=="__main__":
    main()
