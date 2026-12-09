"""GC-50 Turn 07: deterministic, conservative row reconciliation.

Only reviewed projected inputs. Conflicting candidate keys never select a winner.
Outputs are local staging data, not a public pointer or a new source snapshot.
"""
from dataclasses import fields, asdict
from decimal import Decimal
from datetime import datetime
from pathlib import Path
from collections import defaultdict, Counter
import argparse
import csv
import gzip
import hashlib
import io
import json
import os
import tempfile

import ukpn_canonical as c

VERSION = "gc50.normalised.v1"
MAX_PACKED = 90_000_000
MAX_CSV = 64_000_000
MAX_ROWS = 250_000
MAX_OUTPUT = 160_000_000

def digest(data):
    return hashlib.sha256(data).hexdigest()

def decimal_text(value):
    # Exact and context-independent; never round or expand a large exponent.
    sign, digits, exponent = value.as_tuple()
    if not any(digits):
        return "0"
    while len(digits) > 1 and digits[-1] == 0:
        digits, exponent = digits[:-1], exponent + 1
    return str(Decimal((sign, digits, exponent)))

def encode(value):
    if isinstance(value, Decimal):
        return decimal_text(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (tuple, list)):
        return [encode(x) for x in value]
    if isinstance(value, dict):
        return {k: encode(v) for k,v in value.items()}
    return value

def canonical_json(value):
    return json.dumps(encode(value), sort_keys=True, ensure_ascii=True,
                      separators=(",", ":"), allow_nan=False)

def row_identity(provenance):
    return canonical_json(asdict(provenance))

def payload(row):
    return {f.name: getattr(row, f.name) for f in fields(row) if f.name != "provenance"}

def key_text(row):
    # Dataset is part of the key namespace; observed candidate, not a proven universal identity.
    return canonical_json([row.provenance.dataset, *row.candidate_key])

def row_ref(provenance):
    return encode(asdict(provenance))

def safe_invalid_reason(error):
    # Never copy input values, free text, or arbitrary exception strings into a receipt.
    known = {"row schema mismatch", "invalid or timezone-naive timestamp",
             "invalid decimal", "nonfinite decimal", "blank or padded identifier",
             "unreviewed enum", "invalid historical duration", "invalid provenance",
             "provenance mismatch", "unknown type"}
    message = str(error)
    return message if message in known else "typed_validation_failed"

def read_projected(path):
    """Yield each row with its provenance; integrity failures abort entire run.

    Invalid typed rows are quarantinable. Structural source/manifest failures are not.
    """
    manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
    c.require(manifest["schema"] == "gc50.projected-snapshot.v1", "unknown manifest schema")
    entries = manifest["datasets"]
    c.require(len(entries) == 2 and {e["dataset"] for e in entries} == {c.METER,c.HISTORY},
              "dataset set mismatch")
    captured = c.timestamp(manifest["captured_utc"])
    total = packed_total = 0
    for entry in sorted(entries, key=lambda e:e["dataset"]):
        dataset = entry["dataset"]
        names = [f[0] for f in c.SCHEMA["datasets"][dataset]["fields"]]
        c.require(entry["fields"] == names and entry["path"] == dataset + ".csv.gz",
                  "manifest projection mismatch")
        c.require(entry["licence"] == c.SCHEMA["licence_url"], "licence mismatch")
        source = path / entry["path"]
        c.require(0 < source.stat().st_size <= MAX_PACKED, "compressed input exceeds bound")
        c.require(0 < entry["csv_bytes"] <= MAX_CSV, "declared CSV exceeds bound")
        c.require(0 < entry["rows"] <= MAX_ROWS, "declared row count exceeds bound")
        packed = source.read_bytes()
        c.require(len(packed) == entry["stored_bytes"] and digest(packed) == entry["sha256"],
                  "snapshot integrity mismatch")
        with gzip.GzipFile(fileobj=io.BytesIO(packed)) as stream:
            raw = stream.read(MAX_CSV + 1)
        c.require(len(raw) <= MAX_CSV, "expanded CSV exceeds bound")
        c.require(len(raw) == entry["csv_bytes"], "CSV size mismatch")
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8"), newline=""), strict=True)
        c.require(reader.fieldnames == names, "CSV header mismatch")
        count = 0
        for count, row in enumerate(reader, 1):
            p = c.Provenance(c.SCHEMA["operator"], dataset, path.name, captured, entry["sha256"], count)
            # Shape failures can contain unintended extra fields: abort rather than stage.
            c.require(None not in row and all(v is not None for v in row.values()), "malformed CSV row")
            yield p, row
        c.require(count == entry["rows"], "row count mismatch")
        total += count
        packed_total += len(packed)
    c.require(total == manifest["rows"] and packed_total == manifest["stored_bytes"],
              "manifest totals mismatch")

def reconcile(records):
    groups = defaultdict(list)
    ledger = []
    accepted = []
    seen = set()
    counts = Counter()
    for provenance, raw in records:
        identity = row_identity(provenance)
        c.require(identity not in seen, "duplicate source-row provenance")
        c.require(len(seen) < MAX_ROWS, "aggregate row count exceeds bound")
        seen.add(identity)
        counts[provenance.dataset] += 1
        try:
            row = c.parse_row(provenance.dataset, raw, provenance)
        except (ValueError, OverflowError) as error:
            ledger.append({"source":row_ref(provenance), "disposition":"invalid",
                           "reason":safe_invalid_reason(error)})
            continue
        body = encode(payload(row))
        key = key_text(row)
        groups[key].append((identity, row_ref(provenance), body, digest(canonical_json(body).encode())))
    for key in sorted(groups):
        rows = sorted(groups[key], key=lambda r:r[0])
        # Equality uses canonical payload itself, not solely a hash.
        variants = {canonical_json(r[2]) for r in rows}
        if len(variants) > 1:
            for _, ref, _, payload_sha in rows:
                ledger.append({"source":ref,"candidate_key":json.loads(key),
                               "payload_sha256":payload_sha,"disposition":"conflict",
                               "reason":"multiple_distinct_payloads_no_winner"})
            continue
        _, representative, body, payload_sha = rows[0]
        accepted.append({"source":representative,"candidate_key":json.loads(key),
                         "payload":body,"payload_sha256":payload_sha})
        for index, (_,ref,_,sha) in enumerate(rows):
            entry = {"source":ref,"candidate_key":json.loads(key),"payload_sha256":sha,
                     "disposition":"duplicate" if index else "accepted"}
            if index:
                entry["representative"] = representative
            ledger.append(entry)
    ledger.sort(key=lambda entry:canonical_json(entry["source"]))
    dispositions = Counter(e["disposition"] for e in ledger)
    c.require(len(ledger) == len(seen) == sum(counts.values()), "unreconciled source rows")
    c.require(len(accepted) == dispositions["accepted"], "accepted count mismatch")
    receipt = {"schema":VERSION,"source_rows":sum(counts.values()),
               "source_rows_by_dataset":dict(sorted(counts.items())),
               "dispositions":{k:dispositions[k] for k in ("accepted","duplicate","conflict","invalid")},
               "policy":"equal typed payloads collapse with full provenance ledger; all differing candidate-key variants held; no winner; no imputation"}
    return accepted, ledger, receipt

def jsonl(records):
    return "".join(canonical_json(record)+"\n" for record in records).encode("utf-8")

def stage(paths, destination):
    # All inputs consumed and reconciled before creating any output directory.
    accepted, ledger, receipt = reconcile(
        pair for path in sorted(paths, key=str) for pair in read_projected(path))
    output = {"accepted.jsonl":jsonl(accepted),"dispositions.jsonl":jsonl(ledger)}
    c.require(sum(map(len, output.values())) <= MAX_OUTPUT, "staged output exceeds bound")
    receipt["files"] = {name:{"bytes":len(data),"sha256":digest(data)}
                        for name,data in sorted(output.items())}
    output["receipt.json"] = (canonical_json(receipt)+"\n").encode("utf-8")
    destination = Path(destination)
    if destination.exists():
        raise FileExistsError("staging destination already exists")
    # Atomic directory rename on same filesystem; no latest pointer mutation.
    with tempfile.TemporaryDirectory(dir=destination.parent) as temporary:
        prepared = Path(temporary)/"prepared"
        prepared.mkdir()
        for name,data in output.items():
            (prepared/name).write_bytes(data)
        os.rename(prepared,destination)
    return receipt

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", action="append", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    print(canonical_json(stage(args.snapshot or [c.SNAP],args.out)))

if __name__ == "__main__":
    main()
