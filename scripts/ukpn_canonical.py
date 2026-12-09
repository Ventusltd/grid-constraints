"""GC-50 Turn 06: typed observations, immutable provenance, offline validation.

No data publication or mutation. Candidate keys are not uniqueness constraints.
"""
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
import collections
import csv
import gzip
import hashlib
import io
import json
import re

ROOT = Path(__file__).resolve().parents[1]
METER = "ukpn-constraints-real-time-meter-readings"
HISTORY = "ukpn-constraint-breaches-history"
SCHEMA = json.loads((ROOT / "schemas/gc50-canonical-v1.json").read_text())
SNAP = ROOT / "data/ukpn/snapshots/20261209T132432Z"

@dataclass(frozen=True)
class Provenance:
    operator: str
    dataset: str
    snapshot_id: str
    captured_utc: datetime
    source_sha256: str
    source_row_ordinal: int

@dataclass(frozen=True)
class MeterObservation:
    provenance: Provenance
    timestamp: datetime
    constraint_id: str
    present_amps_value: Decimal
    trim_amps: Decimal
    release_limit_amps: Decimal
    breach_flag: str
    utilisation_percentage: Decimal

    @property
    def candidate_key(self):
        return self.provenance.operator, self.constraint_id, self.timestamp

@dataclass(frozen=True)
class HistoricalBreach:
    provenance: Provenance
    start_time_utc: datetime
    end_time_utc: datetime
    duration_hours: Decimal
    total_der_access_reduction_kwh: Decimal
    event_id: str
    constraint_id: str
    constraint_voltage_kv: Decimal

    @property
    def candidate_key(self):
        return self.provenance.operator, self.constraint_id, self.event_id

def timestamp(raw):
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})", raw):
        raise ValueError("invalid or timezone-naive timestamp")
    return datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(timezone.utc)

def exact_decimal(raw):
    if not re.fullmatch(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", raw):
        raise ValueError("invalid decimal")
    try:
        result = Decimal(raw)
    except InvalidOperation as exc:
        raise ValueError("invalid decimal") from exc
    if not result.is_finite():
        raise ValueError("nonfinite decimal")
    return result

def identifier(raw):
    if not raw or not raw.strip() or raw != raw.strip():
        raise ValueError("blank or padded identifier")
    return raw

def parse_row(dataset, row, provenance):
    spec = SCHEMA["datasets"][dataset]
    names = [f[0] for f in spec["fields"]]
    if provenance.dataset != dataset or provenance.operator != SCHEMA["operator"]:
        raise ValueError("provenance mismatch")
    if not re.fullmatch(r"[a-f0-9]{64}", provenance.source_sha256) or provenance.source_row_ordinal < 1:
        raise ValueError("invalid provenance")
    if set(row) != set(names) or any(not isinstance(row[n], str) or not row[n] for n in names):
        raise ValueError("row schema mismatch")
    result = {}
    for name, kind, unit in spec["fields"]:
        value = row[name]
        if kind == "timestamp[UTC]":
            result[name] = timestamp(value)
        elif kind == "decimal":
            result[name] = exact_decimal(value)
        elif kind == "string":
            result[name] = identifier(value)
        else:
            raise ValueError("unknown type")
    # Enum policy is review-gated, not an assertion that only these values can exist.
    for name, allowed in spec["observed_enums"].items():
        if result[name] not in ([Decimal(v) for v in allowed] if isinstance(result[name], Decimal) else allowed):
            raise ValueError("unreviewed enum")
    if dataset == METER:
        return MeterObservation(provenance, **result)
    if result["end_time_utc"] < result["start_time_utc"] or result["duration_hours"] < 0:
        raise ValueError("invalid historical duration")
    return HistoricalBreach(provenance, **result)

def require(condition, reason):
    if not condition:
        raise ValueError(reason)

def read_snapshot(path):
    manifest = json.loads((path / "manifest.json").read_text())
    require(manifest["schema"] == "gc50.projected-snapshot.v1", "unknown manifest schema")
    require(len(manifest["datasets"]) == 2 and {e["dataset"] for e in manifest["datasets"]} == {METER, HISTORY}, "dataset set mismatch")
    captured = timestamp(manifest["captured_utc"])
    total = 0
    packed_total = 0
    for entry in manifest["datasets"]:
        dataset = entry["dataset"]
        names = [f[0] for f in SCHEMA["datasets"][dataset]["fields"]]
        require(entry["fields"] == names and entry["path"] == dataset + ".csv.gz", "manifest projection mismatch")
        require(entry["licence"] == SCHEMA["licence_url"], "licence mismatch")
        packed = (path / entry["path"]).read_bytes()
        require(len(packed) == entry["stored_bytes"] and hashlib.sha256(packed).hexdigest() == entry["sha256"], "snapshot integrity mismatch")
        raw = gzip.decompress(packed)
        require(len(raw) == entry["csv_bytes"], "CSV size mismatch")
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8"), newline=""), strict=True)
        require(reader.fieldnames == names, "CSV header mismatch")
        count = 0
        for count, row in enumerate(reader, 1):
            provenance = Provenance(SCHEMA["operator"], dataset, path.name, captured, entry["sha256"], count)
            try:
                yield parse_row(dataset, row, provenance)
            except (ValueError, OverflowError) as exc:
                raise ValueError(f"{dataset}: row {count}: {exc}") from None
        require(count == entry["rows"], "row count mismatch")
        total += count
        packed_total += len(packed)
    require(total == manifest["rows"] and packed_total == manifest["stored_bytes"], "manifest totals mismatch")

def audit(path=SNAP):
    counts = collections.Counter()
    keys = {METER: set(), HISTORY: set()}
    event_ids = set()
    flags = collections.Counter()
    years = collections.Counter()
    voltages = collections.Counter()
    negative_current = negative_release = over_100 = 0
    for row in read_snapshot(path):
        dataset = row.provenance.dataset
        counts[dataset] += 1
        keys[dataset].add(row.candidate_key)
        if isinstance(row, MeterObservation):
            flags[row.breach_flag] += 1
            negative_current += row.present_amps_value < 0
            negative_release += row.release_limit_amps < 0
            over_100 += row.utilisation_percentage > 100
        else:
            event_ids.add(row.event_id)
            years[str(row.start_time_utc.year)] += 1
            voltages[str(row.constraint_voltage_kv.normalize())] += 1
    return {"schema":SCHEMA["schema"], "snapshot":path.name, "rows":dict(counts),
            "distinct_candidate_keys":{k:len(v) for k,v in keys.items()},
            "distinct_historical_events":len(event_ids), "flags":dict(flags),
            "negative_current":negative_current,"negative_release":negative_release,
            "utilisation_over_100":over_100,"historical_years":dict(years),"historical_voltages":dict(voltages)}

if __name__ == "__main__":
    print(json.dumps(audit(), indent=2, sort_keys=True))
