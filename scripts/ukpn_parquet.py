"""GC50 Turn 09: immutable typed Parquet with full DuckDB row readback."""
import collections
from decimal import Decimal
from pathlib import Path
import argparse
import hashlib
import json
import os
import tempfile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

import ukpn_canonical as c
import ukpn_normalise as n

D=pa.decimal128(38,24)
TS=pa.timestamp("us",tz="UTC")
FIELDS={
    c.METER:[("timestamp",TS),("constraint_id",pa.string()),
             ("present_amps_value",D),("trim_amps",D),("release_limit_amps",D),
             ("breach_flag",pa.string()),("utilisation_percentage",D)],
    c.HISTORY:[("start_time_utc",TS),("end_time_utc",TS),("duration_hours",D),
               ("total_der_access_reduction_kwh",D),("event_id",pa.string()),
               ("constraint_id",pa.string()),("constraint_voltage_kv",D)]
}
PROV=[("operator",pa.string()),("dataset",pa.string()),("snapshot_id",pa.string()),
      ("captured_utc",TS),("source_sha256",pa.string()),("source_row_ordinal",pa.int64()),
      ("payload_sha256",pa.string())]
KEYS={c.METER:["operator","constraint_id","timestamp"],c.HISTORY:["operator","constraint_id","event_id"]}
TIME={c.METER:"timestamp",c.HISTORY:"start_time_utc"}

def require(ok,reason):
    if not ok:
        raise ValueError(reason)

def typed(data, fields):
    result={}
    for k,t in fields:
        v=data[k]
        if pa.types.is_decimal(t):
            result[k]=Decimal(v)
        elif pa.types.is_timestamp(t):
            result[k]=c.timestamp(v)
        else:
            result[k]=v
    return result

def normalise_record(record):
    dataset=record["source"]["dataset"]
    prov=typed(dict(record["source"],payload_sha256=record["payload_sha256"]),PROV)
    return dataset,{**prov,**typed(record["payload"],FIELDS[dataset])}

def write_verify(con, root, relative, fields, rows, keys):
    target=root/relative
    target.parent.mkdir(parents=True,exist_ok=True)
    schema=pa.schema([pa.field(k,t,nullable=False) for k,t in fields])
    names=schema.names
    table=pa.Table.from_pylist(rows,schema=schema)
    # Arrow conversion must not round decimals or timestamps.
    require(table.to_pylist()==rows,"Arrow conversion changed input values")
    pq.write_table(table,target,compression="zstd",compression_level=9,
                   use_dictionary=True,write_statistics=True,row_group_size=16384,
                   version="2.6")
    require(pq.read_schema(target).equals(schema,check_metadata=False),"Parquet schema mismatch")
    require(target.stat().st_size<90_000_000,"partition too large")
    cols=", ".join('"'+k+'"' for k in names)
    keyexpr=", ".join('"'+k+'"' for k in keys)
    nulls=" OR ".join('"'+k+'" IS NULL' for k in keys)
    con.execute("CREATE OR REPLACE VIEW staged AS SELECT * FROM read_parquet("+ "'"+str(target).replace("'","''")+"'"+", hive_partitioning=false)")
    actual=con.execute(f"SELECT count(*), count(DISTINCT ({keyexpr})), count(*) FILTER (WHERE {nulls}) FROM staged").fetchone()
    require(actual==(len(rows),len(rows),0),"DuckDB key law failed")
    # Independent exact multiset comparison, including decimal precision and all provenance.
    expected=collections.Counter(tuple(row[k] for k in names) for row in rows)
    observed=collections.Counter(con.execute(f"SELECT {cols} FROM staged").fetchall())
    require(observed==expected,"DuckDB full-row equality failed")
    return {"path":relative.as_posix(),"rows":len(rows),"distinct_keys":actual[1],"null_keys":actual[2],
            "bytes":target.stat().st_size,"sha256":hashlib.sha256(target.read_bytes()).hexdigest(),
            "schema":[[f.name,str(f.type)] for f in schema],"key":keys}

def build(snapshot,destination):
    accepted,ledger,receipt=n.reconcile(n.read_projected(snapshot))
    require(receipt["source_rows"]>0,"empty input")
    require(receipt["dispositions"]=={"accepted":receipt["source_rows"],"duplicate":0,"conflict":0,"invalid":0},
            "Turn 09 snapshot contains held or duplicate observations; review before publishing")
    groups=collections.defaultdict(list)
    global_keys=collections.defaultdict(set)
    for entry in accepted:
        dataset,row=normalise_record(entry)
        key=tuple(row[k] for k in KEYS[dataset])
        require(key not in global_keys[dataset],"global key duplicate")
        global_keys[dataset].add(key)
        period=row[TIME[dataset]].strftime("%Y-%m-%d" if dataset==c.METER else "%Y")
        groups[(dataset,period)].append(row)
    destination=Path(destination)
    require(not destination.exists(),"immutable destination already exists")
    destination.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        root=Path(tmp)/"prepared"
        root.mkdir()
        con=duckdb.connect()
        con.execute("SET TimeZone='UTC'")
        parts=[]
        for (dataset,period),rows in sorted(groups.items()):
            relative=Path("meter" if dataset==c.METER else "history")/(period+".parquet")
            part=write_verify(con,root,relative,PROV+FIELDS[dataset],rows,KEYS[dataset])
            part.update(dataset=dataset,period=period,min_utc=min(r[TIME[dataset]] for r in rows).isoformat(),
                        max_utc=max(r[TIME[dataset]] for r in rows).isoformat())
            parts.append(part)
        con.close()
        require(sum(p["rows"] for p in parts)==len(accepted)==len(ledger),"total reconciliation failed")
        manifest={"schema":"gc50.parquet.v1","source_snapshot":snapshot.name,
                  "source_manifest_sha256":hashlib.sha256((snapshot/"manifest.json").read_bytes()).hexdigest(),
                  "licence":"CC BY 4.0","attribution":"UK Power Networks; projected, typed, normalised and partitioned by GlobalGrid2050",
                  "partitions":parts,"rows":len(accepted),"parquet_bytes":sum(p["bytes"] for p in parts),
                  "dispositions":receipt["dispositions"],"key_scope":"observed candidate keys in this immutable snapshot, not universal identity",
                  "decimal_contract":"DECIMAL(38,24), exact Arrow and DuckDB equality required; out-of-range precision fails closed",
                  "coverage":"UKPN only; single meter timestamp; historical breach rows, not unique events or complete historical coverage",
                  "tools":{"pyarrow":pa.__version__,"duckdb":duckdb.__version__}}
        (root/"manifest.json").write_text(json.dumps(manifest,indent=2,sort_keys=True)+"\n")
        os.rename(root,destination)
    return manifest

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--out",required=True,type=Path)
    args=p.parse_args()
    print(json.dumps(build(c.SNAP,args.out),sort_keys=True))
