import gzip
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
import ukpn_canonical as c
import ukpn_normalise as n
from test_ukpn_canonical import meter,p

class FailurePaths(unittest.TestCase):
    def fixture(self,root,change):
        src=root/"snapshot"
        src.mkdir()
        manifest=json.loads((c.SNAP/"manifest.json").read_text())
        for e in manifest["datasets"]:
            (src/e["path"]).write_bytes((c.SNAP/e["path"]).read_bytes())
        change(src,manifest)
        (src/"manifest.json").write_text(json.dumps(manifest))
        return src
    def reject(self,change,message):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            src=self.fixture(root,change)
            with self.assertRaisesRegex(ValueError,message):
                n.stage([src],root/"out")
            self.assertFalse((root/"out").exists())
    def test_unreviewed_schema(self):
        self.reject(lambda s,m:m.update(schema="unknown"),"unknown manifest schema")
    def test_licence(self):
        self.reject(lambda s,m:m["datasets"][0].update(licence="unknown"),"licence mismatch")
    def test_projection(self):
        self.reject(lambda s,m:m["datasets"][0]["fields"].append("extra"),"manifest projection mismatch")
    def test_path_traversal(self):
        self.reject(lambda s,m:m["datasets"][0].update(path="../escape.csv.gz"),"manifest projection mismatch")
    def test_declared_csv_bound(self):
        self.reject(lambda s,m:m["datasets"][0].update(csv_bytes=n.MAX_CSV+1),"declared CSV exceeds bound")
    def test_declared_rows_bound(self):
        self.reject(lambda s,m:m["datasets"][0].update(rows=n.MAX_ROWS+1),"declared row count exceeds bound")
    def test_actual_packed_bound(self):
        with patch.object(n,"MAX_PACKED",100):
            self.reject(lambda s,m:None,"compressed input exceeds bound")
    def test_aggregate_rows_bound(self):
        with patch.object(n,"MAX_ROWS",1):
            with self.assertRaisesRegex(ValueError,"aggregate row count exceeds bound"):
                n.reconcile([(p(ordinal=1),meter()),(p(ordinal=2),meter())])
    def test_missing_dataset(self):
        self.reject(lambda s,m:m["datasets"].pop(),"dataset set mismatch")
    def test_malformed_shape(self):
        def change(s,m):
            e=m["datasets"][0]
            raw=gzip.decompress((s/e["path"]).read_bytes())
            lines=raw.splitlines(keepends=True)
            lines[1]=lines[1].rstrip(b"\n")+b",unreviewed-extra\n"
            raw=b"".join(lines)
            packed=gzip.compress(raw,mtime=0)
            (s/e["path"]).write_bytes(packed)
            m["stored_bytes"]+=len(packed)-e["stored_bytes"]
            e.update(stored_bytes=len(packed),csv_bytes=len(raw),sha256=hashlib.sha256(packed).hexdigest())
        self.reject(change,"malformed CSV row")
    def test_wrong_count(self):
        self.reject(lambda s,m:m["datasets"][0].update(rows=259),"row count mismatch")
    def test_output_bound_no_publish(self):
        with tempfile.TemporaryDirectory() as d:
            dest=Path(d)/"out"
            with patch.object(n,"MAX_OUTPUT",1):
                with self.assertRaisesRegex(ValueError,"staged output exceeds bound"):
                    n.stage([c.SNAP],dest)
            self.assertFalse(dest.exists())

if __name__=="__main__":
    unittest.main()
