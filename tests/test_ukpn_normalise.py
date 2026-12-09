import copy
import json
import random
import tempfile
import unittest
from pathlib import Path
from decimal import Decimal, localcontext
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
import ukpn_canonical as c
import ukpn_normalise as n
from test_ukpn_canonical import meter, history, p

class NormaliseTests(unittest.TestCase):
    def test_exact_decimal_context(self):
        with localcontext() as ctx:
            ctx.prec=2
            self.assertEqual(n.decimal_text(Decimal("12345.678900")), "12345.6789")
            self.assertEqual(n.decimal_text(Decimal("-0.000")),"0")
    def test_same_typed_payload(self):
        records=[(p(ordinal=2),meter(present_amps_value="-2711.320")),
                 (p(ordinal=1),meter())]
        accepted,ledger,r=n.reconcile(records)
        self.assertEqual(r["dispositions"],{"accepted":1,"duplicate":1,"conflict":0,"invalid":0})
        self.assertEqual(accepted[0]["source"]["source_row_ordinal"],1)
        duplicate=next(x for x in ledger if x["disposition"]=="duplicate")
        self.assertEqual(duplicate["representative"],accepted[0]["source"])
    def test_conflict_no_winner(self):
        a,l,r=n.reconcile([(p(ordinal=1),meter()),(p(ordinal=2),meter()),
                           (p(ordinal=3),meter(present_amps_value="-1"))])
        self.assertEqual(a,[])
        self.assertEqual(r["dispositions"]["conflict"],3)
        self.assertEqual(len({e["payload_sha256"] for e in l}),2)
    def test_repeated_event_different_constraints(self):
        a,l,r=n.reconcile([(p(c.HISTORY,1),history()),
                           (p(c.HISTORY,2),history(constraint_id="0002"))])
        self.assertEqual(len(a),2)
        self.assertEqual(r["dispositions"]["conflict"],0)
    def test_invalid_safe(self):
        secret="UNREVIEWED_TEST_STRING"
        a,l,r=n.reconcile([(p(),meter(breach_flag=secret))])
        self.assertEqual(r["dispositions"]["invalid"],1)
        self.assertEqual(l[0]["reason"],"unreviewed enum")
        self.assertNotIn(secret,n.canonical_json(l))
    def test_permutations(self):
        rows=[(p(ordinal=1),meter()),(p(ordinal=2),meter()),
              (p(ordinal=3),meter(constraint_id="C2")),
              (p(ordinal=4),meter(constraint_id="C2",trim_amps="21")),
              (p(ordinal=5),meter(breach_flag="X"))]
        baseline=n.reconcile(rows)
        for seed in range(12):
            shuffled=rows[:]
            random.Random(seed).shuffle(shuffled)
            self.assertEqual(n.reconcile(shuffled),baseline)
    def test_duplicate_provenance_fatal(self):
        with self.assertRaisesRegex(ValueError,"duplicate source-row"):
            n.reconcile([(p(),meter()),(p(),meter())])
    def test_real_snapshot_determinism(self):
        with tempfile.TemporaryDirectory() as d:
            a,b=Path(d)/"first",Path(d)/"second"
            r=n.stage([c.SNAP],a)
            self.assertEqual(r,n.stage([c.SNAP],b))
            self.assertEqual(r["source_rows"],42239)
            self.assertEqual(r["dispositions"],{"accepted":42239,"duplicate":0,"conflict":0,"invalid":0})
            for path in a.iterdir():
                self.assertEqual(path.read_bytes(),(b/path.name).read_bytes())
            with self.assertRaises(FileExistsError):
                n.stage([c.SNAP],a)
    def test_integrity_failure_no_output(self):
        with tempfile.TemporaryDirectory() as d:
            d=Path(d)
            bad=d/"bad";bad.mkdir()
            manifest=json.loads((c.SNAP/"manifest.json").read_text())
            for entry in manifest["datasets"]:
                (bad/entry["path"]).write_bytes((c.SNAP/entry["path"]).read_bytes())
            manifest["datasets"][0]["sha256"]="0"*64
            (bad/"manifest.json").write_text(json.dumps(manifest))
            dest=d/"output"
            with self.assertRaisesRegex(ValueError,"snapshot integrity mismatch"):
                n.stage([bad],dest)
            self.assertFalse(dest.exists())

if __name__=="__main__":
    unittest.main()
