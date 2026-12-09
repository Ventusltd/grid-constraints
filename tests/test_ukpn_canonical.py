import dataclasses
from decimal import Decimal
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import ukpn_canonical as c

def p(dataset=c.METER, ordinal=1):
    return c.Provenance("UKPN",dataset,"test",c.timestamp("2026-12-09T13:24:00Z"),"a"*64,ordinal)

def meter(**changes):
    row = dict(timestamp="2026-12-09T13:23:00Z",constraint_id="0001",present_amps_value="-2711.32",trim_amps="100",release_limit_amps="-40.0",breach_flag="Y",utilisation_percentage="309.18")
    return row | changes

def history(**changes):
    row = dict(start_time_utc="2023-01-01T00:00:00Z",end_time_utc="2023-01-01T00:01:00Z",duration_hours="0.016666666666666666",total_der_access_reduction_kwh="0.001294489024737958",event_id="0003",constraint_id="0001",constraint_voltage_kv="33")
    return row | changes

class CanonicalTests(unittest.TestCase):
    def test_meter_signed_exact(self):
        row=c.parse_row(c.METER,meter(),p())
        self.assertEqual(row.present_amps_value,Decimal("-2711.32"))
        self.assertEqual(row.release_limit_amps,Decimal("-40.0"))
        self.assertEqual(row.utilisation_percentage,Decimal("309.18"))
        self.assertEqual(row.constraint_id,"0001")
    def test_timestamp_offset(self):
        self.assertEqual(c.timestamp("2026-07-01T12:00:00+01:00"),c.timestamp("2026-07-01T11:00:00Z"))
    def test_naive_invalid(self):
        for value in ["2026-12-09T13:23:00","2026-12-09","2026-12-09T13:23:00.1234567Z"]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                c.timestamp(value)
    def test_nonfinite_decimal(self):
        for value in ["NaN","Infinity","1_000"," 3",""]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                c.exact_decimal(value)
    def test_unknown_enum(self):
        with self.assertRaises(ValueError):
            c.parse_row(c.METER,meter(breach_flag="unknown"),p())
        with self.assertRaises(ValueError):
            c.parse_row(c.HISTORY,history(constraint_voltage_kv="66"),p(c.HISTORY))
    def test_extra_field_rejected(self):
        with self.assertRaises(ValueError):
            c.parse_row(c.METER,meter(extra="not allowed"),p())
    def test_blank_id(self):
        with self.assertRaises(ValueError):
            c.parse_row(c.METER,meter(constraint_id=" "),p())
    def test_repeated_event_preserved(self):
        a=c.parse_row(c.HISTORY,history(),p(c.HISTORY))
        b=c.parse_row(c.HISTORY,history(constraint_id="0002"),p(c.HISTORY,2))
        self.assertEqual(a.event_id,b.event_id)
        self.assertNotEqual(a.candidate_key,b.candidate_key)
        self.assertEqual(a.total_der_access_reduction_kwh,Decimal("0.001294489024737958"))
    def test_revision_provenance(self):
        a=c.parse_row(c.METER,meter(),p())
        b=c.parse_row(c.METER,meter(present_amps_value="-4"),p(ordinal=2))
        self.assertEqual(a.candidate_key,b.candidate_key)
        self.assertNotEqual(a,b)
    def test_invalid_end(self):
        with self.assertRaises(ValueError):
            c.parse_row(c.HISTORY,history(end_time_utc="2022-12-31T00:00:00Z"),p(c.HISTORY))
    def test_invalid_provenance(self):
        with self.assertRaises(ValueError):
            c.parse_row(c.METER,meter(),dataclasses.replace(p(),source_sha256="wrong"))
    def test_snapshot_oracle(self):
        a=c.audit()
        self.assertEqual(a["rows"],{c.METER:258,c.HISTORY:41981})
        self.assertEqual(a["distinct_candidate_keys"],a["rows"])
        self.assertEqual(a["distinct_historical_events"],32819)
        self.assertEqual(a["flags"],{"N":257,"Y":1})
        self.assertEqual((a["negative_current"],a["negative_release"],a["utilisation_over_100"]),(158,3,1))
        self.assertEqual(a["historical_years"],{"2023":5388,"2024":2656,"2025":14714,"2026":19223})
        self.assertEqual(a["historical_voltages"],{"11":85,"33":29225,"132":12671})

if __name__ == "__main__":
    unittest.main()
