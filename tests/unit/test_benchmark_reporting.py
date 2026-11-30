import unittest,csv,io
from xml.etree import ElementTree
from unittest.mock import patch
from lakedoctor.benchmarking.reporting import compare, csv_text, sweep_rows, budget_svg, build, MODEL

class ReportingTests(unittest.TestCase):
    def row(self,a=10,b=9):
        def o(v): return dict(selected=[],input_bytes=0,before_workload_bytes=100,after_workload_bytes=100-v,avoided_candidate_bytes=v,reduction_fraction=v/100,regret_candidate_bytes=0)
        return dict(budget_input_bytes=1048576,outcomes={MODEL:o(a),'frequency_first':o(b),'predicted_density_greedy':o(b),'hindsight_oracle':o(max(a,b))})
    def test_comparison_counts(self):
        self.assertEqual(compare([self.row(),self.row(9,9),self.row(8,9)],'frequency_first'),dict(wins=1,ties=1,losses=1))
    def test_signed_comparison(self):
        self.assertEqual(compare([self.row(-2,-1)],'frequency_first')['losses'],1)
    def test_sweep_export(self):
        rows=sweep_rows({'scenarios':{'stable':{'budgets':[self.row()]}}})
        self.assertEqual(len(rows),4); self.assertEqual(rows[0]['scenario'],'stable'); self.assertEqual(rows[0]['avoided_candidate_bytes'],10)
    def test_csv_roundtrip(self):
        rows=[dict(a='x,y',b=3)]; self.assertEqual(list(csv.DictReader(io.StringIO(csv_text(rows)))),[dict(a='x,y',b='3')])
    def test_empty_csv_rejected(self):
        with self.assertRaises(ValueError): csv_text([])
    def test_svg_valid_xml(self):
        s=budget_svg({'scenarios':{'stable':{'budgets':[self.row()]}}}); root=ElementTree.fromstring(s); self.assertEqual(root.tag,'{http://www.w3.org/2000/svg}svg'); self.assertEqual(len(root.findall('.//{http://www.w3.org/2000/svg}polyline')),4)
    def test_svg_deterministic(self):
        s={'scenarios':{'stable':{'budgets':[self.row()]}}}; self.assertEqual(budget_svg(s),budget_svg(s))
    def test_tampered_sensitivity_rejected(self):
        with patch('lakedoctor.benchmarking.reporting.replay_sensitivity',return_value={'passed':True}):
            with self.assertRaisesRegex(ValueError,'B05 evidence mismatch'): build({}, {}, {}, {}, {}, {'passed':False}, {}, {}, [], {}, {})
