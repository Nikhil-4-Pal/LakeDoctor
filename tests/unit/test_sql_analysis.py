import unittest
from lakedoctor.workload.sql_analysis import analyze_sql

T='local.lakedoctor.transactions'
C={'event_date':'date','customer_id':'integer'}
class SQLTests(unittest.TestCase):
    def analyze(self,sql): return analyze_sql(sql,table=T,columns=C)
    def where(self,where): return self.analyze(f'SELECT COUNT(*) FROM {T} WHERE {where}')
    def test_point(self):
        self.assertEqual(self.where('customer_id = 100')['constraints']['customer_id'], {'type':'integer','lower':100,'upper':100})
    def test_between(self):
        self.assertEqual(self.where('customer_id BETWEEN 100 AND 200')['constraints']['customer_id']['upper'],200)
    def test_intersection_and_reversal(self):
        self.assertEqual(self.where('100 <= customer_id AND customer_id < 200')['constraints']['customer_id'],{'type':'integer','lower':100,'upper':199})
    def test_date_and_alias(self):
        r=self.analyze(f"SELECT COUNT(*) FROM {T} t WHERE t.event_date = DATE '2026-01-01' AND t.customer_id = 100")
        self.assertEqual(r['status'],'supported')
        self.assertEqual(r['constraints']['event_date']['lower'],'2026-01-01')
    def test_empty(self): self.assertEqual(self.where('customer_id > 100 AND customer_id < 100')['status'],'empty')
    def test_unfiltered(self): self.assertEqual(self.analyze(f'SELECT * FROM {T}')['status'],'unfiltered')
    def test_unsupported_predicates(self):
        for clause in ['customer_id = 1 OR customer_id = 2','customer_id IN (1,2)','customer_id = NULL','customer_id = 1.2','customer_id = \'1\'','ABS(customer_id) = 1','customer_id = ?','customer_id = 1 AND unknown = 2','wrong.customer_id = 1']:
            with self.subTest(clause=clause):
                r=self.where(clause); self.assertEqual(r['status'],'unsupported'); self.assertEqual(r['constraints'],{})
    def test_wrong_table(self): self.assertEqual(self.analyze('SELECT * FROM other')['status'],'unsupported')
    def test_multiple_statements(self): self.assertEqual(self.analyze(f'SELECT * FROM {T}; SELECT * FROM {T}')['status'],'unsupported')
    def test_join_cte_subquery(self):
        for sql in [f'SELECT * FROM {T} a JOIN {T} b ON a.customer_id=b.customer_id',f'WITH x AS (SELECT * FROM {T}) SELECT * FROM x',f'SELECT * FROM {T} WHERE customer_id IN (SELECT customer_id FROM {T})']:
            with self.subTest(sql=sql): self.assertEqual(self.analyze(sql)['status'],'unsupported')
    def test_negative_and_overflow(self):
        self.assertEqual(self.where('customer_id = -2')['constraints']['customer_id']['lower'],-2)
        self.assertEqual(self.where('customer_id > 9223372036854775807')['status'],'empty')
    def test_invalid_date(self): self.assertEqual(self.where("event_date = DATE '2026-02-30'")['status'],'unsupported')
    def test_time_travel(self): self.assertEqual(self.analyze(f'SELECT * FROM {T} VERSION AS OF 123')['status'],'unsupported')
    def test_parse_error(self): self.assertEqual(self.analyze('SELECT FROM')['status'],'unsupported')
