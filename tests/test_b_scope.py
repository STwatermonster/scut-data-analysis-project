import unittest
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from course import SQL, database
from b_scope import scope_counts


class OrderScopeTest(unittest.TestCase):
    def test_order_day_and_duration_are_distinct(self):
        # Rows cover equality, crossing midnight, a one-second breach, and both flags.
        with database() as db:
            db.execute("""
              CREATE TABLE input_orders AS
              SELECT i AS "渠道订单号",'2025-01' AS month, '即时达' AS "订单类型",
                     TIMESTAMP '2025-01-31 23:59:59' AS t_order FROM range(6) x(i);
              CREATE TABLE lake AS
              SELECT "渠道订单号", t_order + gap * INTERVAL 1 SECOND AS "预计送达开始时间",
                     "预计送达开始时间" + width_s * INTERVAL 1 SECOND AS "预计送达结束时间"
              FROM input_orders JOIN (VALUES (0,0,86400),(1,10,60),(2,0,86401),
                        (3,-1,60),(4,-1,86401),(5,0,3600)) t(i,gap,width_s)
              ON "渠道订单号"=i""")
            db.execute((SQL/'04_f06_scope.sql').read_text(encoding='utf8'))
            summary,rejected = scope_counts(db)
            self.assertEqual(summary,dict(input_rows=6,excluded=3,over_day=2,early_start=2,overlap=1))
            self.assertEqual(rejected['渠道订单号'].tolist(),[2,3,4])
            self.assertEqual(db.execute('SELECT "渠道订单号" FROM orders ORDER BY 1').fetchall(),
                             [(0,),(1,),(5,)])
            self.assertEqual(db.execute("SELECT count(*) FROM input_orders").fetchone()[0],6)

    def test_no_silent_loss_of_unmatched_orders(self):
        with database() as db:
            db.execute("""
              CREATE TABLE input_orders AS SELECT 1 AS "渠道订单号",'2025-01' AS month,
                    '即时达' AS "订单类型", TIMESTAMP '2025-01-31 23:59:59' AS t_order;
              CREATE TABLE lake("渠道订单号" INTEGER, "预计送达开始时间" TIMESTAMP,
                                "预计送达结束时间" TIMESTAMP)""")
            db.execute((SQL/'04_f06_scope.sql').read_text(encoding='utf8'))
            self.assertEqual(scope_counts(db)[0]['excluded'],0)
            self.assertEqual(db.execute("SELECT count(*) FROM orders").fetchone()[0],1)
