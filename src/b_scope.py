"""Apply the accepted F06 scope before computing historical features."""
from course import ORDERS, LAKE_DIR, SQL, parquet, check


def analysis_inputs(db, glob):
    """Dependencies are read-only. SQL views and the exclusion list are private to this run."""
    db.execute('CREATE VIEW input_orders AS SELECT * FROM ' + parquet(ORDERS/glob))
    db.execute('CREATE VIEW lake AS SELECT * FROM ' + parquet(LAKE_DIR/glob))
    db.execute((SQL/'04_f06_scope.sql').read_text(encoding='utf8'))


def scope_counts(db):
    source, distinct_orders = db.execute(
        'SELECT count(*),count(DISTINCT "渠道订单号") FROM input_orders').fetchone()
    check(source == distinct_orders and source > 0, '原订单主键不唯一或数据为空')
    rejected = db.execute('SELECT * FROM f06_excluded ORDER BY t_order,"渠道订单号"').df()
    check(rejected['渠道订单号'].is_unique, '异常订单关联重复')
    summary = dict(input_rows=source, excluded=len(rejected),
                   over_day=int(rejected.over_day.sum()),
                   early_start=int(rejected.early_start.sum()),
                   overlap=int((rejected.over_day & rejected.early_start).sum()))
    check(source > len(rejected), 'F06 筛选后没有可用订单')
    return summary, rejected
