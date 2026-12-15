"""Generated local Spark execution of optional Decimal candidates, never native proof."""
from datetime import date
from decimal import Decimal
from fractions import Fraction
import random
from pathlib import Path
import sys
import pytest
from pyspark.sql import SparkSession, functions as F

NOTEBOOKS = Path(__file__).resolve().parents[1] / 'RetailAI_EndToEnd_Lakehouse'
sys.path.insert(0, str(NOTEBOOKS))
from retail_monetary_contract import money_sql, money_is_valid_sql, rate_is_valid_sql, round_money_sql, money_ratio_sql
from retail_money_migration import build_candidate, candidate_queries, compare_candidate, profile_and_project, OUTPUT_MONEY

@pytest.fixture(scope='module')
def spark(tmp_path_factory):
    session = (SparkSession.builder.master('local[1]').appName('retail-money-candidate-generated')
               .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '1')
               .config('spark.sql.session.timeZone', 'UTC')
               .config('spark.sql.warehouse.dir', str(tmp_path_factory.mktemp('money-warehouse'))).getOrCreate())
    yield session
    session.stop()


def sources(spark, empty=False):
    data = {
        'categories': ([("cat", "Category")], 'category_id string, name string'),
        'products': ([("p1", "Product", "cat", "supplier", 30.005, 10.0, "sku", 1.0, "Active")],
            'product_id string, name string, category_id string, supplier_id string, price double, cost double, sku string, weight_kg double, status string'),
        'customers': ([("c1", "First", "Last", "Regular", "US", "Active", "2026-01-01", 10),
                       ("c2", "Other", "Customer", "Regular", "US", "Active", "2026-01-01", 0)],
            'customer_id string, first_name string, last_name string, customer_segment string, country string, status string, registration_date string, loyalty_points long'),
        'stores': ([("s1", "Store", "Chicago", "IL", "Online")], 'store_id string, name string, city string, state string, store_type string'),
        'orders': ([("o1", "c1", "s1", "2026-12-14", "Completed", "web", 30.0, 3.0, 2.16, "USD", "snapshot_v1", "fixture"),
                    ("o2", "c2", "s1", "2026-12-14", "Cancelled", "web", 15.0, 2.0, 1.04, "USD", "snapshot_v1", "fixture"),
                    ("o3", "c1", "s1", "2026-12-14", "Returned", "web", 10.0, 1.0, 0.72, "USD", "snapshot_v1", "fixture")],
            'order_id string, customer_id string, store_id string, order_date string, status string, channel string, order_total double, discount_amount double, tax_amount double, currency string, _batch_id string, _run_id string'),
        'order_items': ([("i1", "o1", "p1", 1, 30.0, 30.0, .1), ("i2", "o2", "p1", 1, 15.0, 15.0, .1),
                         ("i3", "o3", "p1", 1, 10.0, 10.0, .1)],
            'item_id string, order_id string, product_id string, quantity long, unit_price double, line_total double, discount_pct double'),
        'payments': ([("pay1", "o1", 29.16, "card", "Completed", "2026-12-14", "USD", "tx")],
            'payment_id string, order_id string, amount double, method string, status string, payment_date string, currency string, transaction_ref string'),
        'returns': ([("r1", "o3", "p1", "test", "2026-12-14", 12.0, "Approved"),
                     ("r2", "o1", "p1", "test", "2026-12-14", 5.0, "Pending"),
                     ("r3", "o1", "p1", "test", "2026-12-14", 2.0, "Rejected")],
            'return_id string, order_id string, product_id string, reason string, return_date string, refund_amount double, status string'),
        'inventory_events': ([("e1", "p1", 2.675)], 'event_id string, product_id string, unit_cost double'),
        'product_reviews': ([("rev1", "p1", 4), ("rev2", "p1", 5)], 'review_id string, product_id string, rating int'),
        'support_tickets': ([("t1", "open")], 'ticket_id string, status string'),
    }
    return {name: spark.createDataFrame([] if empty else rows, schema) for name, (rows, schema) in data.items()}


def test_sql_conversion_rounding_overflow_and_invalids(spark):
    values = ['1.005', '2.675', '9999999999.994', '9999999999.995', None, 'NaN', 'Infinity', '-0.001',
              '1.0049999999999999999', '1000e-20', '0e-100', '1e-100', '0.30', '0.301']
    frame = spark.createDataFrame([(v,) for v in values], 'value string')
    rows = frame.select('value', F.expr(money_sql('value')).alias('money'),
                        F.expr(money_is_valid_sql('value')).alias('valid'),
                        F.expr(rate_is_valid_sql('value')).alias('rate_valid')).collect()
    by_value = {row.value: row for row in rows}
    assert by_value['1.005'].money == Decimal('1.01')
    assert by_value['2.675'].money == Decimal('2.68')
    assert by_value['9999999999.994'].money == Decimal('9999999999.99')
    for invalid in values[3:9] + ['1e-100']:
        assert not by_value[invalid].valid, invalid
    assert by_value['1000e-20'].valid and by_value['0e-100'].valid
    assert by_value['0.30'].rate_valid and not by_value['0.301'].rate_valid
    assert frame.select(F.expr(money_sql('value')).alias('money')).schema['money'].dataType.simpleString() == 'decimal(12,2)'
    large = spark.createDataFrame([(Decimal('9999999999.99'),)] * 4, 'value decimal(12,2)')
    aggregate = large.selectExpr(round_money_sql('SUM(value)', True) + ' AS total')
    assert aggregate.schema['total'].dataType.simpleString() == 'decimal(22,2)'
    assert aggregate.first().total == Decimal('39999999999.96')


@pytest.mark.parametrize('mart', ['daily_sales_summary', 'customer_kpis', 'store_performance'])
def test_candidate_aov_rounds_the_exact_cent_ratio_once(spark, mart):
    # The exact mean is 1.004999749987..., immediately below the half-cent.
    # AVG(DECIMAL(12,2)) returns scale 6 and rounds it to 1.005000 first.
    orders = spark.range(19999).selectExpr(
        'CAST(id AS STRING) order_id', "'c' customer_id", "'s' store_id",
        "DATE '2026-12-14' order_date", "'web' channel", "'Completed' order_status",
        "CAST(CASE WHEN id < 10000 THEN '1.00' ELSE '1.01' END AS DECIMAL(12,2)) net_revenue",
        'CAST(0 AS DECIMAL(12,2)) discount_amount')
    views = {'fact_orders': 'money_aov_orders', 'bronze_customers': 'money_aov_customers',
             'bronze_stores': 'money_aov_stores'}
    orders.createTempView(views['fact_orders'])
    spark.createDataFrame([('c', 'First', 'Last', 'Regular', 'US', 'Active', '2026-01-01', 0)],
        'customer_id string, first_name string, last_name string, customer_segment string, '
        'country string, status string, registration_date string, loyalty_points long').createTempView(views['bronze_customers'])
    spark.createDataFrame([('s', 'Store', 'Chicago', 'IL', 'Online')],
        'store_id string, name string, city string, state string, store_type string').createTempView(views['bronze_stores'])
    class Views(dict):
        def __missing__(self, key): return 'unused_' + key
    try:
        result = spark.sql(candidate_queries(Views(views), date(2026, 12, 14))[mart]).first()
        assert result.total_orders == 19999
        assert result.total_revenue == Decimal('20098.99')
        assert result.avg_order_value == Decimal('1.00')
    finally:
        for view in views.values(): spark.catalog.dropTempView(view)


def test_candidate_app_customer_average_uses_the_exact_cent_ratio(spark, monkeypatch):
    import retail_candidate_consumers as consumers
    import retail_candidate_materialization as materialization
    import test_candidate_consumers as reader_fixtures
    import test_candidate_release as storage
    # Generated publication metadata selects the shipped query; only its
    # immutable Delta relation is mapped to an equivalent local fixture view.
    with monkeypatch.context() as context:
        context.setattr(materialization, 'frame_content_evidence', storage.content)
        _, resolution = reader_fixtures.resolution('money')
    query = consumers.money_queries(resolution)['metrics']['customers']
    relation = consumers.relation_sql(resolution['bindings']['customer_kpis'])
    assert query.count(relation) == 1
    frame = spark.range(19999).selectExpr(
        "CAST(CASE WHEN id < 10000 THEN '1.00' ELSE '1.01' END AS DECIMAL(22,2)) total_revenue",
        'CAST(1 AS BIGINT) total_orders')
    frame.createTempView('money_app_average_customers')
    try:
        result = spark.sql(query.replace(relation, 'money_app_average_customers')).first()
        assert result.customer_count == result.total_orders == 19999
        assert result.avg_revenue == Decimal('1.00')
        assert result.avg_aov == Decimal('1.00')
    finally:
        spark.catalog.dropTempView('money_app_average_customers')


@pytest.mark.parametrize('ansi,precision_loss', [('true', 'true'), ('true', 'false'), ('false', 'true'), ('false', 'false')])
def test_exact_money_ratio_matches_rational_oracle_at_boundaries(spark, ansi, precision_loss):
    maximum_count = 2**63 - 1
    maximum_divisor = 10**20 - 1
    maximum_cents = 10**22 - 1
    # Use exact rational arithmetic as the independent oracle, including counts
    # too large to materialize as rows and cent totals beyond BIGINT capacity.
    def currency(cents):
        return f'{cents // 100}.{cents % 100:02d}'
    def expected(total, count):
        exact = Fraction(total) / Fraction(count) * 100 + Fraction(1, 2)
        cents = exact.numerator // exact.denominator
        return Decimal(currency(cents))
    pairs = [('20098.99', '19999'), ('20099.00', '19999'), ('2.01', '2'),
             ('0.01', '3'), ('0.02', '3'), ('0.00', str(maximum_count)),
             (currency(maximum_cents), '1'), (currency(maximum_cents), '2'),
             (currency(maximum_cents), str(maximum_count)),
             (currency(maximum_cents), str(maximum_divisor)), ('0.00', str(maximum_divisor))]
    for count in (maximum_count, maximum_count - 1, maximum_divisor, maximum_divisor - 1):
        for remainder in (count // 2 - 1, count // 2, count // 2 + 1):
            pairs.append((currency(10 * count + remainder), str(count)))
    generator = random.Random(261214)
    pairs.extend((currency(generator.randrange(maximum_cents + 1)), str(generator.randrange(1, maximum_count + 1)))
                 for _ in range(100))
    invalid = [(None, '1'), ('1.00', None), ('1.00', '0'), ('1.00', '-1'),
               ('-1.00', '2'), ('0.001', '1'), ('1.00', '1.5'),
               ('100000000000000000000.00', '1'), ('1.00', '100000000000000000000')]
    observations = [(str(index), total, count) for index, (total, count) in enumerate(pairs + invalid)]
    previous = {key: spark.conf.get(key) for key in ('spark.sql.ansi.enabled', 'spark.sql.decimalOperations.allowPrecisionLoss')}
    try:
        spark.conf.set('spark.sql.ansi.enabled', ansi)
        spark.conf.set('spark.sql.decimalOperations.allowPrecisionLoss', precision_loss)
        inputs = spark.createDataFrame(observations, 'id string, raw_total string, raw_count string').selectExpr(
            'id', 'CAST(raw_total AS DECIMAL(38,3)) total', 'CAST(raw_count AS DECIMAL(22,1)) denominator')
        actual = inputs.select('id', F.expr(money_ratio_sql('total', 'denominator')).alias('average'))
        assert actual.schema['average'].dataType.simpleString() == 'decimal(22,2)'
        values = {int(row.id): row.average for row in actual.collect()}
        for index, (total, count) in enumerate(pairs):
            assert values[index] == expected(total, count), (total, count, values[index])
        assert all(values[index] is None for index in range(len(pairs), len(observations)))
    finally:
        for key, value in previous.items(): spark.conf.set(key, value)


def test_candidate_all_outputs_use_decimal_and_refund_cancellation_contract(spark):
    with build_candidate(spark, sources(spark), date(2026, 12, 14), 'd' * 32) as (outputs, profiles):
        # All lazy actions run before cleanup, including Connect schema resolution.
        assert any(table.name.startswith('retail_money_' + 'd' * 32) for table in spark.catalog.listTables())
        materialized = {name: frame.collect() for name, frame in outputs.items()}
        for name, money in OUTPUT_MONEY.items():
            for column in money:
                assert outputs[name].schema[column].dataType.simpleString().startswith('decimal(')
                assert all(row[column] is None or isinstance(row[column], Decimal) for row in materialized[name])
        orders = {row.order_id: row for row in materialized['fact_orders']}
        assert orders['o1'].net_revenue == Decimal('27.00')
        assert orders['o2'].net_revenue == Decimal('0.00')
        assert orders['o3'].approved_refund_amount == Decimal('12.00')
        assert orders['o3'].net_revenue == Decimal('0.00')  # inherited zero floor
        daily = materialized['daily_sales_summary'][0]
        assert daily.total_revenue == Decimal('27.00') and daily.avg_order_value == Decimal('13.50')
        assert (daily.order_attempts, daily.total_orders, daily.unique_customers, daily.cancelled_orders) == (3, 2, 2, 1)
        store = materialized['store_performance'][0]
        assert store.unique_customers == 1  # recognized customers, unlike daily attempts
        product = materialized['product_kpis'][0]
        assert product.total_revenue == Decimal('24.00') and product.approved_refunds == Decimal('12.00')
        assert product.review_count == 2 and product.total_units_sold == 2
        assert materialized['executive_kpi'][0].total_revenue == Decimal('27.00')
        assert materialized['bronze_inventory_events'][0].unit_cost == Decimal('2.68')
        assert profiles['products']['price_rounded'] == 1
        assert materialized['dim_products'][0].price == Decimal('30.01')

    assert not any(table.name.startswith('retail_money_' + 'd' * 32) for table in spark.catalog.listTables())


def test_invalid_source_keys_foreign_keys_quantities_and_money_fail(spark):
    original = sources(spark)
    for name, frame in (
        ('products', original['products'].union(original['products'])),
        ('orders', original['orders'].withColumn('currency', F.lit('EUR'))),
        ('orders', original['orders'].withColumn('status', F.lit('Unknown'))),
        ('order_items', original['order_items'].withColumn('quantity', F.lit(1.5))),
        ('products', original['products'].withColumn('price', F.lit(float('inf')))),
    ):
        with pytest.raises(ValueError): profile_and_project(frame, name)
    broken = dict(original, products=original['products'].withColumn('category_id', F.lit('missing')))
    with pytest.raises(ValueError, match='Unmatched products.category_id'):
        with build_candidate(spark, broken, date(2026, 12, 14)):
            raise AssertionError("Invalid source should fail before yielding")
    assert not any(table.name.startswith('retail_money_') for table in spark.catalog.listTables())


def test_empty_candidate_and_nullsafe_comparison(spark):
    with build_candidate(spark, sources(spark, empty=True), date(2026, 12, 14)) as (outputs, _):
        assert outputs['daily_sales_summary'].count() == 0
        executive = outputs['executive_kpi'].first()
        assert executive.total_customers == 0 and executive.total_revenue is None and executive.avg_order_value is None
        assert compare_candidate(outputs['executive_kpi'], outputs['executive_kpi'], 'executive_kpi')['metrics']['comparison_rows'] == 1
    # Null business dimensions are matched null-safely, just like legacy MERGE.
    schema = 'order_date date, channel string, order_attempts long, total_orders long, unique_customers long, total_revenue decimal(22,2), avg_order_value decimal(22,2), total_discounts decimal(22,2), cancelled_orders long'
    candidate = spark.createDataFrame([(date(2026,12,14), None, 1, 1, 1, Decimal('9007199254740993.01'), Decimal('1.01'), Decimal('0'), 0)], schema)
    comparison = compare_candidate(candidate, candidate, 'daily_sales_summary')['metrics']
    assert comparison['comparison_rows'] == 1
    assert comparison['candidate_only_keys'] == comparison['legacy_only_keys'] == 0
    assert comparison['total_revenue_absolute_delta'] == '0.00'
    assert not any(value for key, value in comparison.items() if key.endswith('_changed_rows'))
    invalid = candidate.withColumn('total_revenue', F.lit(None).cast('decimal(22,2)'))
    with pytest.raises(RuntimeError, match='overflow/null'): compare_candidate(invalid, candidate, 'daily_sales_summary')


def test_all_cancelled_daily_population_has_zero_revenue_and_unknown_aov(spark):
    frame = spark.createDataFrame([('order', 'customer', date(2026,12,14), 'web', 'Cancelled', Decimal('0'), Decimal('1'))],
        'order_id string, customer_id string, order_date date, channel string, order_status string, net_revenue decimal(12,2), discount_amount decimal(12,2)')
    frame.createOrReplaceTempView('money_all_cancelled')
    class Views(dict):
        def __missing__(self, key): return 'unused_' + key
    try:
        candidate = spark.sql(candidate_queries(Views(fact_orders='money_all_cancelled'), date(2026,12,14))['daily_sales_summary'])
        row = candidate.first()
        assert row.total_revenue == Decimal('0') and row.total_discounts == Decimal('0')
        assert row.total_orders == 0 and row.order_attempts == 1 and row.unique_customers == 1
        assert row.avg_order_value is None
        assert compare_candidate(candidate, candidate, 'daily_sales_summary')['metrics']['avg_order_value_changed_rows'] == 0
    finally:
        spark.catalog.dropTempView('money_all_cancelled')


def test_full_accepted_price_cost_range_preserves_derived_margin(spark):
    frame = spark.createDataFrame([('p', 'Product', 'c', 'supplier', Decimal('.01'), Decimal('9999999999.99'), 'sku', 1.0, 'Active')],
        'product_id string, name string, category_id string, supplier_id string, price decimal(12,2), cost decimal(12,2), sku string, weight_kg double, status string')
    frame.createOrReplaceTempView('money_margin_products')
    spark.createDataFrame([('c', 'Category')], 'category_id string, name string').createOrReplaceTempView('money_margin_categories')
    class Views(dict):
        def __missing__(self, key): return 'unused_' + key
    try:
        query = candidate_queries(Views(bronze_products='money_margin_products', bronze_categories='money_margin_categories'), date(2026,12,14))['dim_products']
        result = spark.sql(query).first()
        assert result.gross_margin == Decimal('-9999999999.98')
        assert result.margin_pct == Decimal('-99999999999800.00')
    finally:
        spark.catalog.dropTempView('money_margin_products')
        spark.catalog.dropTempView('money_margin_categories')


@pytest.mark.parametrize('column', ['payment_id', 'transaction_ref'])
def test_comparison_rejects_implicit_non_money_type_coercion(spark, column):
    candidate = spark.createDataFrame(
        [('01', 'o1', Decimal('1.00'), 'card', 'Completed', date(2026, 12, 14), 'USD', '01')],
        'payment_id string, order_id string, amount decimal(12,2), method string, '
        'payment_status string, payment_date date, currency string, transaction_ref string')
    legacy = candidate.withColumn('amount', F.col('amount').cast('double')).withColumn(
        column, F.col(column).cast('long'))
    # Without the schema guard Spark matches STRING '01' with BIGINT 1 and
    # reports no changed keys/values. Reader identity must not be coerced.
    with pytest.raises(RuntimeError, match='Non-monetary column type changed'):
        compare_candidate(candidate, legacy, 'fact_payments')


def test_foreign_key_type_coercion_cannot_multiply_customer_revenue(spark):
    inputs = sources(spark)
    inputs['customers'] = inputs['customers'].withColumn(
        'customer_id', F.when(F.col('customer_id') == 'c1', F.lit('01')).otherwise(F.lit('1')))
    inputs['orders'] = inputs['orders'].withColumn('customer_id', F.lit(1).cast('long'))
    # Both parent keys are unique. An implicit numeric join nevertheless
    # matches each order twice and attributes its revenue to both customers.
    with pytest.raises(ValueError, match='Foreign-key type mismatch'):
        with build_candidate(spark, inputs, date(2026, 12, 14)):
            pass
    assert not any(table.name.startswith('retail_money_') for table in spark.catalog.listTables())


@pytest.mark.parametrize('name,ratio,schema,values', [
    ('fact_order_items', 'discount_pct',
     'item_id string, order_id string, product_id string, quantity long, unit_price decimal(12,2), '
     'line_total decimal(12,2), discount_pct decimal(3,2), net_line_total decimal(12,2)',
     ('i', 'o', 'p', 1, Decimal('10.00'), Decimal('10.00'), Decimal('0.10'), Decimal('9.00'))),
    ('dim_products', 'margin_pct',
     'product_id string, product_name string, category_id string, category_name string, supplier_id string, '
     'price decimal(12,2), cost decimal(12,2), gross_margin decimal(12,2), margin_pct decimal(22,2), '
     'sku string, weight_kg double, status string',
     ('p', 'Product', 'c', 'Category', 's', Decimal('10.00'), Decimal('9.00'), Decimal('1.00'),
      Decimal('10.00'), 'sku', 1.0, 'Active')),
    ('product_kpis', 'margin_pct',
     'product_id string, product_name string, category_name string, price decimal(12,2), margin_pct decimal(22,2), '
     'status string, order_count long, total_units_sold long, total_revenue decimal(22,2), '
     'approved_refunds decimal(22,2), avg_review_rating double, review_count long',
     ('p', 'Product', 'Category', Decimal('10.00'), Decimal('10.00'), 'Active', 1, 1,
      Decimal('9.00'), Decimal('0.00'), 4.0, 1)),
])
def test_only_documented_decimal_ratio_type_changes_are_accepted(spark, name, ratio, schema, values):
    candidate = spark.createDataFrame([values], schema)
    legacy = candidate.select(*[
        F.col(column).cast('double').alias(column) if column in {*OUTPUT_MONEY[name], ratio} else F.col(column)
        for column in candidate.columns
    ])
    metrics = compare_candidate(candidate, legacy, name)['metrics']
    assert metrics['candidate_only_keys'] == metrics['legacy_only_keys'] == 0
    assert not any(value for key, value in metrics.items() if key.endswith('_changed_rows'))
    with pytest.raises(RuntimeError, match='Unexpected candidate decimal type'):
        compare_candidate(candidate.withColumn(ratio, F.col(ratio).cast('double')), legacy, name)


def test_decimal_margin_comparison_does_not_round_back_through_binary_float(spark):
    candidate = spark.createDataFrame(
        [('p', Decimal('0.01'), Decimal('9999999999.99'), Decimal('-9999999999.98'),
          Decimal('-99999999999800.01'))],
        'product_id string, price decimal(12,2), cost decimal(12,2), gross_margin decimal(12,2), margin_pct decimal(22,2)')
    legacy = candidate.withColumn('margin_pct', F.lit(-99999999999800.02))
    metrics = compare_candidate(candidate, legacy, 'dim_products')['metrics']
    assert metrics['margin_pct_changed_rows'] == 1
