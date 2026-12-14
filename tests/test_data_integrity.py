"""Regression tests for data collection and storage.

Only public source fixtures and isolated database substitutes are used.
"""

import copy
import json
import random
import sqlite3
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

import pytest
from bs4 import BeautifulSoup

from fetch_data.sources.fiscal import (
    FiscalDataFetcher, SERIES_AVERAGE_MATURITY, SERIES_MTS, parse_mts_rows,
)
from fetch_data.sources.fred import FREDFetcher
from fetch_data.sources.mof import MOFFetcher
from fetch_data.sources.nbs import NBSFetcher, RETAIL_INDICATORS
from fetch_data.sources.nyfed import NYFedFetcher, SERIES_REPO
from fetch_data.sources.pboc import PBOCFetcher
from fetch_data.sources.treasury import TreasuryFetcher

FIXTURES = Path(__file__).parent / 'fixtures'


def mts_records():
    return json.loads((FIXTURES / 'mts_202607.json').read_text(encoding='utf-8'))


def test_mts_resolves_report_sections_and_calendar_dates():
    records = mts_records()
    random.Random(19).shuffle(records)
    rows = {r[0]: r[1:] for r in parse_mts_rows(records)}
    # The old fields request auto-summed the two July rows to $723.450535bn.
    assert rows[date(2026, 7, 31)] == (
        Decimal('334009.87555579'), Decimal('766317.75017727'),
        Decimal('432307.87462148'),
    )
    assert rows[date(2025, 7, 31)][2] == Decimal('291142.66028767')
    assert rows[date(2025, 10, 31)][2] == Decimal('284332.74399837')
    assert rows[date(2026, 4, 30)][2] == Decimal('-215024.13519777')
    for receipts, outlays, deficit in rows.values():
        assert outlays - receipts == deficit
    assert len(rows) == 22  # 12 prior-FY months + 10 current-FY months; no YTD


def test_mts_prefers_newest_vintage_independently_of_api_order():
    records = mts_records()
    earlier = [copy.deepcopy(r) for r in records
               if r['classification_desc'] in ('FY 2026', 'June')
               and (r['classification_desc'] == 'FY 2026'
                    or r['parent_id'] == '59083765')]
    for r in earlier:
        r['record_date'] = '2026-06-30'
        if r['classification_desc'] == 'June':
            r['current_month_gross_outly_amt'] = '600000000000.00'
            r['current_month_dfct_sur_amt'] = '104238518431.30'
    rows = {r[0]: r for r in parse_mts_rows(records + earlier)}
    assert rows[date(2026, 6, 30)][3] == Decimal('120305.27558637')


@pytest.mark.parametrize('field,value', [
    ('current_month_gross_rcpt_amt', 'null'),
    ('current_month_gross_outly_amt', 'NaN'),
    ('current_month_dfct_sur_amt', '1'),
    ('parent_id', 'missing'),
])
def test_mts_rejects_unreconciled_or_ambiguous_rows(field, value):
    records = mts_records()
    row = next(r for r in records if r['classification_id'] == '59083804')
    row[field] = value
    with pytest.raises(ValueError):
        parse_mts_rows(records)


def test_mts_missing_deficit_is_derived_without_inventing_receipts():
    records = mts_records()
    row = next(r for r in records if r['classification_id'] == '59083804')
    row['current_month_dfct_sur_amt'] = 'null'
    assert parse_mts_rows(records)[-1][3] == Decimal('432307.87462148')


def test_mts_repairs_existing_months_and_preserves_pre_api_history():
    fetcher = FiscalDataFetcher()
    conn = Mock()
    fetcher.get_connection = Mock(return_value=conn)
    fetcher.ensure_table = Mock()
    fetcher.get_latest_date = Mock(return_value=date(2026, 7, 31))
    fetcher._fetch_fiscal_data = Mock(return_value=mts_records())
    fetcher.upsert_rows = Mock()
    fetcher._handle_mts(SERIES_MTS)
    assert 'classification_id' in SERIES_MTS['fields'].split(',')
    assert 'parent_id' in SERIES_MTS['fields'].split(',')
    fetcher._fetch_fiscal_data.assert_called_once_with(SERIES_MTS['endpoint'], SERIES_MTS['fields'])
    rows = fetcher.upsert_rows.call_args.args[3]
    assert rows[-1][3] == Decimal('432307.87462148')
    assert any(r[0] == date(2025, 7, 31) for r in rows)
    assert not any('DELETE' in str(c) or 'TRUNCATE' in str(c)
                   for c in conn.cursor.return_value.execute.call_args_list)


class SQLCursor:
    """Execute the maturity handler's actual predicates on an isolated DB."""
    def __init__(self, conn):
        self.cursor = conn.cursor()

    def execute(self, sql, args=()):
        return self.cursor.execute(sql.replace('%s', '?'), args)

    def fetchone(self):
        return self.cursor.fetchone()

    def fetchall(self):
        return self.cursor.fetchall()

    def close(self):
        self.cursor.close()


def test_maturity_repair_excludes_summaries_and_is_repeatable_without_new_data():
    db = sqlite3.connect(':memory:')
    db.execute('''CREATE TABLE treasury_average_maturity (
        id INTEGER PRIMARY KEY, record_date TEXT, security_type_desc TEXT,
        security_class1_desc TEXT, security_class2_desc TEXT, maturity_date TEXT,
        amount REAL, maturity REAL, weight REAL, weight_by_type REAL)''')
    rows = [
        ('Notes', None, '2027-07-31', 100, 1),
        ('Bonds', None, '2036-07-31', 900, 10),
        ('Notes', 'Total Treasury Notes', None, 100, 99),
        ('Bonds', 'Total Treasury Bonds', None, 900, 99),
        ('Total Marketable', None, None, 1000, 99),
    ]
    db.executemany('''INSERT INTO treasury_average_maturity
        (record_date, security_class1_desc, security_class2_desc, maturity_date,
         amount, maturity, weight) VALUES ('2026-07-31', ?, ?, ?, ?, ?, 1)''', rows)
    conn = Mock()
    conn.cursor.side_effect = lambda: SQLCursor(db)
    conn.commit.side_effect = db.commit
    fetcher = FiscalDataFetcher()
    fetcher.get_connection = Mock(return_value=conn)
    fetcher.ensure_table = Mock()
    fetcher.get_latest_date = Mock(return_value=date(2026, 7, 31))
    fetcher._fetch_fiscal_data = Mock(return_value=[])
    for _ in range(2):
        fetcher._handle_average_maturity(SERIES_AVERAGE_MATURITY)
        result = dict(db.execute('''SELECT security_class2_desc, maturity
            FROM treasury_average_maturity WHERE maturity_date IS NULL'''))
        assert result == {'Total Treasury Notes': 1, 'Total Treasury Bonds': 10,
                          'Total Marketable': 9.1}
        assert db.execute('''SELECT COUNT(*) FROM treasury_average_maturity
            WHERE maturity_date IS NULL AND weight IS NOT NULL''').fetchone()[0] == 0


@pytest.mark.parametrize('table', ['fred_gdp', 'fred_cpiaucl', 'fred_wresbal'])
def test_revised_fred_observation_updates_even_without_new_date(table):
    fetcher = FREDFetcher()
    config = next(c for c in fetcher.SERIES if c['table'] == table)
    fetcher.get_connection = Mock(return_value=Mock())
    fetcher.ensure_table = Mock()
    fetcher.get_latest_date = Mock(return_value=date(2026, 4, 1))
    fetcher._fetch_fred_observations = Mock(return_value=[
        {'date': '2026-04-01', 'value': '32824.7'},
    ])
    fetcher.upsert_rows = Mock()
    fetcher.fetch_series(config)
    fetcher._fetch_fred_observations.assert_called_once_with(config['series_ids'][0], start_date=None)
    assert fetcher.upsert_rows.call_args.args[3] == [(date(2026, 4, 1), 32824.7)]


def test_repo_refills_lagging_type_and_sums_both_completed_daily_auctions():
    fetcher = NYFedFetcher()
    conn = Mock()
    conn.cursor.return_value.fetchall.return_value = [
        ('Repo', date(2026, 9, 4)), ('Reverse Repo', date(2026, 7, 2)),
    ]
    fetcher.get_connection = Mock(return_value=conn)
    fetcher.ensure_table = Mock()
    def op(id_, kind, amount, status='Results'):
        return {'operationId': id_, 'operationDate': '2026-07-06',
                'operationType': kind, 'totalAmtAccepted': amount, 'auctionStatus': status}
    fetcher.session = Mock()
    fetcher.session.get.return_value.json.return_value = {'repo': {'operations': [
        op('am', 'Repo', 1e9), op('pm', 'Repo', 2e9),
        op('rrp', 'Reverse Repo', 675e6), op('am', 'Repo', 1e9),
        op('pending', 'Repo', None, 'Announced'),
    ]}}
    fetcher._handle_repo(SERIES_REPO)
    assert 'startDate=2026-06-25' in fetcher.session.get.call_args.args[0]
    rows = conn.cursor.return_value.executemany.call_args.args[1]
    assert rows == [('2026-07-06', 'Repo', 3.0), ('2026-07-06', 'Reverse Repo', 0.675)]


def test_omo_official_zero_allotment_has_no_rate():
    soup = BeautifulSoup((FIXTURES / 'omo_no_operation.html').read_text(encoding='utf-8'), 'html.parser')
    assert PBOCFetcher._parse_omo_html(soup) == [('2026-09-04', 7, None, 0.0)]


def test_shibor_places_each_tenor_and_bp_change_in_its_own_columns():
    fetcher = PBOCFetcher()
    fetcher.session = Mock()
    fetcher.rate_limit_pause = Mock()
    responses = []
    for tenor, rate, change in [('301', 1.429, -0.21), ('001', 1.255, -1)]:
        response = Mock()
        response.json.return_value = {'result': {'pages': 2, 'data': [{
            'REPORT_DATE': '2026-12-04 00:00:00', 'INDICATOR_ID': tenor,
            'IR_RATE': rate, 'CHANGE_RATE': change,
        }]}}
        responses.append(response)
    fetcher.session.get.side_effect = responses
    row, = fetcher._fetch_shibor(latest_date=date(2026, 11, 13))
    assert row == (date(2026, 12, 4), 1.255, -1, *(None,) * 12, 1.429, -0.21)


def test_shibor_stale_feed_cannot_replace_newer_history():
    fetcher = PBOCFetcher()
    fetcher.get_connection = Mock()
    fetcher.get_latest_date = Mock(return_value=date(2026, 12, 4))
    fetcher.session = Mock()
    fetcher.session.get.return_value.json.return_value = {'result': {'pages': 1, 'data': [{
        'REPORT_DATE': '2026-12-03', 'INDICATOR_ID': '001', 'IR_RATE': 1.2, 'CHANGE_RATE': 1,
    }]}}
    config = next(s for s in fetcher.SERIES if s['table'] == 'pboc_shibor')
    with pytest.raises(ValueError, match='regressed history'):
        fetcher.fetch_series(config)
    assert "REPORT_DATE>='2026-11-03'" in fetcher.session.get.call_args.kwargs['params']['filter']
    fetcher.get_connection.return_value.cursor.return_value.executemany.assert_not_called()


def test_mof_keeps_published_amounts_with_missing_growth():
    data = MOFFetcher()._parse_report("""
        <div class="TRS_Editor">全国政府性基金收入 29777 亿元，同比增长11.3%。
        国有土地使用权出让收入 23306 亿元。国有土地使用权出让收入相关支出
        23348亿元，与上年同期持平。</div>""")
    assert data['gov_fund_revenue'] == 29777
    assert data['gov_fund_revenue_yoy'] == 11.3
    assert data['land_revenue'] == 23306
    assert data['land_revenue_yoy'] is None
    assert data['land_expenditure_yoy'] == 0
    growth_only = MOFFetcher()._parse_report('其中国有土地使用权出让收入下降7.6%。')
    assert growth_only['land_revenue'] is None
    assert growth_only['land_revenue_yoy'] == -7.6
    old = MOFFetcher()._parse_report('国有土地使用权出让收入４５５３亿元，同比减少２５７９亿元，下降３６．２％。')
    assert (old['land_revenue'], old['land_revenue_yoy']) == (4553, -36.2)


def test_mof_partial_refresh_saves_good_reports_and_reports_missing_periods():
    fetcher = MOFFetcher()
    conn = Mock()
    conn.cursor.return_value.fetchall.return_value = [(date(2025, 12, 31),), (date(2026, 9, 30),)]
    fetcher.get_connection = Mock(return_value=conn)
    fetcher._get_report_links = Mock(return_value=[
        ('2026年1-10月财政收支情况', 'recent', '2026-11-20'),
        ('2026年前三季度财政收支情况', 'unavailable', '2026-10-20'),
        ('2025年财政收支情况', 'old', '2026-01-20'),
    ])

    def report(url):
        if url == 'unavailable':
            raise RuntimeError('failed download')
        return fetcher._parse_report('国有土地使用权出让收入下降7.6%。')

    fetcher._fetch_one_report = Mock(side_effect=report)
    with pytest.raises(RuntimeError, match='MOF reports unavailable'):
        fetcher.fetch_series(fetcher.SERIES[0])
    assert {c.args[0] for c in fetcher._fetch_one_report.call_args_list} == {'recent', 'unavailable'}
    sql, rows = conn.cursor.return_value.executemany.call_args.args
    assert 'land_revenue = COALESCE(VALUES(land_revenue), land_revenue)' in sql
    assert rows == [(date(2026, 10, 31), '2026-11-20', None, None, None, -7.6, None, None)]


def test_macro_monthly_database_preserves_release_codes_and_prefers_api_precision():
    fetcher = NBSFetcher()
    fetcher.rate_limit_pause = Mock()
    observation = {'_id': 'bfb626c0dfa04afab67937c452ca9f50', 'da': '000000000000',
                   'value': '57215.36', 'i_showname': '房地产投资_累计值 (亿元)'}
    fetcher._nbs_v2_esdata = Mock(side_effect=[
        [{'code': '202610MM', 'values': [observation]}], *([[]] * 7),
    ])
    october = date(2026, 10, 1)
    fallback_growth = (october, 'A060102', '房地产投资累计增长', -10.0)
    fetcher._fetch_macro_releases = Mock(return_value=[
        (october, 'A060101', '房地产投资', 57215.0), fallback_growth,
    ])
    primary, supplement = fetcher._fetch_real_estate_macro()
    assert primary == [(october, 'A060101', observation['i_showname'], 57215.36)]
    assert supplement == [fallback_growth]


def test_omo_official_header_and_decimal_whitespace():
    soup = BeautifulSoup((FIXTURES / 'omo_operation.html').read_text(encoding='utf-8'), 'html.parser')
    assert PBOCFetcher._parse_omo_html(soup) == [('2026-09-07', 7, 1.4, 5.0)]


def test_overnight_amount_in_prose_does_not_inherit_seven_day_rate():
    soup = BeautifulSoup((FIXTURES / 'omo_operation.html').read_text(encoding='utf-8'), 'html.parser')
    soup.find(id='zoom').append('同时，开展了6985亿元隔夜逆回购操作。')
    assert PBOCFetcher._parse_omo_html(soup) == [
        ('2026-09-07', 7, 1.4, 5.0), ('2026-09-07', 1, None, 6985.0),
    ]


def test_omo_backfills_missing_overnight_history_beyond_recent_window():
    fetcher = PBOCFetcher()
    conn = Mock()
    conn.cursor.return_value.fetchone.side_effect = [
        (None,), None, (date(2013, 1, 1),),  # No zero rates, missing overnight, old history present
    ]
    listing = '<a href="/125475/20260629/index.html">June</a><span class="hui12">2026-06-29</span>'
    notice = '<div id="zoom">2026年6月29日开展了100亿元隔夜逆回购操作。</div>'
    fetcher._get_pboc_html = Mock(side_effect=[listing, notice, ''])
    fetcher.rate_limit_pause = Mock()
    fetcher.upsert_rows = Mock()
    fetcher._fetch_omo(latest_date=date(2026, 12, 4), _conn=conn)
    assert fetcher.upsert_rows.call_args.args[3] == [('2026-06-29', 1, None, 100.0)]


def test_omo_update_revisits_old_zero_and_overwrites_it_with_null():
    fetcher = PBOCFetcher()
    conn = Mock()
    conn.cursor.return_value.fetchone.side_effect = [
        (date(2026, 6, 3),),  # older than the normal month of overlap
        (date(2013, 1, 1),),  # historical backfill already exists
    ]
    listing = '''<a href="/125475/20260904/index.html">September</a>
        <a href="/125475/20260603/index.html">June</a>
        <span class="hui12">2026-09-04</span><span class="hui12">2026-06-03</span>'''
    september = (FIXTURES / 'omo_no_operation.html').read_text(encoding='utf-8')
    june = september.replace('2026年9月4日', '2026年6月3日')
    fetcher._get_pboc_html = Mock(side_effect=[listing, september, june, ''])
    fetcher.rate_limit_pause = Mock()
    fetcher.upsert_rows = Mock()
    fetcher.insert_ignore_rows = Mock()
    fetcher._fetch_omo(latest_date=date(2026, 9, 4), _conn=conn)
    rows = fetcher.upsert_rows.call_args.args[3]
    assert rows == [('2026-09-04', 7, None, 0.0), ('2026-06-03', 7, None, 0.0)]
    assert fetcher.upsert_rows.call_args.kwargs == {'on_duplicate_update': ['rate', 'volume']}
    fetcher.insert_ignore_rows.assert_not_called()


@pytest.mark.parametrize('header,row,expected', [
    ('期限|中标量|中标利率', '7天|1,000亿元|2.00%', (2.0, 1000.0)),
    ('期限|操作利率（%）|投标量|中标量', '7天|1.40|20亿元|10亿元', (1.4, 10.0)),
    ('期限|操作 利率|投标量|中标量', '隔夜|1. 25 %|2230亿元|2230亿元', (1.25, 2230.0)),
])
def test_omo_preserves_old_and_new_named_column_formats(header, row, expected):
    def tr(values):
        return '<tr>' + ''.join(f'<td>{v}</td>' for v in values.split('|')) + '</tr>'
    html = '<div id="zoom">2026年9月1日逆回购<table>' + tr(header) + tr(row) + '</table></div>'
    parsed, = PBOCFetcher._parse_omo_html(BeautifulSoup(html, 'html.parser'))
    assert parsed[1] == (1 if row.startswith('隔夜') else 7)
    assert parsed[2:] == expected


@pytest.mark.parametrize('title,month', [
    ('2026年上半年社会消费品零售总额增长1.3%', 6),
    ('2026年前三季度社会消费品零售总额增长1.3%', 9),
    ('2026年一季度社会消费品零售总额增长1.3%', 3),
    ('2026年全年社会消费品零售总额增长1.3%', 12),
    ('2026年1—2月份社会消费品零售总额增长1.3%', 2),
    ('2026年7月份社会消费品零售总额增长1.3%', 7),
])
def test_retail_named_and_numeric_periods(title, month):
    assert NBSFetcher._parse_retail_release_period(title) == date(2026, month, 1)


def test_retail_half_year_release_populates_june_without_ytd_double_count():
    fetcher = NBSFetcher()
    fetcher.session = Mock()
    fetcher.session.get.return_value.text = (FIXTURES / 'retail_june.html').read_text(encoding='utf-8')
    cells = fetcher._fetch_retail_release('2026年上半年社会消费品零售总额增长1.3%', 'fixture')
    assert cells[(date(2026, 6, 1), 'total')] == {
        'monthly_value': 42691.0, 'monthly_yoy': 1.0,
        'ytd_value': 248722.0, 'ytd_yoy': 1.3,
    }


def test_retail_fills_june_even_when_api_and_database_have_july():
    fetcher = NBSFetcher()
    total = next(v for v in RETAIL_INDICATORS if v[0] == 'total')
    def api(cid, ids, dts, **kwargs):
        if cid == total[2]:
            return [{'code': '202607MM', 'values': [
                {'_id': total[3]['ytd_value'], 'value': '287744'},
            ]}]
        return []
    fetcher._nbs_v2_esdata = Mock(side_effect=api)
    fetcher.rate_limit_pause = Mock()
    def releases(after_date, max_pages):
        assert after_date < date(2026, 6, 1)
        return {(date(2026, 6, 1), 'total'): {'ytd_value': 248722.0}}
    fetcher._fetch_retail_releases = Mock(side_effect=releases)
    primary, supplement = fetcher._fetch_retail_sales(latest_date=date(2026, 7, 1))
    assert [r[0] for r in primary] == [date(2026, 7, 1)]
    assert [r[0] for r in supplement] == [date(2026, 6, 1)]


@pytest.mark.parametrize('table,latest,first_year', [
    ('yield_curve', None, 1990),
    ('real_yield_curve', None, 2003),
    ('real_yield_curve', date(2024, 8, 2), 2024),
])
def test_yield_curve_starts_at_publication_or_latest_year(table, latest, first_year):
    fetcher = TreasuryFetcher()
    fetcher.get_connection = Mock()
    fetcher.get_latest_date = Mock(return_value=latest)
    fetcher.session.get = Mock(side_effect=RuntimeError('stop at first request'))
    cfg = next(s for s in fetcher.SERIES if s['table'] == table)
    with pytest.raises(RuntimeError, match='stop at first request'):
        fetcher.fetch_series(cfg)
    assert fetcher.session.get.call_args.args[0].endswith(f'field_tdr_date_value={first_year}')


def test_house_price_release_only_fills_missing_cells(monkeypatch):
    period = date(2026, 10, 1)
    monkeypatch.setattr('fetch_data.sources.nbs.HP_CITIES', [('北京', '110000')])
    fetcher = NBSFetcher()
    conn = Mock()
    fetcher.get_connection = Mock(return_value=conn)
    fetcher.get_latest_date = Mock(return_value=period)
    fetcher.rate_limit_pause = Mock()
    fetcher._nbs_v2_house_city = Mock(return_value={
        period: {'new_mom': 99.9, 'new_yoy': 98.1},
    })
    release = (period, '北京', 99.8, None, 100.1, *(None,) * 13)
    fetcher._fetch_house_price_releases = Mock(return_value=[release])
    cfg = next(s for s in fetcher.SERIES if s['table'] == 'nbs_house_price')
    fetcher.fetch_series(cfg)
    assert fetcher._fetch_house_price_releases.call_args.kwargs['after_date'] < period
    api, fallback = conn.cursor.return_value.executemany.call_args_list
    assert api.args[1][0][:5] == (period, '北京', 99.9, 98.1, None)
    assert fallback.args[1] == [release]
    for col in cfg['update_columns']:
        assert f'{col} = COALESCE(VALUES({col}), {col})' in api.args[0]
        assert f'{col} = COALESCE({col}, VALUES({col}))' in fallback.args[0]
