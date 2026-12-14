"""
MOFFetcher -- fetcher for Ministry of Finance land transfer revenue data.

Series:
    mof_land_revenue    国有土地使用权出让收入 (from monthly fiscal reports)

Source: 财政部「全国财政收支情况」汇总页与国库司月度报告
Data:   Monthly cumulative YTD values, published ~17-25 days after period end.
        Jan-Feb are usually combined, and Q1/H1/Q3 use special names.

Requires: pip install requests beautifulsoup4
"""

import os
import re
import sys
import unicodedata
from calendar import monthrange
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

_project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if _project_root not in sys.path:
    sys.path.insert(0, _project_root)

from fetch_data.base import BaseFetcher

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
MOF_BASE_URL = 'https://www.mof.gov.cn/zhengwuxinxi/redianzhuanti/quanguocaizhengshouzhiqingkuang/'
MOF_REPORT_BASE = 'https://gks.mof.gov.cn/tongjishuju/'
MOF_HEADERS = {
    'User-Agent': ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
                   'AppleWebKit/537.36 (KHTML, like Gecko) '
                   'Chrome/131.0.0.0 Safari/537.36'),
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9',
    'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
}


class MOFFetcher(BaseFetcher):
    """Fetches MOF land transfer revenue from monthly fiscal reports."""

    SERIES = [
        {
            'table': 'mof_land_revenue',
            'create_sql': """
                CREATE TABLE IF NOT EXISTS mof_land_revenue (
                    period DATE NOT NULL COMMENT '累计期间末日 (e.g. 2025-02-28 = 1-2月)',
                    report_date DATE COMMENT '报告发布日期',
                    gov_fund_revenue DECIMAL(18,2) COMMENT '全国政府性基金预算收入 (亿元)',
                    gov_fund_revenue_yoy DECIMAL(10,2) COMMENT '政府性基金收入同比 (%)',
                    land_revenue DECIMAL(18,2) COMMENT '国有土地使用权出让收入 (亿元)',
                    land_revenue_yoy DECIMAL(10,2) COMMENT '土地出让收入同比 (%)',
                    land_expenditure DECIMAL(18,2) COMMENT '土地出让收入相关支出 (亿元)',
                    land_expenditure_yoy DECIMAL(10,2) COMMENT '土地出让支出同比 (%)',
                    PRIMARY KEY (period)
                )
            """,
            'columns': [
                'period', 'report_date',
                'gov_fund_revenue', 'gov_fund_revenue_yoy',
                'land_revenue', 'land_revenue_yoy',
                'land_expenditure', 'land_expenditure_yoy',
            ],
        },
    ]

    def __init__(self):
        super().__init__(name='MOF')
        self._setup_cn_proxy()
        self.direct_session = self._create_session()
        self.direct_session.trust_env = False
        self._proxy_failed = False

    def _get(self, url, **kwargs):
        """GET with proxy first, then direct fallback.

        MOF pages are reachable directly from many hosts. A stale CN_PROXY
        should not block this source from updating.
        """
        if self._proxy_failed:
            return self.direct_session.get(url, **kwargs)
        try:
            return self.session.get(url, **kwargs)
        except Exception as exc:
            if not getattr(self, '_cn_proxies', None):
                raise
            self._proxy_failed = True
            self.logger.warning(
                f"  Proxy request failed for {url}: {exc}; retrying direct")
            return self.direct_session.get(url, **kwargs)

    def fetch_series(self, series_config):
        """Fetch and store one MOF series."""
        table = series_config['table']
        conn = self.get_connection()
        try:
            self.ensure_table(conn, series_config['create_sql'])
            cur = conn.cursor()
            try:
                cur.execute("SELECT period FROM mof_land_revenue")
                existing = {period for period, in cur.fetchall()}
            finally:
                cur.close()
            rows, failed = self._fetch_land_revenue(existing)
            self.upsert_rows(conn, table, series_config['columns'], rows,
                             on_duplicate_update=series_config['columns'][1:], coalesce=True)
            if failed:
                raise RuntimeError(f'MOF reports unavailable for {sorted(failed)}')
        finally:
            if conn.is_connected():
                conn.close()

    # -----------------------------------------------------------------------
    # Listing page scraper
    # -----------------------------------------------------------------------
    def _get_report_links(self):
        """Scrape fiscal report links from all MOF listing pages.

        Auto-detects total page count from pagination on the first page.
        Returns list of (title, url, report_date_str) sorted newest first.
        """
        reports = []
        page_count = 1
        page = 0
        while page < page_count:
            url = urljoin(MOF_BASE_URL, f'index_{page}.html' if page else '')
            resp = self._get(url, headers=MOF_HEADERS, timeout=30)
            resp.raise_for_status()
            resp.encoding = 'utf-8'
            if page == 0:
                match = re.search(r'\bcountPage\s*=\s*(\d+)', resp.text)
                if not match:
                    raise ValueError('MOF archive pagination not found')
                page_count = int(match[1])
            soup = BeautifulSoup(resp.text, 'html.parser')
            for li in soup.select('li'):
                a = li.select_one('a[href]')
                if not a:
                    continue
                title = a.get('title') or a.get_text(strip=True)
                if '财政收支情况' not in title:
                    continue
                report_url = urljoin(url, a['href'])
                published = re.search(r'\d{4}-\d{2}-\d{2}', li.get_text())
                reports.append((title, report_url, published[0] if published else None))
            page += 1
            self.rate_limit_pause(0.5)
        return reports

    # -----------------------------------------------------------------------
    # Period parsing
    # -----------------------------------------------------------------------
    @staticmethod
    def _parse_period(title):
        """Parse report title → last day of the cumulative period end month.

        Examples:
            "2025年1-2月财政收支情况"   → date(2025, 2, 28)
            "2025年一季度财政收支情况"   → date(2025, 3, 31)
            "2025年1-5月财政收支情况"   → date(2025, 5, 31)
            "2025年上半年财政收支情况"   → date(2025, 6, 30)
            "2025年前三季度财政收支情况" → date(2025, 9, 30)
            "2024年10月财政收支情况"    → date(2024, 10, 31)
            "2025年财政收支情况"        → date(2025, 12, 31)
        """
        # Normalize dashes (em-dash, en-dash → hyphen)
        t = title.replace('\u2014', '-').replace('\u2013', '-')

        year_m = re.search(r'(\d{4})年', t)
        if not year_m:
            return None
        year = int(year_m.group(1))

        # "1-N月" explicit range
        m = re.search(r'1-(\d{1,2})月', t)
        if m:
            end_month = int(m.group(1))
            return date(year, end_month, monthrange(year, end_month)[1])

        # Quarterly / half-year keywords
        if '一季度' in t:
            return date(year, 3, 31)
        if '上半年' in t:
            return date(year, 6, 30)
        if '前三季度' in t:
            return date(year, 9, 30)

        # "N月财政收支" — single month label = cumulative through month N
        m = re.search(r'(\d{1,2})月(?:份)?财政收支', t)
        if m:
            end_month = int(m.group(1))
            return date(year, end_month, monthrange(year, end_month)[1])

        # Full year: "YYYY年财政收支情况" with no month
        if re.search(r'\d{4}年(?:全国)?财政收支', t):
            return date(year, 12, 31)

        return None

    # -----------------------------------------------------------------------
    # Report page parser — regex extraction from prose text
    # -----------------------------------------------------------------------
    @staticmethod
    def _extract_amount_yoy(prefix, text):
        """Extract (amount, yoy%) for an indicator by prefix string.

        Handles: 增长/下降 X.X%, and 持平 (0% YoY).
        Returns (None, None) if not found.
        """
        match = re.search(prefix + r'(?:为)?(\d+(?:\.\d+)?)亿元', text)
        if match:
            amount = float(match[1])
            clause = text[match.end():].lstrip('，,')
        else:
            # Some older reports publish year-on-year growth without the amount.
            match = re.search(prefix + r'(?=(?:同比)?(?:增长|下降))', text)
            if not match:
                return None, None
            amount = None
            clause = text[match.end():]
        comparator = r'(?:同比|比(?:上年|去年)(?:同期)?)?'
        # Older reports state the absolute change first, then its percentage.
        delta = r'(?:(?:增加|减少)[\d.]+亿元[，,])?'
        growth = re.match(comparator + delta + r'(增长|下降)([\d.]+)%', clause)
        if growth:
            magnitude = float(growth[2])
            return amount, -magnitude if growth[1] == '下降' else magnitude
        if amount is None:
            return None, None
        flat = re.match(r'(?:同比|与(?:上年|去年)(?:同期)?(?:相比)?)?持平', clause)
        return amount, 0.0 if flat else None

    def _parse_report(self, html):
        """Extract land revenue data from a fiscal report HTML page.

        Returns dict with keys: gov_fund_revenue, gov_fund_revenue_yoy,
        land_revenue, land_revenue_yoy, land_expenditure, land_expenditure_yoy.
        """
        soup = BeautifulSoup(html, 'html.parser')
        editor = soup.find(class_='TRS_Editor')
        text = editor.get_text() if editor else soup.get_text()

        text = re.sub(r'\s+', '', unicodedata.normalize('NFKC', text))
        result = {}
        result['gov_fund_revenue'], result['gov_fund_revenue_yoy'] = \
            self._extract_amount_yoy('全国政府性基金(?:预算)?收入', text)
        result['land_revenue'], result['land_revenue_yoy'] = \
            self._extract_amount_yoy('国有土地使用权出让收入', text)
        result['land_expenditure'], result['land_expenditure_yoy'] = \
            self._extract_amount_yoy('国有土地使用权出让收入(?:相关支出|安排的支出)', text)
        return result

    def _fetch_one_report(self, url):
        # The ministry also publishes Treasury Department articles in its
        # general-office archive with the same publication month and document ID.
        urls = [url]
        if url.startswith(MOF_REPORT_BASE):
            suffix = url[len(MOF_REPORT_BASE):]
            urls.append(urljoin('https://bgt.mof.gov.cn/zhuantilanmu/rdwyh/czyw/', suffix))
            urls.append(urljoin('https://m.mof.gov.cn/czsj/', suffix))
        for candidate in urls:
            try:
                resp = self._get(candidate, headers=MOF_HEADERS, timeout=20)
                resp.raise_for_status()
                resp.encoding = 'utf-8'
                if ('502 Bad Gateway' in resp.text[:500] or
                        not re.search(r'预算收入|财政收入|基金收入', resp.text)):
                    continue
                data = self._parse_report(resp.text)
                return data
            except (requests.RequestException, ValueError) as exc:
                self.logger.warning(f'MOF report {candidate}: {exc}')
        raise RuntimeError(f'Could not read MOF publication {url}')

    def _fetch_land_revenue(self, existing):
        reports = self._get_report_links()
        if not reports:
            raise RuntimeError('No MOF fiscal report links found')
        # Revisit recent releases for revisions, and retry historical gaps.
        recent = max(existing) - timedelta(days=45) if existing else date.min
        pending = {}
        for title, url, published in reports:
            period = self._parse_period(title)
            if period and (period not in existing or period >= recent):
                pending.setdefault(period, (url, published))
        rows, failed = [], []
        with ThreadPoolExecutor(max_workers=5) as executor:
            futures = {executor.submit(self._fetch_one_report, url): (period, published)
                       for period, (url, published) in pending.items()}
            for future in as_completed(futures):
                period, published = futures[future]
                try:
                    data = future.result()
                except Exception as exc:
                    self.logger.error(f'MOF {period}: {exc}')
                    failed.append(period)
                    continue
                if data['land_revenue'] is not None or data['land_revenue_yoy'] is not None:
                    rows.append((period, published, data['gov_fund_revenue'],
                                 data['gov_fund_revenue_yoy'], data['land_revenue'],
                                 data['land_revenue_yoy'], data['land_expenditure'],
                                 data['land_expenditure_yoy']))
        if not rows and not existing:
            raise RuntimeError('No MOF land revenue rows parsed')
        return sorted(rows), failed


if __name__ == '__main__':
    fetcher = MOFFetcher()
    fetcher.run()
