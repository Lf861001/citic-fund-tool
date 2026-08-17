from __future__ import annotations

import json
import math
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, date, datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock, Thread
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import Request, urlopen


BASE_DIR = Path(__file__).resolve().parent.parent
WORK_DIR = BASE_DIR / "work"
DB_PATH = WORK_DIR / "citic_products.db"
HOST = "127.0.0.1"
PORT = int(os.environ.get("CITIC_API_PORT", "8001"))
DETAIL_TIMEOUT_SECONDS = 5
DETAIL_BATCH_SIZE = 50
DETAIL_WORKERS = 8
ACCEPTABLE_DETAIL_FAILURE_RATE = 0.05
CITIC_LIST_URL = "https://etrade.citicbank.com/portalweb/cms/getConsignProdList.htm"
CITIC_COMPANY_URL = "https://etrade.citicbank.com/portalweb/cms/getCmpSimpList.htm"
CITIC_DETAIL_URL = "https://etrade.citicbank.com/portalweb/cms/getFinDetailExpeInfo.htm"
BOC_HISTORY_URL = "https://www.bocwm.cn/webApi/cms/productNetWorth/getNetWorthImageByCode"
BOC_SOURCE_NAME = "中银理财官网"

PRODUCT_COLUMNS: dict[str, str] = {
    "code": "TEXT PRIMARY KEY",
    "name": "TEXT NOT NULL",
    "manager": "TEXT",
    "ta_code": "TEXT",
    "status_code": "TEXT",
    "status_label": "TEXT",
    "risk_code": "TEXT",
    "risk_label": "TEXT",
    "nav": "REAL",
    "nav_date": "TEXT",
    "income_unit": "REAL",
    "income_rate": "REAL",
    "income_rate_text": "TEXT",
    "currency_code": "TEXT",
    "currency_label": "TEXT",
    "currency_group": "TEXT",
    "sale_area": "TEXT",
    "ipo_mode_code": "TEXT",
    "ipo_mode_label": "TEXT",
    "category_code": "TEXT",
    "department_code": "TEXT",
    "department_label": "TEXT",
    "product_type_code": "TEXT",
    "official_win_rate": "REAL",
    "official_win_rate_text": "TEXT",
    "ipo_start_date": "TEXT",
    "ipo_end_date": "TEXT",
    "establishment_date": "TEXT",
    "annualized_1m": "REAL",
    "annualized_3m": "REAL",
    "history_observation_count": "INTEGER NOT NULL DEFAULT 0",
    "history_source": "TEXT",
    "history_as_of_date": "TEXT",
    "tracked_annualized_1m": "REAL",
    "tracked_annualized_3m": "REAL",
    "tracked_1m_observation_count": "INTEGER NOT NULL DEFAULT 0",
    "tracked_3m_observation_count": "INTEGER NOT NULL DEFAULT 0",
    "tracked_1m_start_date": "TEXT",
    "tracked_3m_start_date": "TEXT",
    "tracked_as_of_date": "TEXT",
    "official_period_1m": "REAL",
    "official_period_1m_label": "TEXT",
    "official_period_3m": "REAL",
    "official_period_3m_label": "TEXT",
    "official_interval_source": "TEXT",
    "official_interval_as_of_date": "TEXT",
    "official_interval_status": "TEXT",
    "official_history_observation_count": "INTEGER NOT NULL DEFAULT 0",
    "detail_url": "TEXT",
    "detail_status": "TEXT",
    "detail_checked_at": "TEXT",
    "source": "TEXT NOT NULL",
    "fetched_at": "TEXT NOT NULL",
}

STATUS_MAP = {
    "0": "开放期",
    "1": "停止交易",
    "2": "募集期",
    "3": "停止赎回",
    "4": "停止申购",
    "6": "产品封闭",
    "7": "发行成功",
}

RISK_MAP = {
    "1": "低风险",
    "2": "较低风险",
    "3": "中等风险",
    "4": "较高风险",
    "5": "高风险",
}

IPO_MODE_MAP = {
    "0": "公募",
    "1": "私募",
}

DEPARTMENT_MAP = {
    "LS": "零售",
    "SR": "私银",
}

CURRENCY_MAP = {
    "001": "人民币",
    "012": "英镑",
    "013": "港币",
    "014": "美元",
    "015": "瑞士法郎",
    "018": "新加坡元",
    "021": "瑞典克朗",
    "022": "丹麦克朗",
    "023": "挪威克朗",
    "027": "日元",
    "028": "加拿大元",
    "029": "澳大利亚元",
    "038": "欧元",
    "081": "澳门元",
}


@dataclass
class SyncResult:
    fetched_at: str
    total_count: int
    page_count: int
    saved_count: int
    status: str
    error_message: str | None = None


db_lock = Lock()
sync_lock = Lock()
detail_lock = Lock()
detail_thread: Thread | None = None


def utc_now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def init_db() -> None:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS products (
                code TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                manager TEXT,
                ta_code TEXT,
                status_code TEXT,
                status_label TEXT,
                risk_code TEXT,
                risk_label TEXT,
                nav REAL,
                nav_date TEXT,
                income_unit REAL,
                income_rate REAL,
                income_rate_text TEXT,
                currency_code TEXT,
                currency_label TEXT,
                currency_group TEXT,
                sale_area TEXT,
                ipo_mode_code TEXT,
                ipo_mode_label TEXT,
                category_code TEXT,
                department_code TEXT,
                department_label TEXT,
                product_type_code TEXT,
                official_win_rate REAL,
                official_win_rate_text TEXT,
                ipo_start_date TEXT,
                ipo_end_date TEXT,
                establishment_date TEXT,
                annualized_1m REAL,
                annualized_3m REAL,
                history_observation_count INTEGER NOT NULL DEFAULT 0,
                history_source TEXT,
                history_as_of_date TEXT,
                tracked_annualized_1m REAL,
                tracked_annualized_3m REAL,
                tracked_1m_observation_count INTEGER NOT NULL DEFAULT 0,
                tracked_3m_observation_count INTEGER NOT NULL DEFAULT 0,
                tracked_1m_start_date TEXT,
                tracked_3m_start_date TEXT,
                tracked_as_of_date TEXT,
                official_period_1m REAL,
                official_period_1m_label TEXT,
                official_period_3m REAL,
                official_period_3m_label TEXT,
                official_interval_source TEXT,
                official_interval_as_of_date TEXT,
                official_interval_status TEXT,
                official_history_observation_count INTEGER NOT NULL DEFAULT 0,
                detail_url TEXT,
                detail_status TEXT,
                detail_checked_at TEXT,
                source TEXT NOT NULL,
                fetched_at TEXT NOT NULL
            )
            """
        )
        columns = {row[1] for row in conn.execute("PRAGMA table_info(products)")}
        for column_name, column_type in PRODUCT_COLUMNS.items():
            if column_name not in columns:
                conn.execute(f"ALTER TABLE products ADD COLUMN {column_name} {column_type}")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sync_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                fetched_at TEXT NOT NULL,
                total_count INTEGER NOT NULL,
                page_count INTEGER NOT NULL,
                saved_count INTEGER NOT NULL,
                status TEXT NOT NULL,
                error_message TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS detail_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                total_count INTEGER NOT NULL DEFAULT 0,
                processed_count INTEGER NOT NULL DEFAULT 0,
                success_count INTEGER NOT NULL DEFAULT 0,
                failed_count INTEGER NOT NULL DEFAULT 0,
                skipped_count INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                error_message TEXT
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS yield_history (
                product_code TEXT NOT NULL,
                observation_date TEXT NOT NULL,
                income_unit REAL,
                income_rate REAL,
                source_name TEXT NOT NULL,
                source_url TEXT,
                collected_at TEXT NOT NULL,
                PRIMARY KEY (product_code, observation_date)
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_yield_history_product_date "
            "ON yield_history(product_code, observation_date DESC)"
        )
        conn.execute(
            """
            INSERT INTO yield_history (
                product_code, observation_date, income_unit, income_rate,
                source_name, source_url, collected_at
            )
            SELECT
                code,
                CASE
                    WHEN length(nav_date) = 8 AND nav_date NOT LIKE '%-%'
                        THEN substr(nav_date, 1, 4) || '-' || substr(nav_date, 5, 2) || '-' || substr(nav_date, 7, 2)
                    ELSE nav_date
                END,
                income_unit,
                income_rate,
                '中信银行公开详情',
                ?,
                fetched_at
            FROM products
            WHERE nav_date IS NOT NULL AND nav_date != ''
              AND (income_unit IS NOT NULL OR income_rate IS NOT NULL)
            ON CONFLICT(product_code, observation_date) DO UPDATE SET
                income_unit = excluded.income_unit,
                income_rate = excluded.income_rate,
                collected_at = excluded.collected_at
            """,
            (CITIC_DETAIL_URL,),
        )
        conn.commit()

    refresh_history_metrics()


def normalize_source_date(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    for date_format in ("%Y%m%d", "%Y-%m-%d", "%Y/%m/%d"):
        try:
            return datetime.strptime(text[:10], date_format).date().isoformat()
        except ValueError:
            continue
    return None


def calculate_annualized_return(observations: list[tuple[str, float]], minimum_count: int) -> float | None:
    if len(observations) < minimum_count:
        return None
    selected = observations[-minimum_count:]
    start = date.fromisoformat(selected[0][0])
    end = date.fromisoformat(selected[-1][0])
    natural_days = (end - start).days + 1
    if natural_days <= 0:
        return None
    growth = math.prod(1 + income_unit / 10000 for _, income_unit in selected)
    return growth ** (365 / natural_days) - 1


def calculate_recorded_annualized_return(
    observations: list[tuple[str, float]], maximum_count: int
) -> float | None:
    if not observations:
        return None
    selected = observations[-maximum_count:]
    start = date.fromisoformat(selected[0][0])
    end = date.fromisoformat(selected[-1][0])
    natural_days = (end - start).days + 1
    if natural_days <= 0:
        return None
    growth = math.prod(1 + income_unit / 10000 for _, income_unit in selected)
    return growth ** (365 / natural_days) - 1


def refresh_history_metrics(product_codes: list[str] | None = None) -> None:
    with db_lock, closing(sqlite3.connect(DB_PATH)) as conn, conn:
        if product_codes:
            placeholders = ",".join("?" for _ in product_codes)
            rows = conn.execute(
                f"""
                SELECT product_code, observation_date, income_unit, source_name, source_url
                FROM yield_history
                WHERE product_code IN ({placeholders}) AND income_unit IS NOT NULL
                ORDER BY product_code, observation_date
                """,
                product_codes,
            ).fetchall()
            target_codes = product_codes
        else:
            rows = conn.execute(
                """
                SELECT product_code, observation_date, income_unit, source_name, source_url
                FROM yield_history
                WHERE income_unit IS NOT NULL
                ORDER BY product_code, observation_date
                """
            ).fetchall()
            target_codes = [row[0] for row in conn.execute("SELECT code FROM products")]

        grouped: dict[str, list[tuple[str, float, str, str | None]]] = {}
        for product_code, observation_date, income_unit, source_name, source_url in rows:
            grouped.setdefault(product_code, []).append(
                (observation_date, float(income_unit), source_name, source_url)
            )

        updates = []
        for product_code in target_codes:
            observations = grouped.get(product_code, [])
            values = [(item[0], item[1]) for item in observations]
            tracked_values = [
                (item[0], item[1]) for item in observations if item[3] == CITIC_DETAIL_URL
            ]
            tracked_1m = tracked_values[-30:]
            tracked_3m = tracked_values[-90:]
            updates.append(
                (
                    calculate_annualized_return(values, 30),
                    calculate_annualized_return(values, 90),
                    len(observations),
                    observations[-1][2] if observations else None,
                    observations[-1][0] if observations else None,
                    calculate_recorded_annualized_return(tracked_values, 30),
                    calculate_recorded_annualized_return(tracked_values, 90),
                    len(tracked_1m),
                    len(tracked_3m),
                    tracked_1m[0][0] if tracked_1m else None,
                    tracked_3m[0][0] if tracked_3m else None,
                    tracked_values[-1][0] if tracked_values else None,
                    product_code,
                )
            )
        conn.executemany(
            """
            UPDATE products SET
                annualized_1m = ?, annualized_3m = ?, history_observation_count = ?,
                history_source = ?, history_as_of_date = ?,
                tracked_annualized_1m = ?, tracked_annualized_3m = ?,
                tracked_1m_observation_count = ?, tracked_3m_observation_count = ?,
                tracked_1m_start_date = ?, tracked_3m_start_date = ?, tracked_as_of_date = ?
            WHERE code = ?
            """,
            updates,
        )
        conn.commit()


def fetch_json(url: str, params: dict[str, Any], *, timeout: int = 20) -> dict[str, Any]:
    query = urlencode({key: value for key, value in params.items() if value is not None})
    request = Request(
        f"{url}?{query}",
        headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/json,text/plain,*/*",
        },
    )
    with urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8", errors="replace"))


def fetch_boc_official_data(product_code: str, checked_at: str) -> dict[str, Any]:
    history = fetch_json(
        BOC_HISTORY_URL,
        {"productCode": product_code, "dayCount": "120"},
        timeout=DETAIL_TIMEOUT_SECONDS,
    )
    dates = history.get("dateList") or []
    income_units = history.get("eachTenThousandProfitList") or []
    income_rates = history.get("sevenDayAnnualizationList") or []
    history_rows = []
    for index, raw_date in enumerate(dates):
        observation_date = normalize_source_date(raw_date)
        if not observation_date:
            continue
        income_unit = income_units[index] if index < len(income_units) else None
        income_rate = income_rates[index] if index < len(income_rates) else None
        history_rows.append(
            {
                "observation_date": observation_date,
                "income_unit": float(income_unit) if income_unit not in (None, "") else None,
                "income_rate": float(income_rate) / 100 if income_rate not in (None, "") else None,
            }
        )

    return {
        "official_interval_source": BOC_SOURCE_NAME,
        "official_interval_as_of_date": history_rows[-1]["observation_date"] if history_rows else None,
        "official_interval_status": "history_only",
        "official_history_observation_count": len(history_rows),
        "official_history": history_rows,
        "official_collected_at": checked_at,
    }


def normalize_product(raw: dict[str, Any], fetched_at: str) -> dict[str, Any]:
    status_code = str(raw.get("status", "") or "")
    risk_code = str(raw.get("riskLevel", "") or "")
    ipo_mode_code = str(raw.get("ipoMode", "") or "")
    department_code = str(raw.get("dePid", "") or "")
    code = str(raw.get("prdCode", "") or "").strip()

    return {
        "code": code,
        "name": str(raw.get("prdName", "") or "").strip(),
        "manager": str(raw.get("taName", "") or "").strip(),
        "ta_code": None,
        "status_code": status_code,
        "status_label": STATUS_MAP.get(status_code, status_code),
        "risk_code": risk_code,
        "risk_label": RISK_MAP.get(risk_code, risk_code),
        "nav": float(raw["nav"]) if raw.get("nav") not in (None, "") else None,
        "nav_date": str(raw.get("navDate", "") or "").strip(),
        "income_unit": None,
        "income_rate": None,
        "income_rate_text": None,
        "currency_code": None,
        "currency_label": None,
        "currency_group": None,
        "sale_area": raw.get("saleArea"),
        "ipo_mode_code": ipo_mode_code,
        "ipo_mode_label": IPO_MODE_MAP.get(ipo_mode_code, ipo_mode_code),
        "category_code": str(raw.get("cpfl", "") or "").strip(),
        "department_code": department_code,
        "department_label": DEPARTMENT_MAP.get(department_code, department_code),
        "product_type_code": str(raw.get("prdType", "") or "").strip(),
        "official_win_rate": None,
        "official_win_rate_text": None,
        "ipo_start_date": None,
        "ipo_end_date": None,
        "establishment_date": None,
        "annualized_1m": None,
        "annualized_3m": None,
        "history_observation_count": 0,
        "history_source": None,
        "history_as_of_date": None,
        "detail_url": None,
        "detail_status": "pending_discovery",
        "detail_checked_at": None,
        "source": "citic_public_list",
        "fetched_at": fetched_at,
    }


def upsert_products(products: list[dict[str, Any]]) -> None:
    if not products:
        return

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.executemany(
            """
            INSERT INTO products (
                code, name, manager, ta_code, status_code, status_label, risk_code, risk_label,
                nav, nav_date, income_unit, income_rate, income_rate_text, currency_code, currency_label, currency_group, sale_area, ipo_mode_code, ipo_mode_label,
                category_code, department_code, department_label, product_type_code,
                official_win_rate, official_win_rate_text, ipo_start_date, ipo_end_date,
                establishment_date, annualized_1m, annualized_3m, history_observation_count,
                history_source, history_as_of_date, detail_url, detail_status,
                detail_checked_at, source, fetched_at
            ) VALUES (
                :code, :name, :manager, :ta_code, :status_code, :status_label, :risk_code, :risk_label,
                :nav, :nav_date, :income_unit, :income_rate, :income_rate_text, :currency_code, :currency_label, :currency_group, :sale_area, :ipo_mode_code, :ipo_mode_label,
                :category_code, :department_code, :department_label, :product_type_code,
                :official_win_rate, :official_win_rate_text, :ipo_start_date, :ipo_end_date,
                :establishment_date, :annualized_1m, :annualized_3m, :history_observation_count,
                :history_source, :history_as_of_date, :detail_url, :detail_status,
                :detail_checked_at, :source, :fetched_at
            )
            ON CONFLICT(code) DO UPDATE SET
                name = excluded.name,
                manager = excluded.manager,
                ta_code = COALESCE(excluded.ta_code, products.ta_code),
                status_code = excluded.status_code,
                status_label = excluded.status_label,
                risk_code = excluded.risk_code,
                risk_label = excluded.risk_label,
                nav = excluded.nav,
                nav_date = excluded.nav_date,
                income_unit = COALESCE(excluded.income_unit, products.income_unit),
                income_rate = COALESCE(excluded.income_rate, products.income_rate),
                income_rate_text = COALESCE(excluded.income_rate_text, products.income_rate_text),
                currency_code = COALESCE(excluded.currency_code, products.currency_code),
                currency_label = COALESCE(excluded.currency_label, products.currency_label),
                currency_group = COALESCE(excluded.currency_group, products.currency_group),
                sale_area = excluded.sale_area,
                ipo_mode_code = excluded.ipo_mode_code,
                ipo_mode_label = excluded.ipo_mode_label,
                category_code = excluded.category_code,
                department_code = excluded.department_code,
                department_label = excluded.department_label,
                product_type_code = excluded.product_type_code,
                source = excluded.source,
                fetched_at = excluded.fetched_at
            """,
            products,
        )
        conn.commit()


def fetch_company_map() -> dict[str, list[str]]:
    request = Request(
        f"{CITIC_COMPANY_URL}?cpType=6&callback=?",
        headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/json,text/plain,*/*",
        },
    )
    with urlopen(request, timeout=20) as response:
        body = response.read().decode("utf-8", errors="replace")
    prefix = "?("
    suffix = ")"
    if body.startswith(prefix) and body.endswith(suffix):
        payload = json.loads(body[len(prefix) : -len(suffix)])
    else:
        payload = json.loads(body)

    result_list = payload.get("content", {}).get("resultList", []) if payload.get("content") else []
    company_map: dict[str, list[str]] = {}
    for item in result_list:
        name = str(item.get("taShortName", "") or "").strip()
        code = str(item.get("taCode", "") or "").strip()
        if name and code:
            company_map.setdefault(name, []).append(code)
    return company_map


def fetch_product_detail(row: sqlite3.Row, ta_codes: list[str], checked_at: str) -> dict[str, Any]:
    last_ta_code = ta_codes[0]
    for ta_code in ta_codes:
        last_ta_code = ta_code
        try:
            payload = fetch_json(
                CITIC_DETAIL_URL,
                {
                    "prdCode": row["code"],
                    "taCode": ta_code,
                    "prdType": row["product_type_code"] or "1",
                },
                timeout=DETAIL_TIMEOUT_SECONDS,
            )
            if payload.get("retCode") != "AAAAAAA" or not payload.get("content"):
                continue

            content = payload["content"]
            income_rate = content.get("incomeRate")
            income_rate_value = float(income_rate) if income_rate not in (None, "") else None
            currency_code = str(content.get("currType", "") or "").strip() or None
            result = {
                "code": row["code"],
                "ta_code": ta_code,
                "income_unit": float(content["incomeUnit"]) if content.get("incomeUnit") not in (None, "") else None,
                "income_rate": income_rate_value,
                "income_rate_text": f"{income_rate_value * 100:.4f}%" if income_rate_value is not None else None,
                "currency_code": currency_code,
                "currency_label": CURRENCY_MAP.get(currency_code, f"其他币种（{currency_code}）") if currency_code else None,
                "currency_group": "人民币" if currency_code == "001" else "非人民币" if currency_code else None,
                "ipo_start_date": normalize_source_date(content.get("ipoStartDate")),
                "ipo_end_date": normalize_source_date(content.get("ipoEndDate")),
                "establishment_date": normalize_source_date(content.get("estabDate")),
                "observation_date": normalize_source_date(content.get("navDate") or row["nav_date"]),
                "detail_status": "detail_ok",
                "detail_checked_at": checked_at,
            }
            if "中银理财" in (row["manager"] or ""):
                try:
                    result.update(fetch_boc_official_data(row["code"], checked_at))
                except Exception:  # CITIC detail remains usable when the manager source times out.
                    result.update(
                        {
                            "official_interval_source": BOC_SOURCE_NAME,
                            "official_interval_status": "fetch_failed",
                        }
                    )
            return result
        except Exception:  # Try another TA code when the institution exposes more than one.
            continue

    return {
        "code": row["code"],
        "ta_code": last_ta_code,
        "detail_status": "detail_failed",
        "detail_checked_at": checked_at,
    }


def update_product_details(updates: list[dict[str, Any]]) -> None:
    if not updates:
        return
    with db_lock, closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.executemany(
            """
            UPDATE products SET
                ta_code = :ta_code,
                income_unit = COALESCE(:income_unit, income_unit),
                income_rate = COALESCE(:income_rate, income_rate),
                income_rate_text = COALESCE(:income_rate_text, income_rate_text),
                currency_code = COALESCE(:currency_code, currency_code),
                currency_label = COALESCE(:currency_label, currency_label),
                currency_group = COALESCE(:currency_group, currency_group),
                ipo_start_date = COALESCE(:ipo_start_date, ipo_start_date),
                ipo_end_date = COALESCE(:ipo_end_date, ipo_end_date),
                establishment_date = COALESCE(:establishment_date, establishment_date),
                official_period_1m = COALESCE(:official_period_1m, official_period_1m),
                official_period_1m_label = COALESCE(:official_period_1m_label, official_period_1m_label),
                official_period_3m = COALESCE(:official_period_3m, official_period_3m),
                official_period_3m_label = COALESCE(:official_period_3m_label, official_period_3m_label),
                official_interval_source = COALESCE(:official_interval_source, official_interval_source),
                official_interval_as_of_date = COALESCE(:official_interval_as_of_date, official_interval_as_of_date),
                official_interval_status = COALESCE(:official_interval_status, official_interval_status),
                official_history_observation_count = MAX(:official_history_observation_count, official_history_observation_count),
                detail_status = :detail_status,
                detail_checked_at = :detail_checked_at,
                source = CASE WHEN :detail_status = 'detail_ok' THEN 'citic_public_detail' ELSE source END
            WHERE code = :code
            """,
            [
                {
                    "income_unit": None,
                    "income_rate": None,
                    "income_rate_text": None,
                    "currency_code": None,
                    "currency_label": None,
                    "currency_group": None,
                    "ipo_start_date": None,
                    "ipo_end_date": None,
                    "establishment_date": None,
                    "official_period_1m": None,
                    "official_period_1m_label": None,
                    "official_period_3m": None,
                    "official_period_3m_label": None,
                    "official_interval_source": None,
                    "official_interval_as_of_date": None,
                    "official_interval_status": None,
                    "official_history_observation_count": 0,
                    **item,
                }
                for item in updates
            ],
        )
        history_rows = [
            {
                "product_code": item["code"],
                "observation_date": item.get("observation_date"),
                "income_unit": item.get("income_unit"),
                "income_rate": item.get("income_rate"),
                "source_name": "中信银行公开详情",
                "source_url": CITIC_DETAIL_URL,
                "collected_at": item["detail_checked_at"],
            }
            for item in updates
            if item.get("detail_status") == "detail_ok"
            and item.get("observation_date")
            and (item.get("income_unit") is not None or item.get("income_rate") is not None)
        ]
        for item in updates:
            for observation in item.get("official_history", []):
                if observation.get("income_unit") is None and observation.get("income_rate") is None:
                    continue
                history_rows.append(
                    {
                        "product_code": item["code"],
                        "observation_date": observation["observation_date"],
                        "income_unit": observation.get("income_unit"),
                        "income_rate": observation.get("income_rate"),
                        "source_name": BOC_SOURCE_NAME,
                        "source_url": BOC_HISTORY_URL,
                        "collected_at": item.get("official_collected_at", item["detail_checked_at"]),
                    }
                )
        conn.executemany(
            """
            INSERT INTO yield_history (
                product_code, observation_date, income_unit, income_rate,
                source_name, source_url, collected_at
            ) VALUES (
                :product_code, :observation_date, :income_unit, :income_rate,
                :source_name, :source_url, :collected_at
            )
            ON CONFLICT(product_code, observation_date) DO UPDATE SET
                income_unit = COALESCE(excluded.income_unit, yield_history.income_unit),
                income_rate = COALESCE(excluded.income_rate, yield_history.income_rate),
                source_name = excluded.source_name,
                source_url = excluded.source_url,
                collected_at = excluded.collected_at
            """,
            history_rows,
        )
        conn.commit()
    if history_rows:
        refresh_history_metrics(list({row["product_code"] for row in history_rows}))


def create_detail_run(started_at: str, total_count: int, skipped_count: int) -> int:
    with sqlite3.connect(DB_PATH) as conn:
        cursor = conn.execute(
            """
            INSERT INTO detail_runs (started_at, total_count, skipped_count, status)
            VALUES (?, ?, ?, 'running')
            """,
            (started_at, total_count, skipped_count),
        )
        conn.commit()
        return int(cursor.lastrowid)


def update_detail_run(run_id: int, *, processed: int, success: int, failed: int) -> None:
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            UPDATE detail_runs
            SET processed_count = ?, success_count = ?, failed_count = ?
            WHERE id = ?
            """,
            (processed, success, failed, run_id),
        )
        conn.commit()


def enrich_product_details(fetched_at: str, only_incomplete: bool = False) -> None:
    global detail_thread
    run_id: int | None = None
    processed = success = failed = 0
    try:
        company_map = fetch_company_map()
    except Exception as error:  # noqa: BLE001
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                """
                INSERT INTO detail_runs (started_at, finished_at, status, error_message)
                VALUES (?, ?, 'failed', ?)
                """,
                (fetched_at, utc_now_iso(), str(error)),
            )
            conn.commit()
        with detail_lock:
            detail_thread = None
        return

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.row_factory = sqlite3.Row
        incomplete_clause = (
            "AND (detail_status != 'detail_ok' OR currency_code IS NULL "
            "OR (ipo_start_date IS NULL AND establishment_date IS NULL) "
            "OR (manager LIKE '%中银理财%' AND official_interval_status IS NULL))"
            if only_incomplete
            else ""
        )
        rows = conn.execute(
            f"""
            SELECT code, name, manager, product_type_code, nav_date
            FROM products
            WHERE product_type_code = '1'
            {incomplete_clause}
            """
        ).fetchall()
    eligible_rows = [(row, company_map.get(row["manager"])) for row in rows]
    targets = [(row, ta_codes) for row, ta_codes in eligible_rows if ta_codes]
    skipped = len(eligible_rows) - len(targets)
    run_id = create_detail_run(fetched_at, len(eligible_rows), skipped)

    try:
        for offset in range(0, len(targets), DETAIL_BATCH_SIZE):
            batch = targets[offset : offset + DETAIL_BATCH_SIZE]
            updates: list[dict[str, Any]] = []
            with ThreadPoolExecutor(max_workers=DETAIL_WORKERS) as executor:
                futures = {
                    executor.submit(fetch_product_detail, row, ta_codes, fetched_at): row["code"]
                    for row, ta_codes in batch
                }
                for future in as_completed(futures):
                    result = future.result()
                    updates.append(result)
                    processed += 1
                    if result["detail_status"] == "detail_ok":
                        success += 1
                    else:
                        failed += 1
            update_product_details(updates)
            update_detail_run(run_id, processed=processed, success=success, failed=failed)

        attempted = success + failed
        failure_rate = failed / attempted if attempted else 0
        final_status = "completed" if failure_rate <= ACCEPTABLE_DETAIL_FAILURE_RATE else "completed_with_gaps"
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                "UPDATE detail_runs SET finished_at = ?, status = ? WHERE id = ?",
                (utc_now_iso(), final_status, run_id),
            )
            conn.commit()
    except Exception as error:  # noqa: BLE001
        if run_id is not None:
            with sqlite3.connect(DB_PATH) as conn:
                conn.execute(
                    "UPDATE detail_runs SET finished_at = ?, status = 'failed', error_message = ? WHERE id = ?",
                    (utc_now_iso(), str(error), run_id),
                )
                conn.commit()
    finally:
        with detail_lock:
            detail_thread = None


def start_detail_enrichment(fetched_at: str, *, only_incomplete: bool = False) -> bool:
    global detail_thread
    with detail_lock:
        if detail_thread is not None and detail_thread.is_alive():
            return False
        detail_thread = Thread(
            target=enrich_product_details,
            args=(fetched_at, only_incomplete),
            name="citic-detail-enrichment",
            daemon=True,
        )
        detail_thread.start()
        return True


def insert_sync_run(result: SyncResult) -> None:
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            INSERT INTO sync_runs (fetched_at, total_count, page_count, saved_count, status, error_message)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                result.fetched_at,
                result.total_count,
                result.page_count,
                result.saved_count,
                result.status,
                result.error_message,
            ),
        )
        conn.commit()


def fetch_all_products() -> SyncResult:
    fetched_at = utc_now_iso()
    page_size = 20
    first_page = fetch_json(CITIC_LIST_URL, {"currentPage": 1, "pageSize": page_size, "orderFlag": 0})

    if first_page.get("retCode") != "AAAAAAA":
        raise RuntimeError(first_page.get("retMsg") or "中信公开列表接口返回异常。")

    total_count = int(first_page.get("totalCount") or 0)
    page_count = int(first_page.get("pageCount") or 0)
    result_list = first_page.get("content", {}).get("resultList", []) if first_page.get("content") else []
    normalized = [normalize_product(item, fetched_at) for item in result_list]

    for page in range(2, page_count + 1):
        payload = fetch_json(CITIC_LIST_URL, {"currentPage": page, "pageSize": page_size, "orderFlag": 0})
        if payload.get("retCode") != "AAAAAAA":
            raise RuntimeError(f"抓取第 {page} 页失败：{payload.get('retMsg') or '未知错误'}")
        items = payload.get("content", {}).get("resultList", []) if payload.get("content") else []
        normalized.extend(normalize_product(item, fetched_at) for item in items)

    deduped = list({item["code"]: item for item in normalized if item["code"]}.values())
    with db_lock:
        upsert_products(deduped)

    result = SyncResult(
        fetched_at=fetched_at,
        total_count=total_count,
        page_count=page_count,
        saved_count=len(deduped),
        status="success",
    )
    insert_sync_run(result)
    start_detail_enrichment(fetched_at)
    return result


def get_products(
    *,
    search: str = "",
    risks: list[str] | None = None,
    statuses: list[str] | None = None,
    currency_groups: list[str] | None = None,
    min_income_unit: float | None = None,
    min_income_rate: float | None = None,
    max_income_rate_gap_pp: float | None = None,
    limit: int = 200,
) -> tuple[list[dict[str, Any]], int]:
    query = """
        SELECT
            code, name, manager, ta_code, status_code, status_label, risk_code, risk_label,
            nav, nav_date, income_unit, income_rate, income_rate_text, currency_code, currency_label, currency_group, sale_area, ipo_mode_code, ipo_mode_label,
            category_code, department_code, department_label, product_type_code,
            official_win_rate, official_win_rate_text, ipo_start_date, ipo_end_date,
            establishment_date, annualized_1m, annualized_3m, history_observation_count,
            history_source, history_as_of_date, detail_status,
            tracked_annualized_1m, tracked_annualized_3m,
            tracked_1m_observation_count, tracked_3m_observation_count,
            tracked_1m_start_date, tracked_3m_start_date, tracked_as_of_date,
            detail_checked_at, source, fetched_at
        FROM products
        WHERE 1 = 1
    """
    params: list[Any] = []

    if search:
        query += " AND (code LIKE ? OR name LIKE ? OR manager LIKE ?)"
        wildcard = f"%{search}%"
        params.extend([wildcard, wildcard, wildcard])
    if risks:
        query += f" AND risk_label IN ({','.join('?' for _ in risks)})"
        params.extend(risks)
    if statuses:
        query += f" AND status_label IN ({','.join('?' for _ in statuses)})"
        params.extend(statuses)
    if currency_groups:
        query += f" AND currency_group IN ({','.join('?' for _ in currency_groups)})"
        params.extend(currency_groups)
    if min_income_unit is not None:
        query += " AND income_unit >= ?"
        params.append(min_income_unit)
    if min_income_rate is not None:
        query += " AND income_rate >= ?"
        params.append(min_income_rate)
    if max_income_rate_gap_pp is not None:
        query += " AND income_unit IS NOT NULL AND income_rate IS NOT NULL"
        query += " AND ABS(income_unit * 365 / 10000.0 - income_rate) * 100 <= ?"
        params.append(max_income_rate_gap_pp)
    count_query = f"SELECT COUNT(*) AS count FROM ({query})"
    query += " ORDER BY risk_code ASC, COALESCE(income_rate, income_unit * 365 / 10000) DESC, code ASC LIMIT ?"
    query_params = [*params, limit]

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.row_factory = sqlite3.Row
        total = conn.execute(count_query, params).fetchone()["count"]
        rows = conn.execute(query, query_params).fetchall()
    items = []
    for row in rows:
        item = dict(row)
        income_unit = item.get("income_unit")
        actual_rate = item.get("income_rate")
        theoretical_rate = income_unit * 365 / 10000 if income_unit is not None else None
        gap_pp = (theoretical_rate - actual_rate) * 100 if theoretical_rate is not None and actual_rate is not None else None
        item["theoretical_income_rate"] = theoretical_rate
        item["theoretical_income_rate_text"] = f"{theoretical_rate * 100:.4f}%" if theoretical_rate is not None else None
        item["annualized_1m_text"] = (
            f"{item['annualized_1m'] * 100:.4f}%" if item.get("annualized_1m") is not None else None
        )
        item["annualized_3m_text"] = (
            f"{item['annualized_3m'] * 100:.4f}%" if item.get("annualized_3m") is not None else None
        )
        item["tracked_annualized_1m_text"] = (
            f"{item['tracked_annualized_1m'] * 100:.4f}%"
            if item.get("tracked_annualized_1m") is not None else None
        )
        item["tracked_annualized_3m_text"] = (
            f"{item['tracked_annualized_3m'] * 100:.4f}%"
            if item.get("tracked_annualized_3m") is not None else None
        )
        item["income_rate_gap_pp"] = gap_pp
        if gap_pp is None:
            item["income_rate_comparison"] = "数据不足"
            item["income_rate_gap_reason"] = "万份收益或实际7日年化缺失，无法比较。"
        elif abs(gap_pp) <= 0.10:
            item["income_rate_comparison"] = "基本一致"
            item["income_rate_gap_reason"] = "当天收益与最近7日平均水平接近。"
        elif gap_pp > 0:
            item["income_rate_comparison"] = "单日外推偏高"
            item["income_rate_gap_reason"] = "当天万份收益高于最近7日平均，可能受短期波动影响。"
        else:
            item["income_rate_comparison"] = "实际7日年化偏高"
            item["income_rate_gap_reason"] = "当天万份收益低于最近7日平均，前几日收益相对更高。"
        items.append(item)
    return items, total


def get_summary() -> dict[str, Any]:
    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        total = conn.execute("SELECT COUNT(*) AS count FROM products").fetchone()["count"]
        latest = conn.execute(
            "SELECT fetched_at, total_count, page_count, saved_count, status, error_message "
            "FROM sync_runs WHERE status = 'success' ORDER BY id DESC LIMIT 1"
        ).fetchone()
        latest_attempt = conn.execute(
            "SELECT fetched_at, total_count, page_count, saved_count, status, error_message "
            "FROM sync_runs ORDER BY id DESC LIMIT 1"
        ).fetchone()
        income_count = conn.execute(
            "SELECT COUNT(*) AS count FROM products WHERE income_unit IS NOT NULL OR income_rate IS NOT NULL"
        ).fetchone()["count"]

    return {
        "productCount": total,
        "incomeCount": income_count,
        "latestSync": dict(latest) if latest else None,
        "latestSyncAttempt": dict(latest_attempt) if latest_attempt else None,
    }


class ApiHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/api/health":
            self.respond_json(
                {
                    "status": "ok",
                    "serverTime": utc_now_iso(),
                    "databasePath": str(DB_PATH),
                }
            )
            return

        if parsed.path == "/api/products":
            query = parse_qs(parsed.query)
            search = query.get("search", [""])[0]
            risks = [value for item in query.get("risk", []) for value in item.split(",") if value]
            statuses = [value for item in query.get("status", []) for value in item.split(",") if value]
            currency_groups = [value for item in query.get("currency", []) for value in item.split(",") if value]
            try:
                min_income_unit = float(query["minIncomeUnit"][0]) if query.get("minIncomeUnit", [""])[0] else None
                min_income_rate = float(query["minIncomeRate"][0]) / 100 if query.get("minIncomeRate", [""])[0] else None
                max_income_rate_gap_pp = float(query["maxIncomeRateGapPp"][0]) if query.get("maxIncomeRateGapPp", [""])[0] else None
            except ValueError:
                self.respond_json({"error": "收益筛选值必须是数字。"}, status=HTTPStatus.BAD_REQUEST)
                return
            if max_income_rate_gap_pp is not None and max_income_rate_gap_pp < 0:
                self.respond_json({"error": "差距上限不能小于0。"}, status=HTTPStatus.BAD_REQUEST)
                return
            limit = min(int(query.get("limit", ["200"])[0]), 1000)
            items, filtered_count = get_products(
                search=search,
                risks=risks,
                statuses=statuses,
                currency_groups=currency_groups,
                min_income_unit=min_income_unit,
                min_income_rate=min_income_rate,
                max_income_rate_gap_pp=max_income_rate_gap_pp,
                limit=limit,
            )
            self.respond_json(
                {
                    "items": items,
                    "filteredCount": filtered_count,
                    "summary": get_summary(),
                }
            )
            return

        if parsed.path == "/api/summary":
            self.respond_json(get_summary())
            return

        self.respond_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/api/details/refresh":
            started = start_detail_enrichment(utc_now_iso(), only_incomplete=True)
            self.respond_json(
                {
                    "status": "started" if started else "already_running",
                    "summary": get_summary(),
                },
                status=HTTPStatus.ACCEPTED,
            )
            return

        if parsed.path == "/api/refresh":
            with sync_lock:
                try:
                    result = fetch_all_products()
                except Exception as error:  # noqa: BLE001
                    failed = SyncResult(
                        fetched_at=utc_now_iso(),
                        total_count=0,
                        page_count=0,
                        saved_count=0,
                        status="failed",
                        error_message=str(error),
                    )
                    insert_sync_run(failed)
                    self.respond_json(
                        {
                            "status": "failed",
                            "message": str(error),
                            "summary": get_summary(),
                        },
                        status=HTTPStatus.BAD_GATEWAY,
                    )
                    return

            self.respond_json(
                {
                    "status": "success",
                    "result": result.__dict__,
                    "summary": get_summary(),
                }
            )
            return

        self.respond_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)

    def do_OPTIONS(self) -> None:  # noqa: N802
        self.send_response(HTTPStatus.NO_CONTENT)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A003
        return

    def respond_json(self, payload: dict[str, Any], status: HTTPStatus = HTTPStatus.OK) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)


def ensure_seed_data() -> None:
    with sqlite3.connect(DB_PATH) as conn:
        existing = conn.execute("SELECT COUNT(*) FROM products").fetchone()[0]
    if existing == 0:
        try:
            fetch_all_products()
        except Exception as error:  # noqa: BLE001
            failed = SyncResult(
                fetched_at=utc_now_iso(),
                total_count=0,
                page_count=0,
                saved_count=0,
                status="failed",
                error_message=str(error),
            )
            insert_sync_run(failed)


def main() -> None:
    init_db()
    ensure_seed_data()
    server = ThreadingHTTPServer((HOST, PORT), ApiHandler)
    print(f"CITIC scraper API running at http://{HOST}:{PORT}")
    server.serve_forever()


if __name__ == "__main__":
    main()
