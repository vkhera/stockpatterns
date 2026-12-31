import json
import os
import re
import csv
import hashlib
import argparse
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import requests
import yfinance as yf
from bs4 import BeautifulSoup

try:
    import mysql.connector
except Exception:
    mysql = None

# Indian ETFs (NSE listings, use .NS suffix). Grouped for clarity.
INDIA_ETFS = {
    "Broad Market": [
        "NIFTYBEES.NS",
        "JUNIORBEES.NS",
        "NIFTY1.NS",
        "QNIFTY.NS",
        "IVZINNIFTY.NS",
        "BSLNIFTY.NS",
        "NIFTYIETF.NS",
        "SETFNIF50.NS",
        "LICNETFN50.NS",
        "AXISNIFTY.NS",
        "NETF.NS",
        "NIFTYETF.NS",
        "NIFTYADD.NS",
        "NIFTYBETF.NS",
        "HDFCNIFTY.NS",
        "NIF100BEES.NS",
        "NIF100IETF.NS",
        "HDFCNIF100.NS",
        "LICNFNHGP.NS",
        "BSE500IETF.NS",
        "HDFCBSE500.NS",
        "MONIFTY500.NS",
        "SENSEXIETF.NS",
        "HDFCSENSEX.NS",
        "LICNETFSEN.NS",
        "AXSENSEX.NS",
        "BSLSENETFG.NS",
        "SENSEXADD.NS",
    ],
    "Mid/Small": [
        "MIDCAPETF.NS",
        "HDFCMID150.NS",
        "MIDCAP.NS",
        "MOSMALL250.NS",
        "SMALLCAP.NS",
        "MIDSMALL.NS",
        "LICNMID100.NS",
        "MIDQ50ADD.NS",
        "MIDCAPBETA.NS",
        "MOM100.NS",
        "NEXT50.NS",
        "HDFCNEXT50.NS",
        "ABSLNN50ET.NS",
        "SETFNN50.NS",
    ],
    "Sector": [
        "BANKBEES.NS",
        "PSUBNKBEES.NS",
        "HDFCPVTBAN.NS",
        "SBIETFPB.NS",
        "FINIETF.NS",
        "BFSI.NS",
        "FMCGIETF.NS",
        "AUTOIETF.NS",
        "AUTOBEES.NS",
        "CONSUMBEES.NS",
        "SBIETFCON.NS",
        "AXISCETF.NS",
        "CONSUMIETF.NS",
        "INFRAIETF.NS",
        "ITBEES.NS",
        "IT.NS",
        "ITADD.NS",
        "ITETF.NS",
        "AXISTECETF.NS",
        "PHARMABEES.NS",
        "HEALTHIETF.NS",
        "AXISHCETF.NS",
        "HEALTHY.NS",
        "MOHEALTH.NS",
        "HEALTHADD.NS",
        "MAKEINDIA.NS",
    ],
    "Thematic": [
        "CPSEETF.NS",
        "ABSLPSE.NS",
        "SHARIABEES.NS",
        "MAKEINDIA.NS",
        "MNC.NS",
        "MAFANG.NS",
    ],
    "Factor": [
        "NV20BEES.NS",
        "NV20.NS",
        "NV20IETF.NS",
        "NIFTYBETA.NS",
        "SENSEXBETA.NS",
        "ALPHA.NS",
        "ALPHAETF.NS",
        "MOMOMENTUM.NS",
        "MOM30IETF.NS",
        "MOMENTUM.NS",
        "LOWVOLIETF.NS",
        "LOWVOL.NS",
        "LOWVOL1.NS",
        "MOLOWVOL.NS",
        "HDFCLOWVOL.NS",
        "HDFCMOMENT.NS",
        "HDFCQUAL.NS",
        "NIFTYQLITY.NS",
        "SBIETFQLTY.NS",
        "QUAL30IETF.NS",
        "EQUAL50ADD.NS",
        "DIVOPPBEES.NS",
        "HDFCVALUE.NS",
        "MOVALUE.NS",
        "MOQUALITY.NS",
        "HDFCGROWTH.NS",
    ],
    "Commodity": [
        "GOLDBEES.NS",
        "GOLDBETA.NS",
        "GOLD1.NS",
        "SETFGOLD.NS",
        "IVZINGOLD.NS",
        "TATAGOLD.NS",
        "GOLDCASE.NS",
        "SILVERBEES.NS",
        "SILVERIETF.NS",
        "SILVER.NS",
        "SILVERADD.NS",
        "SILVER1.NS",
        "SILVERBETA.NS",
        "SILVERAG.NS",
        "ESILVER.NS",
        "HDFCSILVER.NS",
    ],
    "International": [
        "MON100.NS",
        "MONQ50.NS",
        "MASPTOP50.NS",
        "MAHKTECH.NS",
        "HNGSNGBEES.NS",
    ],
    "Fixed Income/Liquid": [
        "LIQUIDBEES.NS",
        "LIQUIDETF.NS",
        "LIQUIDIETF.NS",
        "LIQUID1.NS",
        "LIQUID.NS",
        "LIQUIDSBI.NS",
        "LIQUIDCASE.NS",
        "LIQUIDADD.NS",
        "LIQUIDBETF.NS",
        "ABSLLIQUID.NS",
        "HDFCLIQUID.NS",
        "LICNETFGSC.NS",
        "SETF10GILT.NS",
        "MOGSEC.NS",
        "SDL26BEES.NS",
        "GILT5YBEES.NS",
        "GSEC5IETF.NS",
        "GSEC10IETF.NS",
        "GSEC10YEAR.NS",
        "GILT10BETA.NS",
        "GILT5BETA.NS",
        "AXISBPSETF.NS",
        "EBBETF0430.NS",
        "EBBETF0431.NS",
        "BBETF0432.NS",
        "EBBETF0433.NS",
    ],
}

PERIODS = [
    ("1 Week", 7),
    ("1 Month", 30),
    ("6 Months", 182),
    ("YTD", None),
    ("1 Year", 365),
]

OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "output")
os.makedirs(OUTPUT_DIR, exist_ok=True)
EXCLUSION_FILE = os.path.join(OUTPUT_DIR, "india_etf_exclusions.json")
RAW_52W_HIGH_CSV = os.path.join(OUTPUT_DIR, "indian_equity_52_week_highs.csv")
SUMMARY_52W_HIGH_CSV = os.path.join(OUTPUT_DIR, "indian_equity_52_week_high_summary.csv")
INDIA_ETF_DB_TABLE = "indian_etf_analysis_results"
INDIA_ETF_PENDING_DB_CSV = os.path.join(OUTPUT_DIR, "indian_etf_analysis_pending_db.csv")

ERROR_FLAGS = {}
INFO_CACHE = {}

INDIAN_EQUITY_TICKERS = [
    "RELIANCE.NS",
    "TCS.NS",
    "HDFCBANK.NS",
    "INFY.NS",
    "ICICIBANK.NS",
    "BHARTIARTL.NS",
    "ITC.NS",
    "HINDUNILVR.NS",
    "LT.NS",
    "KOTAKBANK.NS",
    "MARUTI.NS",
    "SBIN.NS",
    "AXISBANK.NS",
    "ASIANPAINT.NS",
    "TITAN.NS",
    "ONGC.NS",
    "NTPC.NS",
    "WIPRO.NS",
    "ULTRACEMCO.NS",
    "SUNPHARMA.NS",
    "BAJAJFINSV.NS",
    "M&M.NS",
    "POWERGRID.NS",
    "JSWSTEEL.NS",
    "TATASTEEL.NS",
    "EICHERMOT.NS",
    "HCLTECH.NS",
    "CIPLA.NS",
    "DRREDDY.NS",
    "GRASIM.NS",
    "NESTLEIND.NS",
    "ADANIPORTS.NS",
    "COALINDIA.NS",
    "BEL.NS",
    "INDUSINDBK.NS",
]

INDEX_PATTERNS = [
    (r"\bnifty\s*50\b", "nifty 50"),
    (r"\bnifty\s*next\s*50\b", "nifty next 50"),
    (r"\bnifty\s*100\b", "nifty 100"),
    (r"\bnifty\s*200\b", "nifty 200"),
    (r"\bnifty\s*500\b", "nifty 500"),
    (r"\bsensex\b", "sensex"),
    (r"\bnifty\s*midcap\s*150\b", "nifty midcap 150"),
    (r"\bnifty\s*midcap\s*100\b", "nifty midcap 100"),
    (r"\bnifty\s*midcap\s*50\b", "nifty midcap 50"),
    (r"\bnifty\s*smallcap\s*250\b", "nifty smallcap 250"),
    (r"\bnifty\s*smallcap\s*100\b", "nifty smallcap 100"),
    (r"\bnifty\s*smallcap\s*50\b", "nifty smallcap 50"),
    (r"\bnifty\s*bank\b|\bbank\s*nifty\b", "nifty bank"),
    (r"\bnifty\s*psu\s*bank\b", "nifty psu bank"),
    (r"\bnifty\s*pvt\s*bank\b|\bnifty\s*private\s*bank\b", "nifty private bank"),
    (r"\bnifty\s*it\b", "nifty it"),
    (r"\bnifty\s*fmcg\b", "nifty fmcg"),
    (r"\bnifty\s*auto\b", "nifty auto"),
    (r"\bnifty\s*infra\b", "nifty infra"),
    (r"\bnifty\s*pharma\b", "nifty pharma"),
    (r"\bnifty\s*health(\s*care)?\b", "nifty healthcare"),
    (r"\bnifty\s*consumption\b", "nifty consumption"),
    (r"\bnifty\s*financial\s*services\b", "nifty financial services"),
    (r"\bnifty\s*alpha\b", "nifty alpha"),
    (r"\bnifty\s*low\s*vol(atility)?\b", "nifty low volatility"),
    (r"\bnifty\s*momentum\b", "nifty momentum"),
    (r"\bnifty\s*quality\b", "nifty quality"),
    (r"\bnifty\s*value\b", "nifty value"),
    (r"\bnifty\s*equal\s*weight\s*50\b", "nifty equal weight 50"),
    (r"\bnifty\s*dividend\b", "nifty dividend"),
    (r"\bnifty\s*cpse\b", "nifty cpse"),
    (r"\bgold\b", "gold"),
    (r"\bsilver\b", "silver"),
    (r"\bliquid\b", "liquid"),
    (r"\bgsec\b|\bgilt\b", "gsec/gilt"),
    (r"\bsdl\b", "state development loan"),
]


def _serialize_row_for_json(row_dict):
    """Convert pandas/numpy values to JSON-safe python values."""
    cleaned = {}
    for key, value in row_dict.items():
        if pd.isna(value):
            cleaned[key] = None
        elif isinstance(value, (np.integer, np.int64, np.int32)):
            cleaned[key] = int(value)
        elif isinstance(value, (np.floating, np.float64, np.float32)):
            cleaned[key] = float(value)
        elif isinstance(value, (pd.Timestamp, datetime)):
            cleaned[key] = value.isoformat()
        else:
            cleaned[key] = value
    return cleaned


def _row_to_db_record(row_dict, analysis_type, run_timestamp):
    """Map one dataframe row to a generic DB record."""
    ticker = row_dict.get("ETF_Ticker") or row_dict.get("ETF") or row_dict.get("Ticker")
    group_name = row_dict.get("Group")

    cleaned_row = _serialize_row_for_json(row_dict)
    payload_json = json.dumps(cleaned_row, sort_keys=True)
    record_hash = hashlib.sha256(f"{analysis_type}|{payload_json}".encode("utf-8")).hexdigest()

    return {
        "analysis_type": analysis_type,
        "run_timestamp": run_timestamp.strftime("%Y-%m-%d %H:%M:%S"),
        "ticker": str(ticker) if ticker is not None else None,
        "underlying": None,
        "group_name": str(group_name) if group_name is not None else None,
        "record_hash": record_hash,
        "data_json": payload_json,
    }


def _dataframe_to_db_records(df, analysis_type, run_timestamp):
    records = []
    for row in df.to_dict(orient="records"):
        records.append(_row_to_db_record(row, analysis_type, run_timestamp))
    return records


def _load_pending_db_records(csv_path=INDIA_ETF_PENDING_DB_CSV):
    if not os.path.exists(csv_path):
        return []

    records = []
    with open(csv_path, "r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get("record_hash"):
                records.append(row)
    return records


def _save_pending_db_records(records, csv_path=INDIA_ETF_PENDING_DB_CSV):
    fieldnames = [
        "analysis_type",
        "run_timestamp",
        "ticker",
        "underlying",
        "group_name",
        "record_hash",
        "data_json",
    ]

    if not records:
        if os.path.exists(csv_path):
            os.remove(csv_path)
        return

    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for record in records:
            writer.writerow({k: record.get(k) for k in fieldnames})


def _dedupe_records_by_hash(records):
    deduped = {}
    for record in records:
        record_hash = record.get("record_hash")
        if record_hash:
            deduped[record_hash] = record
    return list(deduped.values())


def _create_india_etf_db_table_if_not_exists(cursor, table_name=INDIA_ETF_DB_TABLE):
    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        analysis_type VARCHAR(32) NOT NULL,
        run_timestamp DATETIME NOT NULL,
        ticker VARCHAR(32),
        underlying VARCHAR(32),
        group_name VARCHAR(64),
        record_hash CHAR(64) NOT NULL,
        data_json LONGTEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE KEY uq_record_hash (record_hash),
        INDEX idx_analysis_type (analysis_type),
        INDEX idx_run_timestamp (run_timestamp),
        INDEX idx_ticker (ticker)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
    """
    cursor.execute(create_sql)


def _insert_records_to_mysql(records, table_name=INDIA_ETF_DB_TABLE):
    if not records:
        return {"attempted": 0, "inserted": 0, "duplicates": 0}

    if mysql is None:
        raise RuntimeError("mysql.connector is not installed")

    from UpdateMySqlDB import load_db_config

    db_cfg = load_db_config()
    conn = mysql.connector.connect(**db_cfg)
    cursor = conn.cursor()
    try:
        _create_india_etf_db_table_if_not_exists(cursor, table_name)
        insert_sql = f"""
            INSERT IGNORE INTO {table_name}
            (analysis_type, run_timestamp, ticker, underlying, group_name, record_hash, data_json)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """
        payload = [
            (
                r.get("analysis_type"),
                r.get("run_timestamp"),
                r.get("ticker"),
                r.get("underlying"),
                r.get("group_name"),
                r.get("record_hash"),
                r.get("data_json"),
            )
            for r in records
        ]
        cursor.executemany(insert_sql, payload)
        inserted_count = max(cursor.rowcount, 0)
        conn.commit()
        return {
            "attempted": len(records),
            "inserted": inserted_count,
            "duplicates": max(len(records) - inserted_count, 0),
        }
    finally:
        cursor.close()
        conn.close()


def persist_analysis_with_fallback(df, analysis_type, run_timestamp, persist_mode="auto"):
    current_records = _dataframe_to_db_records(df, analysis_type, run_timestamp)
    pending_records = _load_pending_db_records()
    pending_before = len(pending_records)

    if persist_mode == "csv-only":
        combined_records = _dedupe_records_by_hash(pending_records + current_records)
        _save_pending_db_records(combined_records)
        print(
            "CSV-only mode: queued records for future DB sync. "
            f"Added this run: {len(current_records)} | Pending total: {len(combined_records)}"
        )
        return {
            "mode": persist_mode,
            "attempted": 0,
            "inserted": 0,
            "duplicates": 0,
            "pending_before": pending_before,
            "pending_after": len(combined_records),
            "queued_this_run": len(current_records),
            "status": "queued",
        }

    combined_records = _dedupe_records_by_hash(pending_records + current_records)
    if not combined_records:
        print("No records to persist or queue.")
        return {
            "mode": persist_mode,
            "attempted": 0,
            "inserted": 0,
            "duplicates": 0,
            "pending_before": pending_before,
            "pending_after": pending_before,
            "queued_this_run": 0,
            "status": "noop",
        }

    try:
        db_stats = _insert_records_to_mysql(combined_records)
        pending_after = pending_before
        if persist_mode == "auto":
            _save_pending_db_records([])
            pending_after = 0

        print(
            "MySQL persistence successful. "
            f"Attempted: {db_stats['attempted']} | Inserted: {db_stats['inserted']} | "
            f"Duplicates ignored: {db_stats['duplicates']} | Pending after run: {pending_after}"
        )
        return {
            "mode": persist_mode,
            "attempted": db_stats["attempted"],
            "inserted": db_stats["inserted"],
            "duplicates": db_stats["duplicates"],
            "pending_before": pending_before,
            "pending_after": pending_after,
            "queued_this_run": 0,
            "status": "db_success",
        }
    except Exception as e:
        if persist_mode == "auto":
            _save_pending_db_records(combined_records)
            print(
                "MySQL unavailable, queued records for later sync. "
                f"Pending records: {len(combined_records)} | Error: {e}"
            )
            return {
                "mode": persist_mode,
                "attempted": len(combined_records),
                "inserted": 0,
                "duplicates": 0,
                "pending_before": pending_before,
                "pending_after": len(combined_records),
                "queued_this_run": len(current_records),
                "status": "db_failed_queued",
            }

        print(f"MySQL unavailable in db-only mode. Error: {e}")
        return {
            "mode": persist_mode,
            "attempted": len(combined_records),
            "inserted": 0,
            "duplicates": 0,
            "pending_before": pending_before,
            "pending_after": pending_before,
            "queued_this_run": 0,
            "status": "db_failed_not_queued",
        }


def print_persistence_summary(stats):
    if not stats:
        return
    print("\nPersistence Summary:")
    print(
        f"  Mode={stats.get('mode')} | Status={stats.get('status')} | "
        f"Attempted={stats.get('attempted')} | Inserted={stats.get('inserted')} | "
        f"Duplicates={stats.get('duplicates')} | PendingBefore={stats.get('pending_before')} | "
        f"PendingAfter={stats.get('pending_after')} | QueuedThisRun={stats.get('queued_this_run')}"
    )


def _history_from_yfinance(ticker, start, end):
    try:
        data = yf.Ticker(ticker).history(start=start, end=end)
        return data if not data.empty else None
    except Exception as exc:
        message = str(exc)
        if "404" in message:
            flag_ticker(ticker, "http_404")
        return None


def _history_from_nsepython(ticker, start, end):
    """
    Optional fallback: uses nsepython if installed.
    Returns a DataFrame with a "Close" column or None.
    """
    try:
        from nsepython import equity_history  # type: ignore

        symbol = ticker.replace(".NS", "")
        start_str = start.strftime("%d-%m-%Y")
        end_str = end.strftime("%d-%m-%Y")
        raw = equity_history(symbol, "EQ", start_str, end_str)
        if raw is None or raw.empty:
            return None
        df = raw.rename(columns={"CH_CLOSE": "Close"})
        df["Close"] = pd.to_numeric(df["Close"], errors="coerce")
        df = df.dropna(subset=["Close"])
        return df if not df.empty else None
    except Exception:
        return None


def fetch_price_history(ticker, start, end):
    data = _history_from_yfinance(ticker, start, end)
    if data is not None:
        return data
    return _history_from_nsepython(ticker, start, end)


def flag_ticker(ticker, reason):
    ERROR_FLAGS.setdefault(ticker, set()).add(reason)


def has_recent_history(ticker, days=60):
    now = datetime.now()
    start = now - timedelta(days=days)
    data = fetch_price_history(ticker, start, now)
    if data is None or len(data) < 2:
        flag_ticker(ticker, "empty_history")
        return False
    return True


def load_exclusions():
    if not os.path.exists(EXCLUSION_FILE):
        return {}
    try:
        with open(EXCLUSION_FILE, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
        return payload.get("exclusions", {})
    except Exception:
        return {}


def save_exclusions(exclusions):
    payload = {
        "updated_at": datetime.now().strftime("%Y-%m-%d"),
        "exclusions": exclusions,
    }
    with open(EXCLUSION_FILE, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True)


def get_return(ticker, start, end):
    data = fetch_price_history(ticker, start, end)
    if data is None or len(data) < 2:
        return None
    start_price = data["Close"].iloc[0]
    end_price = data["Close"].iloc[-1]
    return (end_price - start_price) / start_price * 100


def get_ytd_return(ticker):
    now = datetime.now()
    start = datetime(now.year, 1, 1)
    return get_return(ticker, start, now)


def get_annualized_std(ticker, period_days=365):
    now = datetime.now()
    start = now - timedelta(days=period_days)
    data = fetch_price_history(ticker, start, now)
    if data is None or len(data) < 2:
        return None
    returns = data["Close"].pct_change().dropna()
    if returns.empty:
        return None
    return returns.std() * np.sqrt(252) * 100


def get_etf_name(ticker):
    return get_etf_info(ticker)["name"]


def infer_index_key(etf_name):
    if not etf_name:
        return None
    name = etf_name.lower()
    for pattern, key in INDEX_PATTERNS:
        if re.search(pattern, name):
            return key
    return None


def get_etf_info(ticker):
    cached = INFO_CACHE.get(ticker)
    if cached is not None:
        return cached
    info = {}
    try:
        info = yf.Ticker(ticker).info or {}
    except Exception:
        info = {}
    name = info.get("longName") or info.get("shortName") or ticker
    aum = info.get("totalAssets")
    if isinstance(aum, (int, float)) and np.isnan(aum):
        aum = None
    result = {
        "name": name,
        "aum": aum,
        "index_key": infer_index_key(name),
    }
    INFO_CACHE[ticker] = result
    return result


def select_primary_tickers(tickers):
    selected = {}
    for ticker in tickers:
        info = get_etf_info(ticker)
        index_key = info["index_key"] or ticker
        existing = selected.get(index_key)
        if existing is None:
            selected[index_key] = ticker
            continue
        current_aum = get_etf_info(existing)["aum"]
        candidate_aum = info["aum"]
        if current_aum is None and candidate_aum is None:
            continue
        if current_aum is None and candidate_aum is not None:
            selected[index_key] = ticker
            continue
        if candidate_aum is None and current_aum is not None:
            continue
        if candidate_aum > current_aum:
            selected[index_key] = ticker
    return list(selected.values())


def calculate_trend_sma(ticker):
    try:
        now = datetime.now()
        start = now - timedelta(days=250)
        data = fetch_price_history(ticker, start, now)
        if data is None or len(data) < 50:
            return "Unknown"
        sma_50 = data["Close"].rolling(window=50).mean()
        sma_200 = data["Close"].rolling(window=200).mean()
        current_price = data["Close"].iloc[-1]
        if pd.isna(sma_50.iloc[-1]):
            return "Unknown"
        above_50 = current_price > sma_50.iloc[-1]
        if len(data) >= 200 and not pd.isna(sma_200.iloc[-1]):
            above_200 = current_price > sma_200.iloc[-1]
            if above_50 and above_200:
                return "Uptrend"
            if not above_50 and not above_200:
                return "Downtrend"
            return "Sideways"
        return "Uptrend" if above_50 else "Downtrend"
    except Exception:
        return "Unknown"


def build_52_week_high_summary(rows, lookback_days=90):
    if not rows:
        return []

    df = pd.DataFrame(rows)
    if df.empty:
        return []

    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.normalize()
    elif "event_date" in df.columns:
        df["date"] = pd.to_datetime(df["event_date"], errors="coerce").dt.normalize()

    if "date" not in df.columns or df["date"].isna().all():
        return []

    cutoff = pd.Timestamp.now().normalize() - pd.Timedelta(days=lookback_days)
    recent = df[df["date"] >= cutoff]
    if recent.empty:
        return []

    counts = (
        recent.groupby("ticker", dropna=False)
        .size()
        .reset_index(name="count")
        .query("count > 1")
        .sort_values(["count", "ticker"], ascending=[False, True])
    )
    return counts.to_dict(orient="records")


def parse_dhan_52_week_high_html(html):
    if not html:
        return []

    soup = BeautifulSoup(html, "html.parser")
    entries = []
    seen = set()

    for link in soup.find_all("a", href=True):
        href = link.get("href", "")
        if "/stocks/" not in href:
            continue
        text = " ".join(link.get_text(" ", strip=True).split())
        if not text:
            continue
        match = re.search(
            r"^(?P<name>.+?)\s+(?P<price>[\d,]+\.\d{2})\s+(?P<change>[-+]?(?:\d{1,3}(?:,\d{3})*|\d+)(?:\.\d+)?)\s*\((?P<change_pct>[-+]?(?:\d+(?:\.\d+)?))%\)",
            text,
            flags=re.I,
        )
        if not match:
            continue

        name = re.sub(r"\s+", " ", match.group("name")).strip()
        if not name or len(name) < 3:
            continue
        key = name.lower()
        if key in seen:
            continue
        seen.add(key)
        entries.append(
            {
                "date": datetime.now().strftime("%Y-%m-%d"),
                "ticker": name,
                "close": None,
                "high": None,
                "source": "dhan",
                "company_name": name,
            }
        )

    return entries


def fetch_52_week_high_rows_from_dhan(url="https://dhan.co/stock-market-live/52-week-high-stocks/"):
    try:
        response = requests.get(url, timeout=20)
        response.raise_for_status()
        html = response.text
        rows = parse_dhan_52_week_high_html(html)
        return rows if rows else []
    except Exception:
        return []


def load_52_week_high_rows_from_csv(csv_path=RAW_52W_HIGH_CSV):
    if not os.path.exists(csv_path):
        return []
    try:
        df = pd.read_csv(csv_path)
        if df.empty:
            return []
        return df.to_dict(orient="records")
    except Exception:
        return []


def load_52_week_high_rows_from_mysql(table_name="indian_equity_52_week_highs"):
    try:
        from UpdateMySqlDB import load_db_config
        import mysql.connector
    except Exception:
        return None

    try:
        db_cfg = load_db_config()
        conn = mysql.connector.connect(**db_cfg)
        cursor = conn.cursor(dictionary=True)
        cursor.execute(
            f"SELECT event_date AS date, ticker, close_price AS close, high_price AS high, source "
            f"FROM {table_name} ORDER BY event_date DESC"
        )
        rows = cursor.fetchall()
        cursor.close()
        conn.close()
        return rows
    except Exception:
        return None


def load_52_week_high_rows(csv_path=RAW_52W_HIGH_CSV, table_name="indian_equity_52_week_highs"):
    mysql_rows = load_52_week_high_rows_from_mysql(table_name)
    if mysql_rows:
        return mysql_rows
    return load_52_week_high_rows_from_csv(csv_path)


def save_52_week_high_rows_to_mysql(rows, table_name="indian_equity_52_week_highs"):
    if not rows:
        return False

    try:
        from UpdateMySqlDB import load_db_config
        import mysql.connector
    except Exception:
        return False

    try:
        db_cfg = load_db_config()
        conn = mysql.connector.connect(**db_cfg)
        cursor = conn.cursor()
        cursor.execute(
            f"CREATE TABLE IF NOT EXISTS {table_name} ("
            "id INT AUTO_INCREMENT PRIMARY KEY,"
            "event_date DATE NOT NULL,"
            "ticker VARCHAR(64) NOT NULL,"
            "close_price DOUBLE,"
            "high_price DOUBLE,"
            "source VARCHAR(32),"
            "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP"
            ")"
        )
        insert_sql = (
            f"INSERT INTO {table_name} (event_date, ticker, close_price, high_price, source) "
            f"VALUES (%s, %s, %s, %s, %s)"
        )
        values = [
            (
                row.get("date") or row.get("event_date"),
                row.get("ticker"),
                row.get("close"),
                row.get("high"),
                row.get("source", "yfinance"),
            )
            for row in rows
        ]
        cursor.executemany(insert_sql, values)
        conn.commit()
        cursor.close()
        conn.close()
        return True
    except Exception:
        return False


def save_52_week_high_summary_to_mysql(summary_rows, table_name="indian_equity_52_week_high_summary"):
    if not summary_rows:
        return False

    try:
        from UpdateMySqlDB import load_db_config
        import mysql.connector
    except Exception:
        return False

    try:
        db_cfg = load_db_config()
        conn = mysql.connector.connect(**db_cfg)
        cursor = conn.cursor()
        cursor.execute(
            f"CREATE TABLE IF NOT EXISTS {table_name} ("
            "id INT AUTO_INCREMENT PRIMARY KEY,"
            "ticker VARCHAR(64) NOT NULL,"
            "count INT NOT NULL,"
            "analysis_date DATE NOT NULL"
            ")"
        )
        insert_sql = f"INSERT INTO {table_name} (ticker, count, analysis_date) VALUES (%s, %s, %s)"
        values = [
            (row["ticker"], row["count"], datetime.now().strftime("%Y-%m-%d"))
            for row in summary_rows
        ]
        cursor.executemany(insert_sql, values)
        conn.commit()
        cursor.close()
        conn.close()
        return True
    except Exception:
        return False


def persist_52_week_high_data(rows, summary_rows):
    df = pd.DataFrame(rows)
    summary_df = pd.DataFrame(summary_rows)

    if not df.empty:
        df.to_csv(RAW_52W_HIGH_CSV, index=False)
    else:
        pd.DataFrame(columns=["date", "ticker", "close", "high", "source"]).to_csv(
            RAW_52W_HIGH_CSV, index=False
        )

    if not summary_df.empty:
        summary_df.to_csv(SUMMARY_52W_HIGH_CSV, index=False)
    else:
        pd.DataFrame(columns=["ticker", "count"]).to_csv(SUMMARY_52W_HIGH_CSV, index=False)

    mysql_ok = save_52_week_high_rows_to_mysql(rows)
    summary_mysql_ok = save_52_week_high_summary_to_mysql(summary_rows)

    if mysql_ok or summary_mysql_ok:
        print("Stored 52-week-high data in MySQL and local CSVs.")
    else:
        print("MySQL unavailable; stored 52-week-high data in local CSVs only.")

    return RAW_52W_HIGH_CSV, SUMMARY_52W_HIGH_CSV


def fetch_52_week_high_rows(tickers=None, history_days=800, lookback_days=90):
    rows = fetch_52_week_high_rows_from_dhan()

    if not rows:
        selected_tickers = tickers or INDIAN_EQUITY_TICKERS
        today = datetime.now()
        start_date = today - timedelta(days=history_days)

        for ticker in selected_tickers:
            try:
                data = yf.Ticker(ticker).history(start=start_date, end=today)
                if data is None or data.empty:
                    continue
                if "High" not in data.columns or "Close" not in data.columns:
                    continue

                data = data.reset_index()
                if "Date" not in data.columns:
                    continue
                data = data.rename(columns={"Date": "date"})
                data = data.sort_values("date")
                data["prev_52w_high"] = data["High"].shift(1).rolling(window=252, min_periods=252).max()
                data["is_52w_high"] = data["High"] >= data["prev_52w_high"]

                for _, row in data[data["is_52w_high"]].iterrows():
                    rows.append(
                        {
                            "date": row["date"].strftime("%Y-%m-%d"),
                            "ticker": ticker,
                            "close": float(row.get("Close", 0.0)),
                            "high": float(row.get("High", 0.0)),
                            "source": "yfinance",
                        }
                    )
            except Exception:
                continue

    summary_rows = build_52_week_high_summary(rows, lookback_days=lookback_days)
    persist_52_week_high_data(rows, summary_rows)
    return rows, summary_rows


def analyze_indian_equity_52_week_highs(tickers=None, history_days=800, lookback_days=90):
    rows, summary_rows = fetch_52_week_high_rows(
        tickers=tickers,
        history_days=history_days,
        lookback_days=lookback_days,
    )

    print("\n" + "=" * 80)
    print("Indian Equity 52-Week High Analysis Complete")
    print(f"Rows stored: {len(rows)}")
    print(f"Summary rows stored: {len(summary_rows)}")
    if summary_rows:
        print("Top recurring 52-week-high equities:")
        for row in summary_rows[:10]:
            print(f"  {row['ticker']}: {row['count']} times")
    print(f"Raw CSV: {RAW_52W_HIGH_CSV}")
    print(f"Summary CSV: {SUMMARY_52W_HIGH_CSV}")
    print("=" * 80)

    return RAW_52W_HIGH_CSV, SUMMARY_52W_HIGH_CSV, rows, summary_rows


def analyze_indian_etfs(persist_mode="auto"):
    now = datetime.now()
    date_str = now.strftime("%d%m%Y")

    all_results = []
    exclusions = load_exclusions()

    for group, tickers in INDIA_ETFS.items():
        print(f"Analyzing {group} ETFs...")
        for ticker in select_primary_tickers(tickers):
            if ticker in exclusions:
                continue
            if not has_recent_history(ticker):
                continue
            print(f"  Analyzing {ticker}...")
            week_perf = get_return(ticker, now - timedelta(days=7), now)
            two_week_perf = get_return(ticker, now - timedelta(days=14), now)
            three_week_perf = get_return(ticker, now - timedelta(days=21), now)
            month_perf = get_return(ticker, now - timedelta(days=30), now)
            six_month_perf = get_return(ticker, now - timedelta(days=182), now)
            ytd_perf = get_ytd_return(ticker)
            etf_name = get_etf_name(ticker)
            trend_sma = calculate_trend_sma(ticker)
            risk = get_annualized_std(ticker)

            all_results.append(
                {
                    "ETF_Ticker": ticker,
                    "ETF_Name": etf_name,
                    "Group": group,
                    "1_Week_Performance_%": round_value(week_perf),
                    "2_Week_Performance_%": round_value(two_week_perf),
                    "3_Week_Performance_%": round_value(three_week_perf),
                    "1_Month_Performance_%": round_value(month_perf),
                    "6_Month_Performance_%": round_value(six_month_perf),
                    "YTD_Performance_%": round_value(ytd_perf),
                    "Risk_StdDev_%": round_value(risk),
                    "Trend_SMA": trend_sma,
                }
            )

    df = pd.DataFrame(all_results)
    df_sorted = df.sort_values(
        by=["1_Week_Performance_%", "1_Month_Performance_%"],
        ascending=[False, False],
        na_position="last",
    )

    print_group_summary(df_sorted)
    print_qc_summary(df_sorted)

    output_filename = f"india_etf_performance_{date_str}.csv"
    output_path = os.path.join(OUTPUT_DIR, output_filename)
    output_path = write_csv_safely(df_sorted, output_path)

    persist_stats = persist_analysis_with_fallback(
        df_sorted,
        analysis_type="indian_etf_performance",
        run_timestamp=now,
        persist_mode=persist_mode,
    )

    print("\n" + "=" * 80)
    print("India ETF Performance Analysis Complete!")
    print(f"Results saved to: {output_path}")
    print(f"Total ETFs analyzed: {len(all_results)}")
    if ERROR_FLAGS:
        for ticker, reasons in ERROR_FLAGS.items():
            existing = exclusions.get(ticker, [])
            merged = sorted(set(existing + list(reasons)))
            exclusions[ticker] = merged
        save_exclusions(exclusions)
        print(f"Exclusions updated: {EXCLUSION_FILE}")
    print("=" * 80)

    print_persistence_summary(persist_stats)

    return output_path


def write_csv_safely(df, output_path):
    """
    Write CSV, and if the target is locked/open, retry with a timestamped name.
    """
    try:
        df.to_csv(output_path, index=False)
        return output_path
    except PermissionError:
        base, ext = os.path.splitext(output_path)
        fallback = f"{base}_{datetime.now().strftime('%H%M%S')}{ext}"
        df.to_csv(fallback, index=False)
        return fallback


def round_value(value, digits=2):
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return value
    return round(value, digits)


def print_group_summary(df):
    if df.empty:
        return
    print("\nTop/Bottom performers by group (1-Week %):")
    groups = df.groupby("Group", dropna=False)
    for group, group_df in groups:
        valid = group_df.dropna(subset=["1_Week_Performance_%"])
        if valid.empty:
            continue
        top_row = valid.sort_values("1_Week_Performance_%", ascending=False).iloc[0]
        bottom_row = valid.sort_values("1_Week_Performance_%", ascending=True).iloc[0]
        print(
            f"  {group}: Top {top_row['ETF_Ticker']} ({top_row['1_Week_Performance_%']}%), "
            f"Bottom {bottom_row['ETF_Ticker']} ({bottom_row['1_Week_Performance_%']}%)"
        )


def print_qc_summary(df):
    if df.empty:
        return
    numeric_cols = [
        "1_Week_Performance_%",
        "1_Month_Performance_%",
        "6_Month_Performance_%",
        "YTD_Performance_%",
        "Risk_StdDev_%",
    ]
    missing_counts = df[numeric_cols].isna().sum().to_dict()
    print("\nQC summary:")
    print(f"  Missing values: {missing_counts}")
    movers = df.dropna(subset=["1_Week_Performance_%"]).sort_values(
        "1_Week_Performance_%", ascending=False
    )
    if not movers.empty:
        top = movers.head(5)[["ETF_Ticker", "1_Week_Performance_%"]].values.tolist()
        bottom = movers.tail(5)[["ETF_Ticker", "1_Week_Performance_%"]].values.tolist()
        print(f"  Top 5 (1-Week %): {top}")
        print(f"  Bottom 5 (1-Week %): {bottom}")


def parse_args():
    parser = argparse.ArgumentParser(description="Indian ETF analysis with MySQL+CSV fallback persistence")
    parser.add_argument(
        "--db-only",
        action="store_true",
        help="Persist to MySQL only (no fallback queue updates on DB failure)",
    )
    parser.add_argument(
        "--csv-only",
        action="store_true",
        help="Do not attempt MySQL; queue records locally for later DB sync",
    )
    parser.add_argument(
        "--skip-52w",
        action="store_true",
        help="Skip 52-week-high analysis",
    )
    return parser.parse_args()


def resolve_persist_mode(args):
    if args.db_only and args.csv_only:
        raise ValueError("Use only one of --db-only or --csv-only")
    if args.db_only:
        return "db-only"
    if args.csv_only:
        return "csv-only"
    return "auto"


if __name__ == "__main__":
    args = parse_args()
    persist_mode = resolve_persist_mode(args)

    analyze_indian_etfs(persist_mode=persist_mode)
    if not args.skip_52w:
        analyze_indian_equity_52_week_highs()
