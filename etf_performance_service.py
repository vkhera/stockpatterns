from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
import pandas as pd
import numpy as np
import os
import re
import glob
from datetime import datetime, timedelta
import json
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import plotly.express as px

try:
    import mysql.connector
except Exception:
    mysql = None

from UpdateMySqlDB import load_db_config

app = FastAPI(title="ETF Performance Service", version="1.0.0")

OUTPUT_DIR = os.path.join(os.path.dirname(__file__), 'output')

ETF_DB_TABLE = "etf_analysis_results"
ETF_ANALYSIS_TYPE = "comprehensive"
INDIA_ETF_DB_TABLE = "indian_etf_analysis_results"
INDIA_ETF_ANALYSIS_TYPE = "indian_etf_performance"
HOLDINGS_SNAPSHOT_TABLE = "etf_holdings_snapshots"
DB_ACTIVITY_DAYS = 7


def _table_exists(cursor, table_name):
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = %s
        """,
        (table_name,),
    )
    row = cursor.fetchone()
    return bool(row and row[0] > 0)


def _column_exists(cursor, table_name, column_name):
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = %s
          AND COLUMN_NAME = %s
        """,
        (table_name, column_name),
    )
    row = cursor.fetchone()
    return bool(row and row[0] > 0)


def _fetch_daily_count_map(cursor, table_name, timestamp_column, start_ts, end_ts):
    query = f"""
        SELECT DATE({timestamp_column}) AS activity_day, COUNT(*) AS record_count
        FROM {table_name}
        WHERE {timestamp_column} >= %s
          AND {timestamp_column} < %s
        GROUP BY DATE({timestamp_column})
    """
    cursor.execute(query, (start_ts, end_ts))
    rows = cursor.fetchall()
    daily_map = {}
    for row in rows:
        day = row[0]
        count = row[1]
        if day is not None:
            daily_map[day.isoformat()] = int(count or 0)
    return daily_map


def _build_zero_filled_daily_series(start_date, days, added_map, updated_map):
    series = []
    for offset in range(days):
        day = (start_date + timedelta(days=offset)).isoformat()
        series.append(
            {
                "date": day,
                "added": int(added_map.get(day, 0)),
                "updated": int(updated_map.get(day, 0)),
            }
        )
    return series


def _safe_parse_ddmmyyyy(value):
    try:
        return datetime.strptime(value, "%d%m%Y")
    except Exception:
        return None


def _extract_file_date_str(file_path, prefix):
    base = os.path.basename(file_path)
    date_str = base.replace(prefix, "").replace(".csv", "")
    return date_str


def _load_latest_csv_dataset(file_finder, prefix):
    latest_file = file_finder()
    if not latest_file:
        return None

    df = pd.read_csv(latest_file)
    file_date_str = _extract_file_date_str(latest_file, prefix)
    parsed_date = _safe_parse_ddmmyyyy(file_date_str)
    if parsed_date is None:
        parsed_date = datetime.fromtimestamp(os.path.getmtime(latest_file))
        file_date_str = parsed_date.strftime("%d%m%Y")

    source = {
        "type": "csv",
        "name": os.path.basename(latest_file),
        "detail": latest_file,
        "date": parsed_date,
        "date_str": file_date_str,
    }
    return df, source


def _load_latest_db_dataset(table_name, analysis_type):
    if mysql is None:
        return None

    db_cfg = load_db_config()
    conn = mysql.connector.connect(**db_cfg)
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"SELECT MAX(run_timestamp) FROM {table_name} WHERE analysis_type = %s",
            (analysis_type,),
        )
        latest_run = cursor.fetchone()[0]
        if latest_run is None:
            return None

        cursor.execute(
            f"SELECT data_json FROM {table_name} WHERE analysis_type = %s AND run_timestamp = %s",
            (analysis_type, latest_run),
        )
        rows = cursor.fetchall()
        decoded_rows = []
        for row in rows:
            try:
                payload = json.loads(row[0])
                if isinstance(payload, dict):
                    decoded_rows.append(payload)
                elif isinstance(payload, list):
                    decoded_rows.extend(payload)
            except Exception:
                continue

        if not decoded_rows:
            return None

        source = {
            "type": "db",
            "name": table_name,
            "detail": f"table={table_name}, analysis_type={analysis_type}",
            "date": latest_run,
            "date_str": latest_run.strftime("%d%m%Y"),
            "run_timestamp": latest_run.strftime("%Y-%m-%d %H:%M:%S"),
        }
        return pd.DataFrame(decoded_rows), source
    finally:
        cursor.close()
        conn.close()


def _normalize_etf_dataframe(df):
    numeric_cols = [
        "1_Week_Performance_%",
        "1_Month_Performance_%",
        "6_Month_Performance_%",
        "YTD_Performance_%",
        "AUM_Billions",
        "Risk_StdDev_%",
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def _json_safe_records(df):
    """Convert dataframe rows to JSON-safe records (NaN/Inf -> None)."""
    safe_df = df.replace([np.inf, -np.inf], np.nan)
    safe_df = safe_df.astype(object).where(pd.notna(safe_df), None)
    return safe_df.to_dict(orient='records')


def _print_source_selection(dataset_name, source):
    if source["type"] == "csv":
        print(
            f"[Data Source] {dataset_name}: CSV file='{source['name']}' "
            f"(date={source['date_str']})"
        )
    else:
        print(
            f"[Data Source] {dataset_name}: MySQL {source['detail']} "
            f"(run_timestamp={source['run_timestamp']})"
        )


def _public_source_metadata(source):
    if source["type"] == "csv":
        return {
            "type": "csv",
            "file": source.get("name"),
            "date": source.get("date_str"),
        }
    return {
        "type": "mysql",
        "table": source.get("name"),
        "analysis": source.get("detail"),
        "run_timestamp": source.get("run_timestamp"),
        "date": source.get("date_str"),
    }


def _select_latest_dataset(dataset_name, csv_data, db_data):
    if csv_data and db_data:
        csv_df, csv_source = csv_data
        db_df, db_source = db_data
        if csv_source["date"] > db_source["date"]:
            _print_source_selection(dataset_name, csv_source)
            return _normalize_etf_dataframe(csv_df), csv_source["date_str"], _public_source_metadata(csv_source)
        _print_source_selection(dataset_name, db_source)
        return _normalize_etf_dataframe(db_df), db_source["date_str"], _public_source_metadata(db_source)

    if csv_data:
        csv_df, csv_source = csv_data
        _print_source_selection(dataset_name, csv_source)
        return _normalize_etf_dataframe(csv_df), csv_source["date_str"], _public_source_metadata(csv_source)

    if db_data:
        db_df, db_source = db_data
        _print_source_selection(dataset_name, db_source)
        return _normalize_etf_dataframe(db_df), db_source["date_str"], _public_source_metadata(db_source)

    raise HTTPException(status_code=404, detail=f"No {dataset_name} data found in CSV or MySQL")

def get_latest_etf_performance_file():
    """Find the latest recent-etf-performance-{ddmmyyyy}.csv file"""
    pattern = os.path.join(OUTPUT_DIR, "recent-etf-performance-*.csv")
    files = glob.glob(pattern)
    
    if not files:
        return None
    
    # Sort by modification time to get the latest
    latest_file = max(files, key=os.path.getmtime)
    return latest_file


def get_latest_india_etf_performance_file():
    """Find the latest india_etf_performance_{ddmmyyyy}.csv file"""
    pattern = os.path.join(OUTPUT_DIR, "india_etf_performance_*.csv")
    files = glob.glob(pattern)

    if not files:
        return None

    latest_file = max(files, key=os.path.getmtime)
    return latest_file

def load_etf_data():
    """Load ETF performance data from latest CSV or DB based on freshness."""
    try:
        csv_data = _load_latest_csv_dataset(get_latest_etf_performance_file, "recent-etf-performance-")
    except Exception as exc:
        print(f"[Data Source] ETF performance CSV load error: {exc}")
        csv_data = None

    try:
        db_data = _load_latest_db_dataset(ETF_DB_TABLE, ETF_ANALYSIS_TYPE)
    except Exception as exc:
        print(f"[Data Source] ETF performance DB load error from table={ETF_DB_TABLE}: {exc}")
        db_data = None

    try:
        return _select_latest_dataset("ETF performance", csv_data, db_data)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error reading data: {str(e)}")


def load_india_etf_data():
    """Load India ETF performance data from latest CSV or DB based on freshness."""
    try:
        csv_data = _load_latest_csv_dataset(get_latest_india_etf_performance_file, "india_etf_performance_")
    except Exception as exc:
        print(f"[Data Source] India ETF CSV load error: {exc}")
        csv_data = None

    try:
        db_data = _load_latest_db_dataset(INDIA_ETF_DB_TABLE, INDIA_ETF_ANALYSIS_TYPE)
    except Exception as exc:
        print(f"[Data Source] India ETF DB load error from table={INDIA_ETF_DB_TABLE}: {exc}")
        db_data = None

    try:
        return _select_latest_dataset("India ETF performance", csv_data, db_data)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error reading data: {str(e)}")

@app.get("/")
def root():
    """Root endpoint with API information"""
    return {
        "message": "ETF Performance Service API",
        "endpoints": {
            "/api/etf-performance": "Get all ETF performance data in JSON format",
            "/api/etf-performance/group/{group}": "Get ETF performance data for a specific group",
            "/api/top-worst-performers": "Get top 10 and worst 10 performers for latest or specific date",
            "/api/commentary/{ticker}": "Get AI commentary for a specific ETF ticker",
            "/api/india-etf-performance": "Get all India ETF performance data in JSON format",
            "/api/india-etf-performance/group/{group}": "Get India ETF performance data for a specific group",
            "/api/db-activity/summary": "Row counts for every table in the database",
            "/api/db-activity/last-week": "Get added/updated DB record counts for etf_holdings_snapshots over the last 7 days",
            "/api/db-activity/last-week/all": "Last-7-day daily record counts for all tables with timestamp columns",
            "/dashboard": "Interactive HTML dashboard with graphs",
            "/indiadashboard": "Interactive HTML dashboard with graphs for India ETFs",
            "/health": "Health check endpoint"
        }
    }


@app.get("/api/db-activity/last-week")
def get_db_activity_last_week():
    """Get daily added/updated DB record counts for the last 7 days."""
    if mysql is None:
        raise HTTPException(status_code=503, detail="mysql.connector is not installed")

    end_date = datetime.now().date() + timedelta(days=1)
    start_date = end_date - timedelta(days=DB_ACTIVITY_DAYS)
    start_ts = datetime.combine(start_date, datetime.min.time())
    end_ts = datetime.combine(end_date, datetime.min.time())

    db_cfg = load_db_config()
    conn = mysql.connector.connect(**db_cfg)
    cursor = conn.cursor()
    try:
        if not _table_exists(cursor, HOLDINGS_SNAPSHOT_TABLE):
            series = _build_zero_filled_daily_series(
                start_date,
                DB_ACTIVITY_DAYS,
                added_map={},
                updated_map={},
            )
            return {
                "table": HOLDINGS_SNAPSHOT_TABLE,
                "window_days": DB_ACTIVITY_DAYS,
                "window_start": start_date.isoformat(),
                "window_end": (end_date - timedelta(days=1)).isoformat(),
                "updated_column": None,
                "updated_supported": False,
                "total_added": 0,
                "total_updated": 0,
                "daily": series,
                "note": f"Table '{HOLDINGS_SNAPSHOT_TABLE}' does not exist in the configured database.",
            }

        added_map = _fetch_daily_count_map(
            cursor,
            HOLDINGS_SNAPSHOT_TABLE,
            "created_at",
            start_ts,
            end_ts,
        )

        updated_column = "updated_at" if _column_exists(cursor, HOLDINGS_SNAPSHOT_TABLE, "updated_at") else None
        updated_map = {}
        if updated_column:
            updated_map = _fetch_daily_count_map(
                cursor,
                HOLDINGS_SNAPSHOT_TABLE,
                updated_column,
                start_ts,
                end_ts,
            )

        series = _build_zero_filled_daily_series(
            start_date,
            DB_ACTIVITY_DAYS,
            added_map=added_map,
            updated_map=updated_map,
        )

        return {
            "table": HOLDINGS_SNAPSHOT_TABLE,
            "window_days": DB_ACTIVITY_DAYS,
            "window_start": start_date.isoformat(),
            "window_end": (end_date - timedelta(days=1)).isoformat(),
            "updated_column": updated_column,
            "updated_supported": bool(updated_column),
            "total_added": sum(item["added"] for item in series),
            "total_updated": sum(item["updated"] for item in series),
            "daily": series,
        }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read DB activity: {exc}")
    finally:
        cursor.close()
        conn.close()

@app.get("/health")
def health_check():
    """Health check endpoint"""
    latest_file = get_latest_etf_performance_file()
    source = None
    try:
        _, _, source = load_etf_data()
    except Exception:
        source = None

    return {
        "status": "healthy",
        "latest_file": os.path.basename(latest_file) if latest_file else None,
        "data_source": source,
        "timestamp": datetime.now().isoformat()
    }


@app.get("/api/top-worst-performers")
def get_top_worst_performers(date: str = None):
    """Get top 10 and worst 10 performers for a specific date or latest analysis."""
    if mysql is None:
        raise HTTPException(status_code=503, detail="mysql.connector is not installed")
    
    db_cfg = load_db_config()
    conn = mysql.connector.connect(**db_cfg)
    cursor = conn.cursor(dictionary=True)
    
    try:
        # Get the analysis date
        if date:
            try:
                analysis_date = datetime.strptime(date, "%Y-%m-%d").date()
            except ValueError:
                raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD")
        else:
            # Get most recent analysis date
            cursor.execute("SELECT MAX(analysis_date) as latest_date FROM etf_top_worst_performers")
            result = cursor.fetchone()
            if not result or not result['latest_date']:
                raise HTTPException(status_code=404, detail="No top/worst performers data found")
            analysis_date = result['latest_date']
        
        # Fetch top performers
        cursor.execute("""
            SELECT * FROM etf_top_worst_performers
            WHERE analysis_date = %s AND performer_type = 'top'
            ORDER BY rank_position
        """, (analysis_date,))
        top_performers = cursor.fetchall()
        
        # Fetch worst performers
        cursor.execute("""
            SELECT * FROM etf_top_worst_performers
            WHERE analysis_date = %s AND performer_type = 'worst'
            ORDER BY rank_position
        """, (analysis_date,))
        worst_performers = cursor.fetchall()
        
        # Convert Decimal and datetime objects to JSON-safe types
        for performer_list in [top_performers, worst_performers]:
            for p in performer_list:
                for key, value in p.items():
                    if isinstance(value, datetime):
                        p[key] = value.isoformat()
                    elif hasattr(value, '__float__'):  # Decimal
                        p[key] = float(value) if value is not None else None
        
        return {
            "analysis_date": analysis_date.isoformat(),
            "top_performers": top_performers,
            "worst_performers": worst_performers
        }
        
    finally:
        cursor.close()
        conn.close()


@app.get("/api/commentary/{ticker}")
def get_etf_commentary(ticker: str):
    """Get AI commentary for a specific ETF."""
    if mysql is None:
        raise HTTPException(status_code=503, detail="mysql.connector is not installed")
    
    db_cfg = load_db_config()
    conn = mysql.connector.connect(**db_cfg)
    cursor = conn.cursor(dictionary=True)
    
    try:
        # Get most recent commentary for this ticker
        cursor.execute("""
            SELECT ticker, performer_type, commentary, fetch_date, fetch_timestamp, source
            FROM etf_ai_commentary
            WHERE ticker = %s
            ORDER BY fetch_date DESC
            LIMIT 1
        """, (ticker.upper(),))
        
        result = cursor.fetchone()
        
        if not result:
            raise HTTPException(status_code=404, detail=f"No commentary found for {ticker}")
        
        # Convert datetime objects to ISO format
        if result['fetch_date']:
            result['fetch_date'] = result['fetch_date'].isoformat()
        if result['fetch_timestamp']:
            result['fetch_timestamp'] = result['fetch_timestamp'].isoformat()
        
        return result
        
    finally:
        cursor.close()
        conn.close()


@app.get("/api/etf-performance")
def get_etf_performance():
    """Get all ETF performance data in JSON format"""
    df, file_date, source = load_etf_data()
    
    # Convert DataFrame to JSON-friendly format
    data = _json_safe_records(df)
    
    return {
        "data_date": file_date,
        "data_source": source,
        "total_etfs": len(data),
        "groups": df['Group'].unique().tolist(),
        "etfs": data
    }

@app.get("/api/etf-performance/group/{group}")
def get_etf_performance_by_group(group: str):
    """Get ETF performance data for a specific group"""
    df, file_date, source = load_etf_data()
    
    # Filter by group (case-insensitive)
    group_data = df[df['Group'].str.lower() == group.lower()]
    
    if group_data.empty:
        raise HTTPException(
            status_code=404, 
            detail=f"Group '{group}' not found. Available groups: {df['Group'].unique().tolist()}"
        )
    
    data = _json_safe_records(group_data)
    
    return {
        "data_date": file_date,
        "data_source": source,
        "group": group,
        "total_etfs": len(data),
        "etfs": data
    }

@app.get("/api/etf-performance/top/{n}")
def get_top_performers(n: int = 10):
    """Get top N performers by 1-week performance"""
    df, file_date, source = load_etf_data()
    
    # Sort by 1-week performance and get top N
    top_etfs = df.nlargest(n, '1_Week_Performance_%')
    data = _json_safe_records(top_etfs)
    
    return {
        "data_date": file_date,
        "data_source": source,
        "top_n": n,
        "etfs": data
    }


@app.get("/api/india-etf-performance")
def get_india_etf_performance():
    """Get all India ETF performance data in JSON format"""
    df, file_date, source = load_india_etf_data()

    data = _json_safe_records(df)

    return {
        "data_date": file_date,
        "data_source": source,
        "total_etfs": len(data),
        "groups": df['Group'].unique().tolist(),
        "etfs": data
    }


@app.get("/api/india-etf-performance/group/{group}")
def get_india_etf_performance_by_group(group: str):
    """Get India ETF performance data for a specific group"""
    df, file_date, source = load_india_etf_data()

    group_data = df[df['Group'].str.lower() == group.lower()]

    if group_data.empty:
        raise HTTPException(
            status_code=404,
            detail=f"Group '{group}' not found. Available groups: {df['Group'].unique().tolist()}"
        )

    data = _json_safe_records(group_data)

    return {
        "data_date": file_date,
        "data_source": source,
        "group": group,
        "total_etfs": len(data),
        "etfs": data
    }


@app.get("/api/india-etf-performance/top/{n}")
def get_india_top_performers(n: int = 10):
    """Get top N India ETF performers by 1-week performance"""
    df, file_date, source = load_india_etf_data()

    top_etfs = df.nlargest(n, '1_Week_Performance_%')
    data = _json_safe_records(top_etfs)

    return {
        "data_date": file_date,
        "data_source": source,
        "top_n": n,
        "etfs": data
    }

def _clean_ticker_for_yf(ticker: str) -> str:
    """Strip exchange suffixes (e.g. ' US', ' CN') from Bloomberg-style tickers."""
    ticker = ticker.strip()
    for suffix in (' US', ' CN', ' LN', ' GY', ' JP', ' HK', ' AU'):
        if ticker.upper().endswith(suffix):
            return ticker[: len(ticker) - len(suffix)].strip()
    return ticker


def _fetch_prices_for_changes(holdings_changes: dict) -> dict:
    """
    For every (ticker, date) in holdings_changes, fetch two prices via yfinance:
      - closing price on the change date (or nearest prior trading day)
      - closing price on the previous business day before that
    Returns: {(display_ticker, date_str): (price_on_date, price_prev_bday)}
    All prices are floats or None when unavailable.
    """
    import yfinance as yf

    # Collect unique (display_ticker, date_str) pairs
    ticker_date_pairs = [
        (change['Ticker'], change['Date'])
        for changes in holdings_changes.values()
        for change in changes
    ]
    if not ticker_date_pairs:
        return {}

    # Map display ticker → yfinance ticker
    unique_display = list({t for t, _ in ticker_date_pairs})
    yf_map = {t: _clean_ticker_for_yf(t) for t in unique_display}
    unique_yf = list(set(yf_map.values()))

    all_dates = [datetime.strptime(d, '%Y-%m-%d') for _, d in ticker_date_pairs]
    start = (min(all_dates) - timedelta(days=10)).strftime('%Y-%m-%d')
    end = (max(all_dates) + timedelta(days=2)).strftime('%Y-%m-%d')

    try:
        raw = yf.download(unique_yf, start=start, end=end,
                          auto_adjust=True, progress=False, threads=True)
        # raw['Close'] is a DataFrame (multi-ticker) or Series (single ticker)
        close_block = raw['Close']
        if isinstance(close_block, pd.Series):
            close_data = {unique_yf[0]: close_block}
        else:
            close_data = {col: close_block[col] for col in close_block.columns}
    except Exception:
        return {}

    price_lookup: dict = {}
    for display_ticker, date_str in ticker_date_pairs:
        yf_t = yf_map[display_ticker]
        series = close_data.get(yf_t)
        if series is None:
            price_lookup[(display_ticker, date_str)] = (None, None)
            continue
        series = series.dropna()
        target = pd.Timestamp(date_str)
        on_or_before = series.index[series.index <= target]
        if on_or_before.empty:
            price_lookup[(display_ticker, date_str)] = (None, None)
            continue
        price_on_date = float(series[on_or_before[-1]])
        prev_dates = series.index[series.index < on_or_before[-1]]
        price_prev = float(series[prev_dates[-1]]) if not prev_dates.empty else None
        price_lookup[(display_ticker, date_str)] = (price_on_date, price_prev)

    return price_lookup


def _build_holdings_changes_html(holdings_changes: dict, price_lookup: dict | None = None) -> str:
    """Build an HTML section with one change table per ETF."""
    etf_colors = {
        'BUZZ': '#8e44ad',
        'GRNY': '#27ae60',
        'HDGE': '#c0392b',
        'MMTM': '#2980b9',
        'MTUM': '#e67e22',
    }
    blocks = []
    for etf_name, changes in holdings_changes.items():
        color = etf_colors.get(etf_name, '#667eea')
        if not changes:
            blocks.append(
                f'<div class="etf-changes-block">'
                f'<h4 style="background:{color};">{etf_name}</h4>'
                f'<p class="no-changes">No holdings changes detected in the last 3 months.</p>'
                f'</div>'
            )
            continue
        df_changes = pd.DataFrame(changes)
        # Sort by Date desc, then by Change (Added first), then Ticker
        df_changes['_sort_change'] = df_changes['Change'].map({'Added': 0, 'Removed': 1})
        df_changes = df_changes.sort_values(['Date', '_sort_change', 'Ticker'], ascending=[False, True, True])
        df_changes = df_changes.drop(columns=['_sort_change'])
        # Build table rows and track success count
        rows_html = []
        success_count = 0
        total_with_prices = 0
        for _, row in df_changes.iterrows():
            badge = (
                '<span class="badge-added">Added</span>'
                if row['Change'] == 'Added'
                else '<span class="badge-removed">Removed</span>'
            )
            # Price columns
            if price_lookup is not None:
                p_date, p_prev = price_lookup.get((row['Ticker'], row['Date']), (None, None))
                price_date_str = f'${p_date:,.2f}' if p_date is not None else 'N/A'
                price_prev_str = f'${p_prev:,.2f}' if p_prev is not None else 'N/A'
                # Colour-code prev close vs change-day close
                if p_date is not None and p_prev is not None:
                    if p_date > p_prev:
                        price_prev_str = f'<span style="color:#2ecc71;">{price_prev_str}</span>'
                    elif p_date < p_prev:
                        price_prev_str = f'<span style="color:#e74c3c;">{price_prev_str}</span>'
                price_cells = f'<td>{price_date_str}</td><td>{price_prev_str}</td>'
                # Result column: success logic
                result_cell = ''
                if p_date is not None and p_prev is not None:
                    total_with_prices += 1
                    is_success = (
                        (row['Change'] == 'Added' and p_prev > p_date) or
                        (row['Change'] == 'Removed' and p_prev < p_date)
                    )
                    if is_success:
                        success_count += 1
                        result_cell = '<td><span style="background:#2ecc71;color:white;padding:2px 8px;border-radius:4px;font-weight:bold;">Success</span></td>'
                    else:
                        result_cell = '<td></td>'
                else:
                    result_cell = '<td></td>'
            else:
                price_cells = '<td>N/A</td><td>N/A</td>'
                result_cell = '<td></td>'
                total_with_prices = 0
            rows_html.append(
                f'<tr><td>{row["Date"]}</td><td><strong>{row["Ticker"]}</strong></td>'
                f'<td>{badge}</td>{price_cells}{result_cell}</tr>'
            )
        success_pct = (success_count / total_with_prices * 100) if total_with_prices > 0 else 0
        success_label = f'&nbsp;&nbsp;<span style="font-size:0.85em;background:rgba(255,255,255,0.25);padding:2px 10px;border-radius:4px;">Success: {success_pct:.0f}% ({success_count}/{total_with_prices})</span>'
        table_html = (
            '<table class="table table-sm table-bordered" style="max-width:900px;">'
            '<thead class="table-light"><tr>'
            '<th>Date</th><th>Ticker</th><th>Change</th>'
            '<th>Close (Change Date)</th><th>Prev Day Close</th><th>Result</th>'
            '</tr></thead>'
            '<tbody>' + ''.join(rows_html) + '</tbody>'
            '</table>'
        )
        blocks.append(
            f'<div class="etf-changes-block">'
            f'<h4 style="background:{color};">{etf_name} &mdash; {len(changes)} change(s){success_label}</h4>'
            f'{table_html}'
            f'</div>'
        )
    return '\n'.join(blocks)


def get_holdings_changes_for_etfs(months_back=2):
    """Compute holdings changes for BUZZ, GRNY, HDGE, MMTM, MTUM within the last N months."""
    cutoff_date = datetime.now() - timedelta(days=months_back * 30)

    def compute_changes(dated_files, ticker_extractor):
        all_changes = []
        prev_tickers = None
        for date, fpath in dated_files:
            try:
                tickers = ticker_extractor(fpath)
            except Exception:
                continue
            if prev_tickers is not None:
                added = sorted(tickers - prev_tickers)
                removed = sorted(prev_tickers - tickers)
                for t in added:
                    all_changes.append({'Date': date.strftime('%Y-%m-%d'), 'Ticker': t, 'Change': 'Added'})
                for t in removed:
                    all_changes.append({'Date': date.strftime('%Y-%m-%d'), 'Ticker': t, 'Change': 'Removed'})
            prev_tickers = tickers
        return all_changes

    def get_buzz_tickers(fpath):
        df = pd.read_csv(fpath, skip_blank_lines=True, dtype=str, header=None)
        # Find the header row that contains 'Ticker'
        header_row = None
        for i, row in df.iterrows():
            vals = [str(v).strip().lower() for v in row.values]
            if 'ticker' in vals:
                header_row = i
                break
        if header_row is not None:
            df = pd.read_csv(fpath, skiprows=header_row, dtype=str)
        ticker_col = next((c for c in df.columns if str(c).strip().lower() == 'ticker'), None)
        if ticker_col is None:
            return set()
        tickers = df[ticker_col].dropna().astype(str).str.strip()
        tickers = tickers[tickers.str.len() > 0]
        tickers = tickers[~tickers.str.contains(r'CASH|--|Ticker|Number', na=False, regex=True)]
        return set(tickers)

    def get_grny_tickers(fpath):
        df = pd.read_csv(fpath, dtype=str)
        tickers = df['Ticker'].dropna().astype(str).str.strip()
        tickers = tickers[(tickers.str.len() > 0) & ~tickers.str.contains(r'CASH|--', na=False, regex=True)]
        return set(tickers)

    def get_hdge_tickers(fpath):
        df = pd.read_csv(fpath, dtype=str)
        tickers = df['Stock Ticker'].dropna().astype(str).str.strip()
        tickers = tickers[(tickers.str.len() > 0) & ~tickers.str.contains(r'CASH|--', na=False, regex=True)]
        return set(tickers)

    def get_mmtm_tickers(fpath):
        # MMTM CSV has 4 header/metadata rows; actual column names are on file line 4
        df = pd.read_csv(fpath, skiprows=4, dtype=str)
        ticker_col = next(
            (c for c in df.columns if str(c).strip().lower() in ('ticker', 'symbol')), None
        )
        if ticker_col is None:
            return set()
        tickers = df[ticker_col].dropna().astype(str).str.strip()
        tickers = tickers[(tickers.str.len() > 0) & ~tickers.str.upper().str.contains(r'CASH|--|SECTOR|NAN', na=False, regex=True)]
        return set(tickers)

    def get_mtum_tickers(fpath):
        df = pd.read_csv(fpath, dtype=str)
        ticker_col = df.columns[0]
        tickers = df[ticker_col].dropna().astype(str).str.strip()
        tickers = tickers[(tickers.str.len() > 0) & ~tickers.str.contains(r'CASH|--|Ticker', na=False, regex=True)]
        return set(tickers)

    etf_configs = [
        ('BUZZ', 'BUZZ_asof_*.csv', r'BUZZ_asof_(\d{8})\.csv', get_buzz_tickers),
        ('GRNY', 'GRNY_holdings_*.csv', r'GRNY_holdings_(\d{8})\.csv', get_grny_tickers),
        ('HDGE', 'HDGE_holdings_*.csv', r'HDGE_holdings_(\d{8})\.csv', get_hdge_tickers),
        ('MMTM', 'MMTM_holdings_*.csv', r'MMTM_holdings_(\d{8})\.csv', get_mmtm_tickers),
        ('MTUM', 'MTUM_holdings_*_cleaned.csv', r'MTUM_holdings_(\d{8})_cleaned\.csv', get_mtum_tickers),
    ]

    result = {}
    for etf_name, glob_pat, date_pat, ticker_extractor in etf_configs:
        files = glob.glob(os.path.join(OUTPUT_DIR, glob_pat))
        dated_files = []
        for f in files:
            m = re.search(date_pat, os.path.basename(f))
            if m:
                try:
                    d = datetime.strptime(m.group(1), "%Y%m%d")
                    if d >= cutoff_date:
                        dated_files.append((d, f))
                except ValueError:
                    pass
        dated_files.sort()
        result[etf_name] = compute_changes(dated_files, ticker_extractor)

    return result


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard():
    """Interactive HTML dashboard with graphs by group"""
    try:
        df, file_date, _ = load_etf_data()
    except HTTPException as e:
        return f"<html><body><h1>Error: {e.detail}</h1></body></html>"
    
    # Parse date for display
    try:
        date_obj = datetime.strptime(file_date, "%d%m%Y")
        display_date = date_obj.strftime("%B %d, %Y")
    except:
        display_date = file_date
    
    # Get unique groups
    groups = df['Group'].unique()
    
    # Create individual graphs for each group
    graphs_html = []
    
    for group in groups:
        group_data = df[df['Group'] == group].copy()
        
        # Sort by 1-week performance
        group_data = group_data.sort_values('1_Week_Performance_%', ascending=True)
        
        # Take top 15 and bottom 10 if more than 25 ETFs
        if len(group_data) > 25:
            top_15 = group_data.tail(15)
            bottom_10 = group_data.head(10)
            group_data = pd.concat([bottom_10, top_15])
        
        # Prepare customdata with ETF_Name and AUM
        # Handle missing AUM values
        aum_display = group_data['AUM'].fillna('N/A')
        customdata = np.column_stack((group_data['ETF_Name'], aum_display))
        
        # Create horizontal bar chart for performance comparison
        fig = make_subplots(
            rows=2, cols=2,
            subplot_titles=(
                f'{group} - 1 Week Performance',
                f'{group} - 1 Month Performance',
                f'{group} - 6 Month Performance',
                f'{group} - YTD Performance'
            ),
            specs=[[{"type": "bar"}, {"type": "bar"}],
                   [{"type": "bar"}, {"type": "bar"}]]
        )
        
        # 1-Week Performance
        fig.add_trace(
            go.Bar(
                y=group_data['ETF_Ticker'],
                x=group_data['1_Week_Performance_%'],
                orientation='h',
                name='1 Week',
                marker=dict(color=group_data['1_Week_Performance_%'], 
                           colorscale='RdYlGn',
                           showscale=False),
                text=group_data['1_Week_Performance_%'].round(2),
                textposition='outside',
                customdata=customdata,
                hovertemplate='<b>%{y}</b><br>%{customdata[0]}<br>AUM: %{customdata[1]}<br>Performance: %{x:.2f}%<extra></extra>'
            ),
            row=1, col=1
        )
        
        # 1-Month Performance
        fig.add_trace(
            go.Bar(
                y=group_data['ETF_Ticker'],
                x=group_data['1_Month_Performance_%'],
                orientation='h',
                name='1 Month',
                marker=dict(color=group_data['1_Month_Performance_%'],
                           colorscale='RdYlGn',
                           showscale=False),
                text=group_data['1_Month_Performance_%'].round(2),
                textposition='outside',
                customdata=customdata,
                hovertemplate='<b>%{y}</b><br>%{customdata[0]}<br>AUM: %{customdata[1]}<br>Performance: %{x:.2f}%<extra></extra>'
            ),
            row=1, col=2
        )
        
        # 6-Month Performance
        fig.add_trace(
            go.Bar(
                y=group_data['ETF_Ticker'],
                x=group_data['6_Month_Performance_%'],
                orientation='h',
                name='6 Month',
                marker=dict(color=group_data['6_Month_Performance_%'],
                           colorscale='RdYlGn',
                           showscale=False),
                text=group_data['6_Month_Performance_%'].round(2),
                textposition='outside',
                customdata=customdata,
                hovertemplate='<b>%{y}</b><br>%{customdata[0]}<br>AUM: %{customdata[1]}<br>Performance: %{x:.2f}%<extra></extra>'
            ),
            row=2, col=1
        )
        
        # YTD Performance
        fig.add_trace(
            go.Bar(
                y=group_data['ETF_Ticker'],
                x=group_data['YTD_Performance_%'],
                orientation='h',
                name='YTD',
                marker=dict(color=group_data['YTD_Performance_%'],
                           colorscale='RdYlGn',
                           showscale=False),
                text=group_data['YTD_Performance_%'].round(2),
                textposition='outside',
                customdata=customdata,
                hovertemplate='<b>%{y}</b><br>%{customdata[0]}<br>AUM: %{customdata[1]}<br>Performance: %{x:.2f}%<extra></extra>'
            ),
            row=2, col=2
        )
        
        # Update layout
        fig.update_xaxes(title_text="Performance (%)", row=1, col=1)
        fig.update_xaxes(title_text="Performance (%)", row=1, col=2)
        fig.update_xaxes(title_text="Performance (%)", row=2, col=1)
        fig.update_xaxes(title_text="Performance (%)", row=2, col=2)
        
        fig.update_layout(
            height=800,
            showlegend=False,
            title_text=f"{group} ETFs Performance Analysis",
            title_x=0.5,
            title_font_size=20
        )
        
        graphs_html.append(fig.to_html(full_html=False, include_plotlyjs='cdn'))
        
        # Add trend distribution pie chart
        trend_fig = go.Figure()
        
        trend_counts = group_data['Trend_SMA'].value_counts()
        
        trend_fig.add_trace(go.Pie(
            labels=trend_counts.index,
            values=trend_counts.values,
            hole=0.3,
            marker=dict(colors=['#2ecc71', '#e74c3c', '#95a5a6', '#34495e'])
        ))
        
        trend_fig.update_layout(
            title_text=f"{group} ETFs - Trend Distribution (SMA Method)",
            title_x=0.5,
            height=400
        )
        
        graphs_html.append(trend_fig.to_html(full_html=False, include_plotlyjs='cdn'))
        
        # Add AUM comparison chart
        # Filter out ETFs with no AUM data and sort by AUM
        group_data_with_aum = group_data[group_data['AUM_Billions'].notna()].copy()
        
        if len(group_data_with_aum) > 0:
            group_data_with_aum = group_data_with_aum.sort_values('AUM_Billions', ascending=True)
            
            # Take top 20 if more than 20 ETFs
            if len(group_data_with_aum) > 20:
                group_data_with_aum = group_data_with_aum.tail(20)
            
            aum_fig = go.Figure()
            
            # Prepare customdata for hover
            aum_customdata = np.column_stack((
                group_data_with_aum['ETF_Name'],
                group_data_with_aum['AUM']
            ))
            
            aum_fig.add_trace(go.Bar(
                y=group_data_with_aum['ETF_Ticker'],
                x=group_data_with_aum['AUM_Billions'],
                orientation='h',
                marker=dict(
                    color=group_data_with_aum['AUM_Billions'],
                    colorscale='Blues',
                    showscale=True,
                    colorbar=dict(title="AUM (Billions)")
                ),
                text=group_data_with_aum['AUM'],
                textposition='outside',
                customdata=aum_customdata,
                hovertemplate='<b>%{y}</b><br>%{customdata[0]}<br>AUM: %{customdata[1]}<extra></extra>'
            ))
            
            aum_fig.update_layout(
                title_text=f"{group} ETFs - Assets Under Management (AUM)",
                title_x=0.5,
                xaxis_title="AUM (Billions USD)",
                height=max(400, len(group_data_with_aum) * 25),
                showlegend=False
            )
            
            graphs_html.append(aum_fig.to_html(full_html=False, include_plotlyjs='cdn'))
    
    # Summary statistics
    total_etfs = len(df)
    avg_1week = df['1_Week_Performance_%'].mean()
    avg_1month = df['1_Month_Performance_%'].mean()
    avg_ytd = df['YTD_Performance_%'].mean()
    
    # Top 10 and worst 10 performers
    top_10 = df.nlargest(10, '1_Week_Performance_%')[['ETF_Ticker', 'ETF_Name', 'Group', 'AUM', '1_Week_Performance_%', '1_Month_Performance_%']]
    worst_10 = df.nsmallest(10, '1_Week_Performance_%')[['ETF_Ticker', 'ETF_Name', 'Group', 'AUM', '1_Week_Performance_%', '1_Month_Performance_%']]
    
    # Create top performers table HTML with commentary link
    top_performers_rows = []
    for idx, row in top_10.iterrows():
        ticker = row['ETF_Ticker']
        top_performers_rows.append(f"""
        <tr>
            <td><a href="#" onclick="showCommentary('{ticker}'); return false;" class="ticker-link">{ticker}</a></td>
            <td>{row['ETF_Name']}</td>
            <td>{row['Group']}</td>
            <td>{row['AUM'] if pd.notna(row['AUM']) else 'N/A'}</td>
            <td style="color: green; font-weight: bold;">{row['1_Week_Performance_%']:.2f}%</td>
            <td>{row['1_Month_Performance_%']:.2f}%</td>
        </tr>
        """)
    
    top_performers_html = f"""
    <table class="table table-striped">
        <thead>
            <tr>
                <th>Ticker</th>
                <th>Name</th>
                <th>Group</th>
                <th>AUM</th>
                <th>1-Week %</th>
                <th>1-Month %</th>
            </tr>
        </thead>
        <tbody>
            {''.join(top_performers_rows)}
        </tbody>
    </table>
    """
    
    # Create worst performers table HTML with commentary link
    worst_performers_rows = []
    for idx, row in worst_10.iterrows():
        ticker = row['ETF_Ticker']
        worst_performers_rows.append(f"""
        <tr>
            <td><a href="#" onclick="showCommentary('{ticker}'); return false;" class="ticker-link">{ticker}</a></td>
            <td>{row['ETF_Name']}</td>
            <td>{row['Group']}</td>
            <td>{row['AUM'] if pd.notna(row['AUM']) else 'N/A'}</td>
            <td style="color: red; font-weight: bold;">{row['1_Week_Performance_%']:.2f}%</td>
            <td>{row['1_Month_Performance_%']:.2f}%</td>
        </tr>
        """)
    
    worst_performers_html = f"""
    <table class="table table-striped">
        <thead>
            <tr>
                <th>Ticker</th>
                <th>Name</th>
                <th>Group</th>
                <th>AUM</th>
                <th>1-Week %</th>
                <th>1-Month %</th>
            </tr>
        </thead>
        <tbody>
            {''.join(worst_performers_rows)}
        </tbody>
    </table>
    """
    
    # Combine all graphs
    all_graphs = '\n'.join(graphs_html)

    # Holdings changes for last 2 months (with per-row close prices)
    holdings_changes = get_holdings_changes_for_etfs(months_back=3)
    price_lookup = _fetch_prices_for_changes(holdings_changes)
    holdings_changes_html = _build_holdings_changes_html(holdings_changes, price_lookup)

    html_content = f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>ETF Performance Dashboard</title>
        <link href="https://cdn.jsdelivr.net/npm/bootstrap@5.1.3/dist/css/bootstrap.min.css" rel="stylesheet">
        <style>
            body {{
                font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
                background-color: #f5f5f5;
                padding: 20px;
            }}
            .header {{
                background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
                color: white;
                padding: 30px;
                border-radius: 10px;
                margin-bottom: 30px;
                box-shadow: 0 4px 6px rgba(0,0,0,0.1);
            }}
            .stats-card {{
                background: white;
                padding: 20px;
                border-radius: 10px;
                box-shadow: 0 2px 4px rgba(0,0,0,0.1);
                margin-bottom: 20px;
            }}
            .stat-value {{
                font-size: 2em;
                font-weight: bold;
                color: #667eea;
            }}
            .stat-label {{
                color: #666;
                font-size: 0.9em;
            }}
            .graph-container {{
                background: white;
                padding: 20px;
                border-radius: 10px;
                box-shadow: 0 2px 4px rgba(0,0,0,0.1);
                margin-bottom: 30px;
            }}
            .table {{
                background: white;
            }}
            .table th {{
                text-align: left;
            }}
            h2 {{
                color: #333;
                margin-top: 30px;
                margin-bottom: 20px;
            }}
            .holdings-section {{
                background: white;
                padding: 20px;
                border-radius: 10px;
                box-shadow: 0 2px 4px rgba(0,0,0,0.1);
                margin-bottom: 30px;
            }}
            .etf-changes-block {{
                margin-bottom: 30px;
            }}
            .etf-changes-block h4 {{
                font-size: 1.1em;
                margin-bottom: 10px;
                padding: 8px 14px;
                border-radius: 6px;
                color: white;
                background: #667eea;
                display: inline-block;
            }}
            .badge-added {{
                background-color: #2ecc71;
                color: white;
                padding: 2px 8px;
                border-radius: 4px;
                font-size: 0.85em;
            }}
            .badge-removed {{
                background-color: #e74c3c;
                color: white;
                padding: 2px 8px;
                border-radius: 4px;
                font-size: 0.85em;
            }}
            .no-changes {{
                color: #888;
                font-style: italic;
            }}
            .ticker-link {{
                color: #667eea;
                text-decoration: none;
                font-weight: bold;
                cursor: pointer;
            }}
            .ticker-link:hover {{
                text-decoration: underline;
            }}
            .modal {{
                display: none;
                position: fixed;
                z-index: 1000;
                left: 0;
                top: 0;
                width: 100%;
                height: 100%;
                overflow: auto;
                background-color: rgba(0,0,0,0.4);
            }}
            .modal-content {{
                background-color: #fefefe;
                margin: 10% auto;
                padding: 30px;
                border: 1px solid #888;
                border-radius: 10px;
                width: 60%;
                max-width: 600px;
                box-shadow: 0 4px 8px rgba(0,0,0,0.2);
            }}
            .close {{
                color: #aaa;
                float: right;
                font-size: 28px;
                font-weight: bold;
                cursor: pointer;
            }}
            .close:hover,
            .close:focus {{
                color: #000;
            }}
            .commentary-text {{
                margin-top: 20px;
                line-height: 1.6;
                color: #333;
            }}
            .loading {{
                text-align: center;
                color: #667eea;
                font-style: italic;
            }}
        </style>
        <script>
            function showCommentary(ticker) {{
                var modal = document.getElementById('commentaryModal');
                var modalTitle = document.getElementById('commentaryTitle');
                var modalContent = document.getElementById('commentaryContent');
                
                modal.style.display = 'block';
                modalTitle.textContent = ticker + ' - AI Analysis';
                modalContent.innerHTML = '<p class=\"loading\">Loading commentary...</p>';
                
                fetch('/api/commentary/' + ticker)
                    .then(response => {{
                        if (!response.ok) {{
                            throw new Error('Commentary not available');
                        }}
                        return response.json();
                    }})
                    .then(data => {{
                        var performerBadge = data.performer_type === 'top' 
                            ? '<span style=\"background: #2ecc71; color: white; padding: 4px 8px; border-radius: 4px; font-size: 0.9em;\">Top Performer</span>'
                            : '<span style=\"background: #e74c3c; color: white; padding: 4px 8px; border-radius: 4px; font-size: 0.9em;\">Worst Performer</span>';
                        
                        var dateInfo = '<p style=\"color: #888; font-size: 0.9em; margin-top: 10px;\">Analysis Date: ' + data.fetch_date + '</p>';
                        
                        modalContent.innerHTML = performerBadge + '<div class=\"commentary-text\">' + data.commentary + '</div>' + dateInfo;
                    }})
                    .catch(error => {{
                        modalContent.innerHTML = '<p style=\"color: #e74c3c;\">Commentary not available for this ETF.</p>';
                    }});
            }}
            
            function closeModal() {{
                document.getElementById('commentaryModal').style.display = 'none';
            }}
            
            window.onclick = function(event) {{
                var modal = document.getElementById('commentaryModal');
                if (event.target == modal) {{
                    modal.style.display = 'none';
                }}
            }}
        </script>
    </head>
    <body>
        <div class="container-fluid">
            <div class="header">
                <h1>🚀 ETF Performance Dashboard</h1>
                <p class="mb-0">Data as of: <strong>{display_date}</strong></p>
                <p class="mb-0">Total ETFs Analyzed: <strong>{total_etfs}</strong></p>
            </div>
            
            <div class="row">
                <div class="col-md-3">
                    <div class="stats-card">
                        <div class="stat-label">Average 1-Week Performance</div>
                        <div class="stat-value">{avg_1week:.2f}%</div>
                    </div>
                </div>
                <div class="col-md-3">
                    <div class="stats-card">
                        <div class="stat-label">Average 1-Month Performance</div>
                        <div class="stat-value">{avg_1month:.2f}%</div>
                    </div>
                </div>
                <div class="col-md-3">
                    <div class="stats-card">
                        <div class="stat-label">Average YTD Performance</div>
                        <div class="stat-value">{avg_ytd:.2f}%</div>
                    </div>
                </div>
                <div class="col-md-3">
                    <div class="stats-card">
                        <div class="stat-label">Groups Analyzed</div>
                        <div class="stat-value">{len(groups)}</div>
                    </div>
                </div>
            </div>
            
            <div class="graph-container">
                <h2>📊 Top 10 Performers (1-Week)</h2>
                {top_performers_html}
            </div>
            
            <div class="graph-container">
                <h2>📉 Worst 10 Performers (1-Week)</h2>
                {worst_performers_html}
            </div>
            
            <h2>📈 Performance by Group</h2>
            
            {all_graphs}

            <h2>🔄 ETF Holdings Changes (Last 3 Months)</h2>
            <div class="holdings-section">
                {holdings_changes_html}
            </div>
            
            <div class="footer text-center mt-5 mb-3">
                <p class="text-muted">
                    <a href="/api/etf-performance" class="btn btn-primary me-2">View JSON API</a>
                    <a href="/docs" class="btn btn-secondary">API Documentation</a>
                </p>
                <p class="text-muted small">ETF Performance Service v1.0.0</p>
            </div>
        </div>
        
        <!-- Commentary Modal -->
        <div id="commentaryModal" class="modal">
            <div class="modal-content">
                <span class="close" onclick="closeModal()">&times;</span>
                <h3 id="commentaryTitle">ETF Commentary</h3>
                <div id="commentaryContent"></div>
            </div>
        </div>
    </body>
    </html>
    """
    
    return html_content


@app.get("/indiadashboard", response_class=HTMLResponse)
def india_dashboard():
    """Interactive HTML dashboard for India ETF data"""
    try:
        df, file_date, _ = load_india_etf_data()
    except HTTPException as e:
        return f"<html><body><h1>Error: {e.detail}</h1></body></html>"

    # Parse date for display
    try:
        date_obj = datetime.strptime(file_date, "%d%m%Y")
        display_date = date_obj.strftime("%B %d, %Y")
    except Exception:
        display_date = file_date

    # Get unique groups
    groups = df['Group'].unique()

    # Create individual graphs for each group
    graphs_html = []

    for group in groups:
        group_data = df[df['Group'] == group].copy()

        # Sort by 1-week performance
        group_data = group_data.sort_values('1_Week_Performance_%', ascending=True)

        # Take top 15 and bottom 10 if more than 25 ETFs
        if len(group_data) > 25:
            top_15 = group_data.tail(15)
            bottom_10 = group_data.head(10)
            group_data = pd.concat([bottom_10, top_15])

        # Prepare customdata with ETF_Name (AUM not present in India file)
        customdata = np.column_stack((group_data['ETF_Name'],))

        # Create horizontal bar chart for performance comparison
        fig = make_subplots(
            rows=2, cols=2,
            subplot_titles=(
                f'{group} - 1 Week Performance',
                f'{group} - 1 Month Performance',
                f'{group} - 6 Month Performance',
                f'{group} - YTD Performance'
            ),
            specs=[[{"type": "bar"}, {"type": "bar"}],
                   [{"type": "bar"}, {"type": "bar"}]]
        )

        # 1-Week Performance
        fig.add_trace(
            go.Bar(
                y=group_data['ETF_Ticker'],
                x=group_data['1_Week_Performance_%'],
                orientation='h',
                name='1 Week',
                marker=dict(color=group_data['1_Week_Performance_%'],
                           colorscale='RdYlGn',
                           showscale=False),
                text=group_data['1_Week_Performance_%'].round(2),
                textposition='outside',
                customdata=customdata,
                hovertemplate='<b>%{y}</b><br>%{customdata[0]}<br>Performance: %{x:.2f}%<extra></extra>'
            ),
            row=1, col=1
        )

        # 1-Month Performance
        fig.add_trace(
            go.Bar(
                y=group_data['ETF_Ticker'],
                x=group_data['1_Month_Performance_%'],
                orientation='h',
                name='1 Month',
                marker=dict(color=group_data['1_Month_Performance_%'],
                           colorscale='RdYlGn',
                           showscale=False),
                text=group_data['1_Month_Performance_%'].round(2),
                textposition='outside',
                customdata=customdata,
                hovertemplate='<b>%{y}</b><br>%{customdata[0]}<br>Performance: %{x:.2f}%<extra></extra>'
            ),
            row=1, col=2
        )

        # 6-Month Performance
        fig.add_trace(
            go.Bar(
                y=group_data['ETF_Ticker'],
                x=group_data['6_Month_Performance_%'],
                orientation='h',
                name='6 Month',
                marker=dict(color=group_data['6_Month_Performance_%'],
                           colorscale='RdYlGn',
                           showscale=False),
                text=group_data['6_Month_Performance_%'].round(2),
                textposition='outside',
                customdata=customdata,
                hovertemplate='<b>%{y}</b><br>%{customdata[0]}<br>Performance: %{x:.2f}%<extra></extra>'
            ),
            row=2, col=1
        )

        # YTD Performance
        fig.add_trace(
            go.Bar(
                y=group_data['ETF_Ticker'],
                x=group_data['YTD_Performance_%'],
                orientation='h',
                name='YTD',
                marker=dict(color=group_data['YTD_Performance_%'],
                           colorscale='RdYlGn',
                           showscale=False),
                text=group_data['YTD_Performance_%'].round(2),
                textposition='outside',
                customdata=customdata,
                hovertemplate='<b>%{y}</b><br>%{customdata[0]}<br>Performance: %{x:.2f}%<extra></extra>'
            ),
            row=2, col=2
        )

        # Update layout
        fig.update_xaxes(title_text="Performance (%)", row=1, col=1)
        fig.update_xaxes(title_text="Performance (%)", row=1, col=2)
        fig.update_xaxes(title_text="Performance (%)", row=2, col=1)
        fig.update_xaxes(title_text="Performance (%)", row=2, col=2)

        fig.update_layout(
            height=800,
            showlegend=False,
            title_text=f"{group} ETFs Performance Analysis",
            title_x=0.5,
            title_font_size=20
        )

        graphs_html.append(fig.to_html(full_html=False, include_plotlyjs='cdn'))

        # Add trend distribution pie chart
        trend_fig = go.Figure()

        trend_counts = group_data['Trend_SMA'].value_counts()

        trend_fig.add_trace(go.Pie(
            labels=trend_counts.index,
            values=trend_counts.values,
            hole=0.3,
            marker=dict(colors=['#2ecc71', '#e74c3c', '#95a5a6', '#34495e'])
        ))

        trend_fig.update_layout(
            title_text=f"{group} ETFs - Trend Distribution (SMA Method)",
            title_x=0.5,
            height=400
        )

        graphs_html.append(trend_fig.to_html(full_html=False, include_plotlyjs='cdn'))

    # Summary statistics
    total_etfs = len(df)
    avg_1week = df['1_Week_Performance_%'].mean()
    avg_1month = df['1_Month_Performance_%'].mean()
    avg_ytd = df['YTD_Performance_%'].mean()

    # Top 10 performers
    top_10 = df.nlargest(10, '1_Week_Performance_%')[['ETF_Ticker', 'ETF_Name', 'Group', '1_Week_Performance_%', '1_Month_Performance_%']]

    # Create top performers table HTML
    top_performers_html = top_10.to_html(index=False, classes='table table-striped', border=0)

    # Combine all graphs
    all_graphs = '\n'.join(graphs_html)

    html_content = f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>India ETF Performance Dashboard</title>
        <link href="https://cdn.jsdelivr.net/npm/bootstrap@5.1.3/dist/css/bootstrap.min.css" rel="stylesheet">
        <style>
            body {{
                font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
                background-color: #f5f5f5;
                padding: 20px;
            }}
            .header {{
                background: linear-gradient(135deg, #0f9b0f 0%, #16a085 100%);
                color: white;
                padding: 30px;
                border-radius: 10px;
                margin-bottom: 30px;
                box-shadow: 0 4px 6px rgba(0,0,0,0.1);
            }}
            .stats-card {{
                background: white;
                padding: 20px;
                border-radius: 10px;
                box-shadow: 0 2px 4px rgba(0,0,0,0.1);
                margin-bottom: 20px;
            }}
            .stat-value {{
                font-size: 2em;
                font-weight: bold;
                color: #0f9b0f;
            }}
            .stat-label {{
                color: #666;
                font-size: 0.9em;
            }}
            .graph-container {{
                background: white;
                padding: 20px;
                border-radius: 10px;
                box-shadow: 0 2px 4px rgba(0,0,0,0.1);
                margin-bottom: 30px;
            }}
            .table {{
                background: white;
            }}
            .table th {{
                text-align: left;
            }}
            h2 {{
                color: #333;
                margin-top: 30px;
                margin-bottom: 20px;
            }}
        </style>
    </head>
    <body>
        <div class="container-fluid">
            <div class="header">
                <h1>🇮🇳 India ETF Performance Dashboard</h1>
                <p class="mb-0">Data as of: <strong>{display_date}</strong></p>
                <p class="mb-0">Total ETFs Analyzed: <strong>{total_etfs}</strong></p>
            </div>

            <div class="row">
                <div class="col-md-3">
                    <div class="stats-card">
                        <div class="stat-label">Average 1-Week Performance</div>
                        <div class="stat-value">{avg_1week:.2f}%</div>
                    </div>
                </div>
                <div class="col-md-3">
                    <div class="stats-card">
                        <div class="stat-label">Average 1-Month Performance</div>
                        <div class="stat-value">{avg_1month:.2f}%</div>
                    </div>
                </div>
                <div class="col-md-3">
                    <div class="stats-card">
                        <div class="stat-label">Average YTD Performance</div>
                        <div class="stat-value">{avg_ytd:.2f}%</div>
                    </div>
                </div>
                <div class="col-md-3">
                    <div class="stats-card">
                        <div class="stat-label">Groups Analyzed</div>
                        <div class="stat-value">{len(groups)}</div>
                    </div>
                </div>
            </div>

            <div class="graph-container">
                <h2>📊 Top 10 Performers (1-Week)</h2>
                {top_performers_html}
            </div>

            <h2>📈 Performance by Group</h2>

            {all_graphs}

            <div class="footer text-center mt-5 mb-3">
                <p class="text-muted">
                    <a href="/api/etf-performance" class="btn btn-primary me-2">View US JSON API</a>
                    <a href="/docs" class="btn btn-secondary">API Documentation</a>
                </p>
                <p class="text-muted small">ETF Performance Service v1.0.0</p>
            </div>
        </div>
    </body>
    </html>
    """

    return html_content

@app.get("/api/db-activity/summary")
def get_db_activity_summary():
    """Return row counts for every table in the database."""
    if mysql is None:
        raise HTTPException(status_code=503, detail="mysql.connector is not installed")

    db_cfg = load_db_config()
    conn = mysql.connector.connect(**db_cfg)
    cursor = conn.cursor()
    try:
        cursor.execute("SHOW TABLES")
        tables = [row[0] for row in cursor.fetchall()]
        summary = []
        for table in tables:
            cursor.execute(f"SELECT COUNT(*) FROM `{table}`")
            count = cursor.fetchone()[0]
            summary.append({"table": table, "row_count": int(count)})
        return {"database": conn.database, "tables": summary}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read DB summary: {exc}")
    finally:
        cursor.close()
        conn.close()


# Tables that have timestamp columns we can use for activity tracking
_ACTIVITY_TABLES = [
    {"table": "etf_analysis_results",               "ts_col": "created_at"},
    {"table": "etf_holdings_snapshots",             "ts_col": "created_at"},
    {"table": "holdings",                           "ts_col": "created_at"},
    {"table": "indian_equity_52_week_high_summary", "ts_col": "analysis_date"},
    {"table": "indian_equity_52_week_highs",        "ts_col": "created_at"},
    {"table": "indian_etf_analysis_results",        "ts_col": "created_at"},
    {"table": "llm_response_record",                "ts_col": "created_at"},
    {"table": "robinhood_holdings",                 "ts_col": "created_at"},
]


@app.get("/api/db-activity/last-week/all")
def get_db_activity_last_week_all():
    """Return last-7-day daily record counts for every table that has a timestamp column."""
    if mysql is None:
        raise HTTPException(status_code=503, detail="mysql.connector is not installed")

    end_date = datetime.now().date() + timedelta(days=1)
    start_date = end_date - timedelta(days=DB_ACTIVITY_DAYS)
    start_ts = datetime.combine(start_date, datetime.min.time())
    end_ts = datetime.combine(end_date, datetime.min.time())

    db_cfg = load_db_config()
    conn = mysql.connector.connect(**db_cfg)
    cursor = conn.cursor()
    try:
        results = []
        for entry in _ACTIVITY_TABLES:
            table = entry["table"]
            ts_col = entry["ts_col"]

            if not _table_exists(cursor, table):
                results.append({
                    "table": table,
                    "ts_column": ts_col,
                    "total_added": 0,
                    "daily": _build_zero_filled_daily_series(start_date, DB_ACTIVITY_DAYS, {}, {}),
                    "note": "table does not exist",
                })
                continue

            if not _column_exists(cursor, table, ts_col):
                results.append({
                    "table": table,
                    "ts_column": ts_col,
                    "total_added": 0,
                    "daily": _build_zero_filled_daily_series(start_date, DB_ACTIVITY_DAYS, {}, {}),
                    "note": f"column '{ts_col}' not found",
                })
                continue

            added_map = _fetch_daily_count_map(cursor, table, ts_col, start_ts, end_ts)
            series = _build_zero_filled_daily_series(start_date, DB_ACTIVITY_DAYS, added_map, {})
            results.append({
                "table": table,
                "ts_column": ts_col,
                "total_added": sum(item["added"] for item in series),
                "daily": series,
            })

        return {
            "window_days": DB_ACTIVITY_DAYS,
            "window_start": start_date.isoformat(),
            "window_end": (end_date - timedelta(days=1)).isoformat(),
            "tables": results,
        }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read DB activity: {exc}")
    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    import uvicorn
    print("Starting ETF Performance Service...")
    print("Dashboard: http://localhost:8000/dashboard")
    print("API: http://localhost:8000/api/etf-performance")
    print("API Docs: http://localhost:8000/docs")
    uvicorn.run(app, host="0.0.0.0", port=8000)
