"""
ETF Commentary Batch Processor

This script fetches AI commentary for top/worst performing ETFs in a batch process.
It processes one ETF at a time with a 5-minute timeout per ETF to avoid blocking
the main analysis pipeline.

Usage:
    python etf_commentary_batch.py [--date YYYY-MM-DD] [--force]

Options:
    --date      Process ETFs from a specific analysis date (default: latest)
    --force     Force refresh commentary even if it exists within 4 days
    --limit     Limit number of ETFs to process (default: all)
"""

import os
import sys
import json
import time
import argparse
import requests
import signal
from datetime import datetime, timedelta

try:
    import mysql.connector
except Exception:
    mysql = None
    print("ERROR: mysql.connector not available. Install with: pip install mysql-connector-python")
    sys.exit(1)

# Configuration
COMMENTARY_CACHE_DAYS = 4
ETF_TIMEOUT_SECONDS = 300  # 5 minutes per ETF
TOP_WORST_ETF_TABLE = "etf_top_worst_performers"
ETF_COMMENTARY_TABLE = "etf_ai_commentary"

# Timeout handler
class TimeoutError(Exception):
    pass

def timeout_handler(signum, frame):
    raise TimeoutError("ETF processing timeout")

# Set signal handler (Unix/Linux only, Windows will skip this)
try:
    signal.signal(signal.SIGALRM, timeout_handler)
    SIGNAL_AVAILABLE = True
except AttributeError:
    SIGNAL_AVAILABLE = False
    print("Note: Timeout signal not available on Windows. Using basic timeout.")


def load_db_config():
    """Load database configuration from config.json."""
    config_path = os.path.join(os.path.dirname(__file__), 'config.json')
    if not os.path.exists(config_path):
        raise FileNotFoundError("config.json not found")
    
    with open(config_path, 'r') as f:
        config = json.load(f)
    
    # Decrypt password
    from cryptography.fernet import Fernet
    key = config['key'].encode()
    cipher = Fernet(key)
    
    return {
        'host': config['mysql_host'],
        'user': config['mysql_user'],
        'password': cipher.decrypt(config['mysql_password'].encode()).decode(),
        'database': config['mysql_db'],
    }


def get_gemini_api_key():
    """Load Gemini API key from config or environment."""
    try:
        config_path = os.path.join(os.path.dirname(__file__), 'config.json')
        if os.path.exists(config_path):
            with open(config_path, 'r') as f:
                config = json.load(f)
                api_key = config.get('gemini_api_key')
                if api_key:
                    return api_key
    except Exception as e:
        print(f"Warning: Could not load API key from config.json: {e}")
    
    # Try environment variable
    api_key = os.environ.get('GEMINI_API_KEY')
    if not api_key:
        print("ERROR: Gemini API key not found in config.json or GEMINI_API_KEY environment variable")
        sys.exit(1)
    
    return api_key


def fetch_commentary_from_gemini(ticker, etf_name, performer_type, performance_data, timeout=ETF_TIMEOUT_SECONDS):
    """Fetch AI commentary from Gemini API with timeout."""
    api_key = get_gemini_api_key()
    
    try:
        # Prepare performance context
        perf_context = f"""
        1-Week: {performance_data.get('1_week', 'N/A')}%
        1-Month: {performance_data.get('1_month', 'N/A')}%
        6-Month: {performance_data.get('6_month', 'N/A')}%
        YTD: {performance_data.get('ytd', 'N/A')}%
        Trend: {performance_data.get('trend', 'N/A')}
        """
        
        prompt = f"""
        You are a financial analyst. Provide a concise 2-3 sentence commentary explaining why the ETF "{ticker}" ({etf_name}) is currently a {performer_type} performer.
        
        Performance metrics:
        {perf_context}
        
        Focus on:
        - Market conditions or sector trends
        - Fundamental reasons for this performance
        - Keep it factual and objective
        
        Provide only the commentary without any preamble.
        """
        
        # Gemini API endpoint (using latest flash model)
        url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={api_key}"
        
        payload = {
            "contents": [{
                "parts": [{"text": prompt}]
            }]
        }
        
        response = requests.post(url, json=payload, timeout=timeout)
        response.raise_for_status()
        
        result = response.json()
        commentary = result['candidates'][0]['content']['parts'][0]['text']
        return commentary.strip()
        
    except requests.exceptions.Timeout:
        return f"Commentary unavailable: API request timed out after {timeout} seconds"
    except requests.exceptions.RequestException as e:
        return f"Commentary unavailable: API error - {str(e)}"
    except Exception as e:
        return f"Commentary unavailable: {str(e)}"


def get_cached_commentary(cursor, ticker, cache_days=COMMENTARY_CACHE_DAYS):
    """Check if we have recent commentary for this ticker."""
    cutoff_date = datetime.now() - timedelta(days=cache_days)
    query = f"""
        SELECT commentary, fetch_date, performer_type
        FROM {ETF_COMMENTARY_TABLE}
        WHERE ticker = %s
          AND fetch_date >= %s
        ORDER BY fetch_date DESC
        LIMIT 1
    """
    cursor.execute(query, (ticker, cutoff_date.date()))
    row = cursor.fetchone()
    if row:
        return {
            'commentary': row[0],
            'fetch_date': row[1],
            'performer_type': row[2],
            'cached': True
        }
    return None


def store_commentary(cursor, conn, ticker, performer_type, commentary, fetch_date):
    """Store commentary in database."""
    insert_sql = f"""
        INSERT INTO {ETF_COMMENTARY_TABLE}
        (ticker, performer_type, commentary, fetch_date, fetch_timestamp)
        VALUES (%s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
        commentary = VALUES(commentary),
        performer_type = VALUES(performer_type),
        fetch_timestamp = VALUES(fetch_timestamp)
    """
    cursor.execute(insert_sql, (
        ticker,
        performer_type,
        commentary,
        fetch_date.date(),
        fetch_date
    ))
    conn.commit()


def get_etfs_needing_commentary(cursor, analysis_date=None, force=False):
    """Get list of ETFs that need commentary."""
    # Get the analysis date
    if analysis_date:
        try:
            date_obj = datetime.strptime(analysis_date, "%Y-%m-%d").date()
        except ValueError:
            print(f"ERROR: Invalid date format '{analysis_date}'. Use YYYY-MM-DD")
            sys.exit(1)
    else:
        # Get most recent analysis date
        cursor.execute(f"SELECT MAX(analysis_date) as latest_date FROM {TOP_WORST_ETF_TABLE}")
        result = cursor.fetchone()
        if not result or not result[0]:
            print("No top/worst performers data found in database")
            return []
        date_obj = result[0]
    
    print(f"Processing ETFs from analysis date: {date_obj}")
    
    # Get all top/worst performers for this date
    query = f"""
        SELECT 
            ticker, 
            etf_name, 
            performer_type,
            week_1_performance,
            month_1_performance,
            month_6_performance,
            ytd_performance,
            trend_sma
        FROM {TOP_WORST_ETF_TABLE}
        WHERE analysis_date = %s
        ORDER BY performer_type, rank_position
    """
    cursor.execute(query, (date_obj,))
    all_etfs = cursor.fetchall()
    
    if not all_etfs:
        print(f"No ETFs found for date {date_obj}")
        return []
    
    # Filter out ETFs that already have recent commentary (unless force=True)
    etfs_needing_commentary = []
    for etf in all_etfs:
        ticker = etf[0]
        
        if not force:
            cached = get_cached_commentary(cursor, ticker)
            if cached:
                print(f"  {ticker}: Commentary already exists (from {cached['fetch_date']}) - skipping")
                continue
        
        etfs_needing_commentary.append({
            'ticker': ticker,
            'etf_name': etf[1] or ticker,
            'performer_type': etf[2],
            'performance_data': {
                '1_week': float(etf[3]) if etf[3] is not None else None,
                '1_month': float(etf[4]) if etf[4] is not None else None,
                '6_month': float(etf[5]) if etf[5] is not None else None,
                'ytd': float(etf[6]) if etf[6] is not None else None,
                'trend': etf[7] or 'Unknown'
            }
        })
    
    return etfs_needing_commentary


def process_etf_with_timeout(etf_data):
    """Process a single ETF with timeout protection."""
    ticker = etf_data['ticker']
    etf_name = etf_data['etf_name']
    performer_type = etf_data['performer_type']
    performance_data = etf_data['performance_data']
    
    print(f"\n{'='*60}")
    print(f"Processing: {ticker} ({performer_type} performer)")
    print(f"{'='*60}")
    
    start_time = time.time()
    
    try:
        if SIGNAL_AVAILABLE:
            # Set alarm for timeout (Unix/Linux)
            signal.alarm(ETF_TIMEOUT_SECONDS)
        
        commentary = fetch_commentary_from_gemini(
            ticker, 
            etf_name, 
            performer_type, 
            performance_data,
            timeout=ETF_TIMEOUT_SECONDS - 10  # Leave 10 seconds buffer
        )
        
        if SIGNAL_AVAILABLE:
            signal.alarm(0)  # Cancel alarm
        
        elapsed = time.time() - start_time
        print(f"✓ Commentary fetched in {elapsed:.1f} seconds")
        print(f"Preview: {commentary[:100]}...")
        
        return commentary
        
    except TimeoutError:
        print(f"✗ TIMEOUT: Processing exceeded {ETF_TIMEOUT_SECONDS} seconds")
        return f"Commentary unavailable: Processing timeout after {ETF_TIMEOUT_SECONDS} seconds"
    except Exception as e:
        print(f"✗ ERROR: {str(e)}")
        return f"Commentary unavailable: {str(e)}"


def main():
    parser = argparse.ArgumentParser(description="Fetch AI commentary for ETFs in batch mode")
    parser.add_argument('--date', type=str, help='Process ETFs from specific date (YYYY-MM-DD)')
    parser.add_argument('--force', action='store_true', help='Force refresh even if commentary exists')
    parser.add_argument('--limit', type=int, help='Limit number of ETFs to process')
    args = parser.parse_args()
    
    print("="*60)
    print("ETF Commentary Batch Processor")
    print("="*60)
    print(f"Start time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Timeout per ETF: {ETF_TIMEOUT_SECONDS} seconds ({ETF_TIMEOUT_SECONDS/60:.1f} minutes)")
    print(f"Cache duration: {COMMENTARY_CACHE_DAYS} days")
    print(f"Force refresh: {args.force}")
    print()
    
    # Connect to database
    try:
        db_cfg = load_db_config()
        conn = mysql.connector.connect(**db_cfg)
        cursor = conn.cursor()
    except Exception as e:
        print(f"ERROR: Database connection failed: {e}")
        sys.exit(1)
    
    try:
        # Get ETFs needing commentary
        etfs = get_etfs_needing_commentary(cursor, args.date, args.force)
        
        if not etfs:
            print("\n✓ All ETFs already have recent commentary!")
            return
        
        if args.limit:
            etfs = etfs[:args.limit]
        
        print(f"\nFound {len(etfs)} ETFs needing commentary")
        print("-"*60)
        
        # Process each ETF
        success_count = 0
        error_count = 0
        
        for i, etf_data in enumerate(etfs, 1):
            ticker = etf_data['ticker']
            print(f"\n[{i}/{len(etfs)}] Processing {ticker}...")
            
            try:
                commentary = process_etf_with_timeout(etf_data)
                
                # Store in database
                store_commentary(
                    cursor, 
                    conn, 
                    ticker, 
                    etf_data['performer_type'], 
                    commentary, 
                    datetime.now()
                )
                
                success_count += 1
                print(f"✓ Stored commentary for {ticker}")
                
                # Rate limiting (be nice to the API)
                if i < len(etfs):
                    print("Waiting 2 seconds before next ETF...")
                    time.sleep(2)
                    
            except Exception as e:
                error_count += 1
                print(f"✗ Failed to process {ticker}: {e}")
                continue
        
        # Summary
        print("\n" + "="*60)
        print("BATCH PROCESSING COMPLETE")
        print("="*60)
        print(f"Total ETFs processed: {len(etfs)}")
        print(f"Successfully fetched: {success_count}")
        print(f"Errors: {error_count}")
        print(f"End time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("="*60)
        
    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    main()
