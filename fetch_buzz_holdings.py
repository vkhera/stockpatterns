import requests
import pandas as pd
import io
import re
import glob
import os
import argparse
from datetime import datetime
import fetch_grny_holdings
import fetch_hdge_holdings
import fetch_mtum_holdings
import fetch_mmtm_holdings
import etf_change_logger
from holdings_persistence import (
    persist_holdings_with_fallback,
    print_persistence_summary,
    resolve_persist_mode,
)

OUTPUT_DIR = os.path.join(os.path.dirname(__file__), 'output')
os.makedirs(OUTPUT_DIR, exist_ok=True)
HOLDINGS_DB_TABLE = "etf_holdings_snapshots"
PENDING_DB_CSV = os.path.join(OUTPUT_DIR, "buzz_holdings_pending_db.csv")


def extract_snapshot_date_from_filename(path):
    m = re.search(r"(\d{8})", os.path.basename(path))
    if m:
        return datetime.strptime(m.group(1), "%Y%m%d").strftime("%Y-%m-%d")
    return datetime.now().strftime("%Y-%m-%d")

def fetch_buzz_holdings():
    excel_url = "https://www.vaneck.com/us/en/investments/social-sentiment-etf-buzz/downloads/holdings/"
    resp = requests.get(excel_url)
    resp.raise_for_status()
    # Try to get filename from Content-Disposition header
    cd = resp.headers.get("Content-Disposition", "")
    fname = None
    if "filename=" in cd:
        fname = re.findall('filename="?([^";]+)"?', cd)
        if fname:
            filename = fname[0]
        else:
            filename = "buzz_holdings.xlsx"
    else:
        filename = "buzz_holdings.xlsx"
    excel_path = os.path.join(OUTPUT_DIR, filename)
    # Save Excel file as-is in output folder
    with open(excel_path, "wb") as f:
        f.write(resp.content)
    print(f"BUZZ ETF holdings Excel saved to {excel_path}")
    # Also save as CSV with same base name in output folder
    df = pd.read_excel(io.BytesIO(resp.content))
    csv_filename = re.sub(r"\.xlsx?$", ".csv", filename, flags=re.IGNORECASE)
    csv_path = os.path.join(OUTPUT_DIR, csv_filename)
    df.to_csv(csv_path, index=False)
    print(f"BUZZ ETF holdings CSV saved to {csv_path}")
    return csv_path

def get_sorted_buzz_csvs():
    files = glob.glob(os.path.join(OUTPUT_DIR, "BUZZ_asof_*.csv"))
    files = sorted(files, key=lambda x: x[-12:-4], reverse=True)
    return files

def clean_holdings_df(df, source_file):
    # Find the header row (row with 'Ticker' and 'Holding Name')
    header_row = None
    for i, row in df.iterrows():
        cols = [str(c).strip().lower() for c in row]
        if "ticker" in cols and ("holding name" in cols or "name" in cols):
            header_row = i
            break
    if header_row is not None:
        df = pd.read_csv(source_file, skiprows=header_row+1)
    # Remove cash/other rows and empty tickers
    df = df[df['Ticker'].notnull() & df['Ticker'].astype(str).str.strip().ne('')]
    df = df[~df['Ticker'].str.contains('CASH', na=False)]
    df = df[~df['Ticker'].str.contains('--', na=False)]
    df['Ticker'] = df['Ticker'].astype(str).str.strip()
    return df


def persist_buzz_snapshot(csv_path, persist_mode="auto"):
    try:
        df = pd.read_csv(csv_path, skip_blank_lines=True, dtype=str)
        df = clean_holdings_df(df, csv_path)
        if df.empty:
            print("BUZZ cleaned holdings are empty. Skipping persistence.")
            return None

        snapshot_date = extract_snapshot_date_from_filename(csv_path)
        return persist_holdings_with_fallback(
            df=df,
            etf_symbol="BUZZ",
            snapshot_date=snapshot_date,
            source_file=os.path.basename(csv_path),
            pending_csv_path=PENDING_DB_CSV,
            persist_mode=persist_mode,
            table_name=HOLDINGS_DB_TABLE,
        )
    except Exception as exc:
        print(f"Failed to persist BUZZ snapshot: {exc}")
        return None


def parse_args():
    parser = argparse.ArgumentParser(description="Fetch BUZZ holdings with MySQL+CSV fallback persistence")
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
    return parser.parse_args()

def compare_holdings():
    files = get_sorted_buzz_csvs()
    if len(files) < 2:
        msg = "Not enough CSV files to compare."
        print(msg)
        record_etf_change(None, None, [], [], note=msg)
        return
    latest, previous = files[0], files[1]
    print(f"Comparing latest: {latest} with previous: {previous}")
    df_latest = pd.read_csv(latest, skip_blank_lines=True, dtype=str)
    df_prev = pd.read_csv(previous, skip_blank_lines=True, dtype=str)
    df_latest = clean_holdings_df(df_latest, latest)
    df_prev = clean_holdings_df(df_prev, previous)
    latest_tickers = set(df_latest['Ticker'])
    prev_tickers = set(df_prev['Ticker'])
    added = sorted(latest_tickers - prev_tickers)
    removed = sorted(prev_tickers - latest_tickers)
    if added:
        print("\nAdditions (new holdings in latest):")
        for t in added:
            print(f"  {t}")
    else:
        print("\nNo additions.")
    if removed:
        print("\nRemovals (holdings no longer present):")
        for t in removed:
            print(f"  {t}")
    else:
        print("\nNo removals.")
    
    # Record changes to ETF-Changes.txt
    record_etf_change(previous, latest, added, removed)

def record_etf_change(old_file, new_file, added, removed, note=None):
    """
    Append a timestamped entry to output/ETF-Changes.txt describing BUZZ ETF additions/removals.
    """
    path = os.path.join(OUTPUT_DIR, "ETF-Changes.txt")
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with open(path, "a", encoding="utf-8") as f:
        f.write(f"--- {ts} | BUZZ ETF | Compared: {os.path.basename(old_file) if old_file else 'N/A'} -> {os.path.basename(new_file) if new_file else 'N/A'} ---\n")
        if note:
            f.write(f"{note}\n")
        if added:
            f.write("Additions:\n")
            for a in added:
                f.write(f"  {a}\n")
        else:
            f.write("Additions: None\n")
        if removed:
            f.write("Removals:\n")
            for r in removed:
                f.write(f"  {r}\n")
        else:
            f.write("Removals: None\n")
        f.write("\n")
    # Also append structured changes to ETF-Changes.csv
    etf_change_logger.append_etf_changes("BUZZ", added, removed, ts)
    print(f"Changes appended to {path}")

if __name__ == "__main__":
    args = parse_args()
    persist_mode = resolve_persist_mode(args)

    print("\n" + "="*60)
    print("=== BUZZ ETF Holdings Download ===")
    print("="*60)
    buzz_csv_path = fetch_buzz_holdings()
    buzz_persist_stats = persist_buzz_snapshot(buzz_csv_path, persist_mode=persist_mode)
    print_persistence_summary(buzz_persist_stats)
    compare_holdings()
    
    print("\n" + "="*60)
    print("=== GRNY ETF Holdings Download ===")
    print("="*60)
    
    try:
        result = fetch_grny_holdings.fetch_grny_holdings()
        
        if result:
            print(f"\n=== Download Completed Successfully ===")
            print(f"File saved to: {result}")

            grny_persist_stats = fetch_grny_holdings.persist_grny_snapshot(result, persist_mode=persist_mode)
            print_persistence_summary(grny_persist_stats)
            
            # Compare with previous version
            print("\n=== Comparing GRNY Holdings ===")
            fetch_grny_holdings.compare_holdings()
        else:
            print("\n=== Download Failed ===")
            print("Trying alternative method: checking Downloads folder...")
            result = fetch_grny_holdings.move_from_downloads_to_output()
            
            if result:
                print(f"File found and moved to: {result}")

                grny_persist_stats = fetch_grny_holdings.persist_grny_snapshot(result, persist_mode=persist_mode)
                print_persistence_summary(grny_persist_stats)
                
                # Compare with previous version
                print("\n=== Comparing GRNY Holdings ===")
                fetch_grny_holdings.compare_holdings()
            else:
                print("Could not find or move GRNY CSV file")
                
    except Exception as e:
        print(f"Fatal error during GRNY download: {e}")
    
    print("\n" + "="*60)
    print("=== HDGE ETF Holdings Download ===")
    print("="*60)
    
    try:
        hdge_csv_path = fetch_hdge_holdings.fetch_hdge_holdings()
        hdge_persist_stats = fetch_hdge_holdings.persist_hdge_snapshot(hdge_csv_path, persist_mode=persist_mode)
        print_persistence_summary(hdge_persist_stats)
        fetch_hdge_holdings.compare_holdings()
    except Exception as e:
        print(f"Fatal error during HDGE download: {e}")
    
    print("\n" + "="*60)
    print("=== MTUM ETF Holdings Download ===")
    print("="*60)
    
    try:
        raw_path = fetch_mtum_holdings.download_mtum_csv()
        if raw_path:
            cleaned_path, cleaned_df = fetch_mtum_holdings.clean_mtum_df(raw_path)
            source_for_date = cleaned_path if cleaned_path else raw_path
            mtum_persist_stats = fetch_mtum_holdings.persist_mtum_snapshot(cleaned_df, source_for_date, persist_mode=persist_mode)
            print_persistence_summary(mtum_persist_stats)
            fetch_mtum_holdings.compare_latest_vs_previous()
    except Exception as e:
        print(f"Fatal error during MTUM download: {e}")
    
    print("\n" + "="*60)
    print("=== MMTM ETF Holdings Download ===")
    print("="*60)
    
    try:
        xlsx_path = fetch_mmtm_holdings.download_mmtm_xlsx()
        if xlsx_path:
            mmtm_csv_path, mmtm_df = fetch_mmtm_holdings.clean_mmtm_xlsx(xlsx_path)
            mmtm_persist_stats = fetch_mmtm_holdings.persist_mmtm_snapshot(mmtm_df, mmtm_csv_path, persist_mode=persist_mode)
            print_persistence_summary(mmtm_persist_stats)
            fetch_mmtm_holdings.compare_latest_previous_and_record()
    except Exception as e:
        print(f"Fatal error during MMTM download: {e}")
    
    print("\n" + "="*60)
    print("=== All ETF Downloads Complete ===")
    print("="*60)
