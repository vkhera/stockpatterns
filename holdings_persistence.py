import csv
import hashlib
import json
import os
from datetime import datetime

import pandas as pd
import numpy as np

try:
    import mysql.connector
except Exception:
    mysql = None


def _serialize_row_for_json(row_dict):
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


def _row_to_db_record(row_dict, etf_symbol, snapshot_date, source_file):
    ticker = row_dict.get("Ticker") or row_dict.get("ticker") or row_dict.get("Symbol")
    cleaned_row = _serialize_row_for_json(row_dict)
    payload_json = json.dumps(cleaned_row, sort_keys=True)
    record_hash = hashlib.sha256(
        f"{etf_symbol}|{snapshot_date}|{ticker}|{payload_json}".encode("utf-8")
    ).hexdigest()

    return {
        "etf_symbol": etf_symbol,
        "snapshot_date": snapshot_date,
        "ticker": str(ticker).strip().upper() if ticker is not None else None,
        "source_file": source_file,
        "record_hash": record_hash,
        "data_json": payload_json,
    }


def _dataframe_to_db_records(df, etf_symbol, snapshot_date, source_file):
    records = []
    for row in df.to_dict(orient="records"):
        records.append(_row_to_db_record(row, etf_symbol, snapshot_date, source_file))
    return records


def _load_pending_db_records(csv_path):
    if not os.path.exists(csv_path):
        return []

    records = []
    with open(csv_path, "r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get("record_hash"):
                records.append(row)
    return records


def _save_pending_db_records(records, csv_path):
    fieldnames = [
        "etf_symbol",
        "snapshot_date",
        "ticker",
        "source_file",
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


def _create_holdings_db_table_if_not_exists(cursor, table_name):
    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        etf_symbol VARCHAR(32) NOT NULL,
        snapshot_date DATE NOT NULL,
        ticker VARCHAR(32),
        source_file VARCHAR(255),
        record_hash CHAR(64) NOT NULL,
        data_json LONGTEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE KEY uq_record_hash (record_hash),
        INDEX idx_etf_symbol (etf_symbol),
        INDEX idx_snapshot_date (snapshot_date),
        INDEX idx_ticker (ticker)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
    """
    cursor.execute(create_sql)


def _insert_records_to_mysql(records, table_name):
    if not records:
        return {"attempted": 0, "inserted": 0, "duplicates": 0}

    if mysql is None:
        raise RuntimeError("mysql.connector is not installed")

    from UpdateMySqlDB import load_db_config

    db_cfg = load_db_config()
    conn = mysql.connector.connect(**db_cfg)
    cursor = conn.cursor()
    try:
        _create_holdings_db_table_if_not_exists(cursor, table_name)
        insert_sql = f"""
            INSERT IGNORE INTO {table_name}
            (etf_symbol, snapshot_date, ticker, source_file, record_hash, data_json)
            VALUES (%s, %s, %s, %s, %s, %s)
        """
        payload = [
            (
                r.get("etf_symbol"),
                r.get("snapshot_date"),
                r.get("ticker"),
                r.get("source_file"),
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


def persist_holdings_with_fallback(
    df,
    etf_symbol,
    snapshot_date,
    source_file,
    pending_csv_path,
    persist_mode="auto",
    table_name="etf_holdings_snapshots",
):
    current_records = _dataframe_to_db_records(df, etf_symbol, snapshot_date, source_file)
    pending_records = _load_pending_db_records(pending_csv_path)
    pending_before = len(pending_records)

    if persist_mode == "csv-only":
        combined_records = _dedupe_records_by_hash(pending_records + current_records)
        _save_pending_db_records(combined_records, pending_csv_path)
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
        db_stats = _insert_records_to_mysql(combined_records, table_name)
        pending_after = pending_before
        if persist_mode == "auto":
            _save_pending_db_records([], pending_csv_path)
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
            _save_pending_db_records(combined_records, pending_csv_path)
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


def resolve_persist_mode(args):
    if getattr(args, "db_only", False) and getattr(args, "csv_only", False):
        raise ValueError("Use only one of --db-only or --csv-only")
    if getattr(args, "db_only", False):
        return "db-only"
    if getattr(args, "csv_only", False):
        return "csv-only"
    return "auto"
