from robinhood import RobinhoodPortfolio
from UpdateMySqlDB import insert_robinhood_holdings, main as insert_brokerage_holdings, store_llm_responses_to_mysql
import subprocess
import sys
import os
import json
import argparse
from datetime import datetime

# Setup logging to both console and file
OUTPUT_DIR = os.path.join(os.path.dirname(__file__), 'output')
os.makedirs(OUTPUT_DIR, exist_ok=True)
log_path = os.path.join(OUTPUT_DIR, 'main.log')
PENDING_DB_TASKS_FILE = os.path.join(OUTPUT_DIR, 'main_pending_db_tasks.json')

DB_TASKS = {
    "robinhood_holdings": insert_robinhood_holdings,
    "brokerage_holdings": insert_brokerage_holdings,
    "llm_responses": store_llm_responses_to_mysql,
}

class TeeOutput:
    def __init__(self, *files):
        self.files = files
    def write(self, data):
        for f in self.files:
            f.write(data)
            f.flush()
    def flush(self):
        for f in self.files:
            f.flush()

log_file = open(log_path, 'a', encoding='utf-8')
log_file.write(f"\n{'='*60}\nRun started at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n{'='*60}\n")
sys.stdout = TeeOutput(sys.stdout, log_file)
sys.stderr = TeeOutput(sys.stderr, log_file)

robin = RobinhoodPortfolio('config.json')
#robin.download_holdings()
#robin.download_holdings_all_positions()
#robin.download_portfolio_profile()
robin.download_open_stock_positions()
print("Download activity CSV.")
robin.download_activity_csv()
robin.calculate_portfolio_risk()
print("Portfolio risk calculated.")
robin.fetch_and_analyze_news()
print("News fetched and analyzed.")
robin.analyze_trends()
print("Trends analyzed.")


def parse_args():
    parser = argparse.ArgumentParser(description="Main workflow with DB fallback and replay")
    parser.add_argument(
        "--db-only",
        action="store_true",
        help="Attempt DB writes only (do not queue missed DB tasks)",
    )
    parser.add_argument(
        "--csv-only",
        action="store_true",
        help="Do not attempt DB writes; queue DB tasks for later replay",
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


def load_pending_db_tasks(path=PENDING_DB_TASKS_FILE):
    if not os.path.exists(path):
        return []
    try:
        with open(path, "r", encoding="utf-8") as f:
            payload = json.load(f)
        tasks = payload.get("tasks", [])
        return [t for t in tasks if t in DB_TASKS]
    except Exception:
        return []


def save_pending_db_tasks(tasks, path=PENDING_DB_TASKS_FILE):
    unique_tasks = sorted(set([t for t in tasks if t in DB_TASKS]))
    if not unique_tasks:
        if os.path.exists(path):
            os.remove(path)
        return

    payload = {
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "tasks": unique_tasks,
    }
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)


def execute_db_task(task_name):
    fn = DB_TASKS.get(task_name)
    if not fn:
        raise ValueError(f"Unknown DB task: {task_name}")
    fn()


def run_db_task_with_fallback(task_name, persist_mode="auto"):
    """
    queue/replay behavior for DB write tasks:
    - auto: run pending + current when connected; queue on failure/disconnected
    - db-only: run pending + current when connected; do not queue on failure/disconnected
    - csv-only: do not run DB tasks; queue current task
    """
    pending_before_tasks = load_pending_db_tasks()
    pending_before = len(pending_before_tasks)

    if persist_mode == "csv-only":
        pending_after_tasks = sorted(set(pending_before_tasks + [task_name]))
        save_pending_db_tasks(pending_after_tasks)
        print(
            f"CSV-only mode: queued DB task '{task_name}'. "
            f"Pending before={pending_before} after={len(pending_after_tasks)}"
        )
        return {
            "mode": persist_mode,
            "status": "queued",
            "attempted": 0,
            "executed": 0,
            "failed": 0,
            "pending_before": pending_before,
            "pending_after": len(pending_after_tasks),
        }

    tasks_to_run = sorted(set(pending_before_tasks + [task_name]))
    if not tasks_to_run:
        return {
            "mode": persist_mode,
            "status": "noop",
            "attempted": 0,
            "executed": 0,
            "failed": 0,
            "pending_before": pending_before,
            "pending_after": pending_before,
        }

    if not is_connected_to_ssid():
        if persist_mode == "auto":
            save_pending_db_tasks(tasks_to_run)
            print(
                "Not connected to approved SSID. "
                f"Queued DB task(s): {tasks_to_run}"
            )
            return {
                "mode": persist_mode,
                "status": "disconnected_queued",
                "attempted": len(tasks_to_run),
                "executed": 0,
                "failed": len(tasks_to_run),
                "pending_before": pending_before,
                "pending_after": len(tasks_to_run),
            }

        print("Not connected to approved SSID. Skipping DB task(s) in db-only mode.")
        return {
            "mode": persist_mode,
            "status": "disconnected_not_queued",
            "attempted": len(tasks_to_run),
            "executed": 0,
            "failed": len(tasks_to_run),
            "pending_before": pending_before,
            "pending_after": pending_before,
        }

    executed = 0
    failed = []
    for task in tasks_to_run:
        try:
            execute_db_task(task)
            executed += 1
        except Exception as exc:
            print(f"DB task failed: {task} | Error: {exc}")
            failed.append(task)

    if failed:
        if persist_mode == "auto":
            save_pending_db_tasks(failed)
            status = "partial_failed_queued"
            pending_after = len(failed)
        else:
            status = "partial_failed_not_queued"
            pending_after = pending_before
    else:
        save_pending_db_tasks([])
        status = "db_success"
        pending_after = 0

    return {
        "mode": persist_mode,
        "status": status,
        "attempted": len(tasks_to_run),
        "executed": executed,
        "failed": len(failed),
        "pending_before": pending_before,
        "pending_after": pending_after,
    }


def print_db_task_summary(stats):
    if not stats:
        return
    print("\nDB Task Summary:")
    print(
        f"  Mode={stats.get('mode')} | Status={stats.get('status')} | "
        f"Attempted={stats.get('attempted')} | Executed={stats.get('executed')} | "
        f"Failed={stats.get('failed')} | PendingBefore={stats.get('pending_before')} | "
        f"PendingAfter={stats.get('pending_after')}"
    )

def is_connected_to_ssid(target_ssids=("chup", "network")):
    """
    Returns True if connected to any of the specified WiFi SSIDs, False otherwise.
    Works on Windows using netsh.
    """
    try:
        output = subprocess.check_output(["netsh", "wlan", "show", "interfaces"], encoding="utf-8")
        for line in output.splitlines():
            if "SSID" in line and "BSSID" not in line:
                ssid = line.split(":", 1)[1].strip()
                return ssid in target_ssids
    except Exception:
        pass
    return False

# Insert Robinhood holdings into MySQL
def insert_robinhood_to_mysql(persist_mode="auto"):
    return run_db_task_with_fallback("robinhood_holdings", persist_mode=persist_mode)

# Insert brokerage (holdings_cleaned.csv) into MySQL
def insert_brokerage_to_mysql(persist_mode="auto"):
    return run_db_task_with_fallback("brokerage_holdings", persist_mode=persist_mode)

# Accuracy calculation
from Accuracy import calculate_model_accuracy_and_timing

def store_llm_responses(persist_mode="auto"):
    return run_db_task_with_fallback("llm_responses", persist_mode=persist_mode)

# Call accuracy calculation at the end
calculate_model_accuracy_and_timing()
print("Accuracy stats written to output/Accuracy.csv.")

# Example usage:
#insert_robinhood_to_mysql()
#insert_brokerage_to_mysql()
args = parse_args()
persist_mode = resolve_persist_mode(args)

db_stats = store_llm_responses(persist_mode=persist_mode)
print_db_task_summary(db_stats)
print("LLM responses DB task completed.")

# Analyze leveraged ETFs at the end
from leveraged_etf_analysis import analyze_leveraged_etfs
print("\nAnalyzing leveraged ETFs...")
analyze_leveraged_etfs()
print("Leveraged ETF analysis complete.")

# Export Merrill activity
from merrill_activity_export import main as merrill_activity_export_main
print("\nExporting Merrill activity...")
merrill_activity_export_main()
print("Merrill activity export complete.")

# At the end, close log file
log_file.close()
