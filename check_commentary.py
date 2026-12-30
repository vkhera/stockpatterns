"""
Quick script to check commentary stored in database
"""
import json
import mysql.connector
from cryptography.fernet import Fernet

# Load config
with open('config.json', 'r') as f:
    config = json.load(f)

# Decrypt password
key = config['key'].encode()
cipher = Fernet(key)
password = cipher.decrypt(config['mysql_password'].encode()).decode()

# Connect to database
conn = mysql.connector.connect(
    host=config['mysql_host'],
    user=config['mysql_user'],
    password=password,
    database=config['mysql_db']
)

cursor = conn.cursor()

# Get latest commentary
query = """
    SELECT ticker, performer_type, commentary, fetch_date, fetch_timestamp
    FROM etf_ai_commentary
    ORDER BY fetch_timestamp DESC
    LIMIT 5
"""

cursor.execute(query)
rows = cursor.fetchall()

print("="*80)
print("Latest ETF Commentary from Database")
print("="*80)
print()

for row in rows:
    ticker, perf_type, commentary, fetch_date, fetch_time = row
    print(f"Ticker: {ticker} ({perf_type} performer)")
    print(f"Fetched: {fetch_time}")
    print(f"Commentary: {commentary}")
    print("-"*80)
    print()

cursor.close()
conn.close()
