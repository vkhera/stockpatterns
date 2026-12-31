# Stock Portfolio Analysis & Management System

A comprehensive Python-based system for analyzing stock portfolios, integrating with multiple brokerage APIs, performing sentiment analysis using LLM models, and providing data visualization and storage capabilities.

## 🚀 Quick Start

1. **Setup Environment:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Configure Credentials:**
   ```bash
   python encrypt_password.py
   ```

3. **Run Main Analysis:**
   ```bash
   python main.py
   ```

## Docker Portability (Windows to Windows)

This project is set up so credentials stay outside the image:

1. `config.json` and `ml.json` are excluded from image build by `.dockerignore`.
2. Credentials are mounted at runtime as read-only files.
3. Runtime data is in bind-mounted folders (`output`, `logs`).

### Build a portable image

```bash
docker compose build
```

This rebuild includes your current local Python changes (for example updates in `indian_etf_analysis.py`) because the image copies `*.py` during build.

### Save and transfer image to another machine

```bash
docker image save vkdocker/etf_analysis:2026.07.01 -o etf_analysis_2026.07.01.tar
```

On the target machine:

```bash
docker image load -i etf_analysis_2026.07.01.tar
```

### Move shared data (`output`, `logs`)

Yes, zipping the shared-volume folders is the right approach.

Recommended process:

1. Stop the container first to avoid partial writes.
2. Zip only non-secret runtime data (`output`, `logs`).
3. Copy `config.json` / `ml.json` separately and securely.
4. Unzip data into the same folder structure on the target machine.
5. Start container with `docker compose up -d`.

Example PowerShell:

```powershell
docker compose down
Compress-Archive -Path .\output, .\logs -DestinationPath .\etf_analysis_data.zip -Force
```

### One-command helper scripts

Use these PowerShell scripts from project root:

```powershell
# Build + export image tar + zip output/logs
.\scripts\export-transfer-bundle.ps1 -ImageTag 2026.07.01

# Rebuild latest image and push to Docker Hub
.\scripts\build-and-push-image.ps1 -ImageTag 2026.07.01

# On target machine: load tar + restore data zip
.\scripts\import-transfer-bundle.ps1 -ImageTag 2026.07.01
```

Important:

1. Keep copying `config.json`/`ml.json` separately (not in image tar or data zip).
2. Keep using bind mounts for credentials as read-only files.

### Per-machine settings

1. Copy `.env.portable.example` to `.env`.
2. Update host paths and platform if needed.
3. Keep secrets out of `.env`; only reference mounted files.

## 📁 Project Structure

### Core Files

#### `main.py` - Main Orchestrator
**Purpose:** Central entry point that coordinates all portfolio analysis workflows.

**Key Features:**
- Downloads Robinhood holdings data
- Calculates portfolio risk metrics
- Performs news sentiment analysis using multiple LLM models
- Stores data in MySQL database
- Generates accuracy statistics

**Usage:**
```bash
python main.py
```

**What it does:**
1. Initializes RobinhoodPortfolio with encrypted credentials
2. Downloads current holdings and calculates risk
3. Fetches news and analyzes sentiment using Ollama LLM models
4. Stores LLM responses in MySQL
5. Calculates and exports model accuracy statistics

---

#### `robinhood.py` - Robinhood API Integration
**Purpose:** Core class for interacting with Robinhood API and performing portfolio analysis.

**Key Features:**
- Secure login with encrypted credentials
- Holdings download with Beta and trend analysis
- Portfolio risk calculation (Beta, standard deviation)
- News sentiment analysis using multiple LLM models (Ollama)
- Majority voting system for sentiment analysis

**Key Methods:**
- `download_holdings()` - Downloads current positions with trend analysis
- `calculate_portfolio_risk()` - Calculates portfolio Beta and volatility
- `fetch_and_analyze_news()` - Gets news and analyzes sentiment using 3 LLM models
- `analyze_sentiment_with_ollama()` - Calls multiple models and returns majority sentiment

**Usage:**
```python
from robinhood import RobinhoodPortfolio
robin = RobinhoodPortfolio('config.json')
robin.download_holdings()
robin.fetch_and_analyze_news()
```

---

#### `UpdateMySqlDB.py` - Database Operations
**Purpose:** Handles all MySQL database operations for storing portfolio and analysis data.

**Key Features:**
- Encrypted database connection management
- Robinhood holdings storage
- Brokerage data import from CSV
- LLM response logging with timing metrics
- Performance data storage

**Key Functions:**
- `insert_robinhood_holdings()` - Stores Robinhood portfolio data
- `insert_brokerage_holdings()` - Imports external brokerage CSV data
- `store_llm_responses_to_mysql()` - Logs LLM sentiment analysis results
- `store_performance_csv_to_db()` - Imports performance tracking data

**Usage:**
```python
from UpdateMySqlDB import insert_robinhood_holdings, store_llm_responses_to_mysql
insert_robinhood_holdings()
store_llm_responses_to_mysql()
```

---

#### `fastapi_service.py` - REST API Service
**Purpose:** Provides REST API endpoints for accessing stored portfolio and analysis data.

**Features:**
- GET endpoint for LLM response data with filtering
- Encrypted database connection
- Query parameters for model and sentiment filtering
- Configurable result limits

**API Endpoints:**
- `GET /llm_responses/` - Retrieve LLM sentiment analysis results
  - Query params: `model`, `majority`, `limit`

**Usage:**
```bash
# Start the API server
uvicorn fastapi_service:app --reload

# Example API calls
curl "http://localhost:8000/llm_responses/?model=llama3.2:latest&limit=50"
curl "http://localhost:8000/llm_responses/?majority=positive"
```

---

#### `Accuracy.py` - Model Performance Analysis
**Purpose:** Calculates accuracy metrics and execution timing for LLM sentiment analysis models.

**Features:**
- Compares individual model predictions against majority vote
- Calculates accuracy percentages per model
- Tracks execution time statistics
- Exports results to CSV

**Key Function:**
- `calculate_model_accuracy_and_timing()` - Analyzes LLM model performance

**Output:** Creates `output/Accuracy.csv` with model performance metrics

**Usage:**
```python
from Accuracy import calculate_model_accuracy_and_timing
calculate_model_accuracy_and_timing()
```

---

#### `trend_analysis.py` - Financial Trend Analysis
**Purpose:** Analyzes historical performance data to calculate CAGR and identify investment trends.

**Features:**
- Calculates Compound Annual Growth Rate (CAGR) for all investment columns
- Ranks investments by performance
- Identifies trend patterns and risk metrics
- Generates comprehensive performance reports

**Key Function:**
- `analyze_trends_and_cagr()` - Analyzes performance data and calculates CAGR

**Usage:**
```bash
python trend_analysis.py
```

**Output:** 
- Console report with top performers and trend analysis
- `output/trend_analysis_results.csv` with detailed CAGR calculations

---

### Utility & Configuration Files

#### `encrypt_password.py` - Secure Credential Setup
**Purpose:** Interactive script for securely encrypting and storing API credentials.

**Features:**
- Generates encryption keys
- Encrypts Robinhood and MySQL passwords
- Creates `config.json` with encrypted credentials

**Usage:**
```bash
python encrypt_password.py
```

**Prompts for:**
- Robinhood username and password
- MySQL connection details
- Generates encrypted config.json file

---

#### `ExcelTrans.py` - Excel Data Transformation
**Purpose:** Converts Excel performance data to CSV format with cleaned headers.

**Features:**
- Reads Excel files and processes complex headers
- Combines multiple header rows
- Removes duplicates and creates SQL-friendly column names
- Extracts specific column patterns (every 9th column)

**Usage:**
```bash
python ExcelTrans.py
```

**Input:** `Performance.xlsx`
**Output:** `output/perf_trans.csv`

---

### Brokerage Integration Files

#### `ICICIDirectBreezeOne.py` - ICICI Direct API
**Purpose:** Integrates with ICICI Direct brokerage API using Breeze Connect.

**Features:**
- ICICI Direct API authentication
- Portfolio and demat holdings retrieval
- Scheduled data fetching capabilities

**Note:** Contains API keys and session tokens - should be configured with your credentials.

#### `ICICIDirectBreezeTwo.py` - Extended ICICI Integration
**Purpose:** Additional ICICI Direct functionality and alternative implementation.

#### `fidelity_download.py` - Fidelity Integration
**Purpose:** Handles Fidelity brokerage data download and processing.

#### `ml_export_to_holdings.py` - ML Data Export
**Purpose:** Exports machine learning analysis results to holdings format.

#### `merrill_download.py` - Merrill Activity Download
**Purpose:** Logs into Merrill, navigates to the activity page, and downloads the activity CSV using encrypted credentials stored in `ml.json`.

**Usage:**
```bash
python merrill_download.py
```

**Credential setup:**
```bash
python encrypt_merrill_password.py
```

**Expected config:**
- `ml.json` contains `user_id`, encrypted `password`, and the Fernet `key`
- `ml.json` is ignored by git and excluded from Docker images

#### `otp_reader.py` - OTP Management
**Purpose:** Handles One-Time Password reading for secure authentication.

---

### ETF Analysis & Performance Tracking

#### `leveraged_etf_analysis.py` - Comprehensive ETF Analysis
**Purpose:** Analyzes performance of leveraged, country, sector, subsector, and thematic ETFs with AI-powered commentary.

**Key Features:**
- Analyzes 100+ ETFs across multiple categories:
  - Leveraged ETFs (3x Bull/Bear)
  - Country ETFs (international exposure)
  - Sector ETFs (technology, healthcare, energy, etc.)
  - Subsector ETFs (cybersecurity, cloud computing, biotech, etc.)
  - Thematic ETFs (AI, blockchain, gaming, ESG, etc.)
- Calculates performance metrics: 1-week, 1-month, 6-month, YTD
- Fetches AUM (Assets Under Management) data
- Multiple trend detection algorithms:
  - Simple Moving Average (SMA) analysis
  - Moving Average Crossover (Golden/Death Cross)
  - Linear Regression slope analysis
  - Price Momentum analysis
- **Top/Worst Performers Tracking:**
  - Identifies and stores top 10 and worst 10 performers by 1-week performance
  - Stores historical performance data in MySQL database with analysis date
  - **Non-blocking:** Main analysis completes quickly without waiting for commentary

**Database Tables:**
- `etf_analysis_results` - Comprehensive ETF performance data
- `etf_top_worst_performers` - Top 10 and worst 10 performers with timestamps

**Usage:**
```bash
# Run comprehensive ETF analysis (default)
python leveraged_etf_analysis.py

# Run legacy leveraged ETF analysis only
python leveraged_etf_analysis.py --legacy

# Database persistence modes
python leveraged_etf_analysis.py --db-only    # MySQL only, no CSV fallback
python leveraged_etf_analysis.py --csv-only   # Queue locally, sync to DB later
```

**Output:**
- `output/recent-etf-performance-{date}.csv` - Comprehensive performance data
- `output/etf_analysis_pending_db.csv` - Queued records for DB sync (if MySQL unavailable)
- Console output showing:
  - Top 10 performers with AUM and trend analysis
  - Worst 10 performers with AUM and trend analysis
  - Persistence summary (DB sync status)

**Note:** Commentary generation is handled separately by `etf_commentary_batch.py` to avoid blocking the main analysis.

---

#### `etf_commentary_batch.py` - AI Commentary Batch Processor
**Purpose:** Fetches AI-powered commentary for top/worst performing ETFs in a non-blocking batch process.

**Key Features:**
- **Non-blocking Design:** Runs independently from main ETF analysis
- **Timeout Protection:** 5-minute timeout per ETF to prevent hanging
- **Smart Caching:** Skips ETFs with commentary from last 4 days
- **Rate Limiting:** 2-second delay between API calls
- **Error Resilience:** Continues processing if one ETF fails
- **Progress Tracking:** Shows detailed progress for each ETF

**Database Table:**
- `etf_ai_commentary` - AI-generated commentary with 4-day caching

**Usage:**
```bash
# Process latest analysis (default)
python etf_commentary_batch.py

# Process specific date
python etf_commentary_batch.py --date 2026-07-11

# Force refresh all commentary
python etf_commentary_batch.py --force

# Limit to first 5 ETFs (for testing)
python etf_commentary_batch.py --limit 5

# Combine options
python etf_commentary_batch.py --date 2026-07-11 --force --limit 10
```

**Workflow:**
```
1. Run ETF Analysis → python leveraged_etf_analysis.py
   ↓ (stores top/worst performers in DB)
   
2. Fetch Commentary → python etf_commentary_batch.py
   ↓ (processes one ETF at a time with timeout)
   
3. View in Dashboard → http://localhost:8000/dashboard
   ↓ (click tickers to see commentary)
```

**Console Output:**
```
============================================================
ETF Commentary Batch Processor
============================================================
Start time: 2026-07-11 10:30:00
Timeout per ETF: 300 seconds (5.0 minutes)
Cache duration: 4 days
Force refresh: False

Processing ETFs from analysis date: 2026-07-11
  TQQQ: Commentary already exists (from 2026-07-09) - skipping
  SOXL: Commentary already exists (from 2026-07-10) - skipping

Found 18 ETFs needing commentary
------------------------------------------------------------

[1/18] Processing UPRO...
============================================================
Processing: UPRO (top performer)
============================================================
✓ Commentary fetched in 2.3 seconds
Preview: UPRO is benefiting from strong market momentum...
✓ Stored commentary for UPRO
Waiting 2 seconds before next ETF...

[2/18] Processing TECL...
...
```

**Configuration:**
Add your Gemini API key to `config.json`:
```json
{
  "gemini_api_key": "your-api-key-here"
}
```

Or set as environment variable:
```bash
export GEMINI_API_KEY="your-api-key-here"
```

Get a free Gemini API key: https://makersuite.google.com/app/apikey

**Benefits:**
- **Non-blocking:** Main ETF analysis completes in minutes, not hours
- **Fault Tolerant:** If commentary fetch fails, it doesn't block other ETFs
- **Controllable:** Can run on-demand, scheduled, or manually
- **Testable:** Can process subset of ETFs with --limit flag
- **Safe:** 5-minute timeout prevents indefinite hanging

---

#### `etf_performance_service.py` - ETF Performance REST API & Dashboard
**Purpose:** FastAPI service providing REST endpoints and interactive dashboard for ETF performance visualization.

**Key Features:**
- RESTful API for ETF performance data
- Interactive HTML dashboard with Plotly visualizations
- US and India dashboards show the top 20 by one-week return and charts for
  1, 2, and 3 weeks, 1 and 6 months, and year-to-date. The 2- and 3-week
  returns cover the preceding 14 and 21 calendar days, respectively.
- Older analysis datasets without the 2- or 3-week fields show `N/A`; run the
  corresponding ETF analysis to generate updated CSV and database results.
- Real-time commentary display with modal popups
- Top/Worst performers tracking with AI insights
- Data source flexibility (CSV or MySQL)
- Holdings change tracking over time

**API Endpoints:**
- `GET /api/etf-performance` - All ETF performance data
- `GET /api/etf-performance/group/{group}` - Filter by group (Leveraged, Sector, etc.)
- `GET /api/top-worst-performers` - Get top 10 and worst 10 performers
- `GET /api/top-worst-performers?date=YYYY-MM-DD` - Get performers for specific date
- `GET /api/commentary/{ticker}` - Get AI commentary for specific ETF
- `GET /api/india-etf-performance` - Indian ETF performance data
- `GET /api/db-activity/summary` - Database statistics
- `GET /api/db-activity/last-week` - Recent database activity
- `GET /dashboard` - Interactive HTML dashboard with graphs
- `GET /indiadashboard` - Indian ETF dashboard
- `GET /health` - Service health check

**Dashboard Features:**
- Performance graphs by group (Leveraged, Country, Sector, Subsector, Thematic)
- Top 10 performers table with clickable tickers
- Worst 10 performers table with clickable tickers
- **Commentary Popups:** Click any ticker in top/worst tables to view AI-generated analysis
- Trend distribution pie charts
- AUM comparison charts
- Holdings change tracking with price impact analysis
- Color-coded performance metrics (green for positive, red for negative)

**Usage:**
```bash
# Start the API service
uvicorn etf_performance_service:app --reload --port 8000

# Access dashboard
http://localhost:8000/dashboard

# Access API documentation
http://localhost:8000/docs

# Example API calls
curl "http://localhost:8000/api/top-worst-performers"
curl "http://localhost:8000/api/commentary/TQQQ"
curl "http://localhost:8000/api/etf-performance/group/Leveraged"
```

**Commentary Feature:**
- Automatically fetches AI analysis for top/worst performers during ETF analysis
- Caches commentary for 4 days to minimize API costs
- Click any ticker in the dashboard tables to view popup with:
  - Performer type badge (Top/Worst)
  - AI-generated analysis explaining performance
  - Analysis date
- Commentary includes:
  - Market conditions affecting the ETF
  - Sector trends
  - Fundamental reasons for performance
  - Objective, factual insights

**Data Sources:**
- Automatically uses most recent data from CSV or MySQL
- Prints data source information in console
- Supports fallback to CSV if database unavailable

**Database Integration:**
- Reads from `etf_analysis_results` table
- Reads from `etf_top_worst_performers` table
- Reads from `etf_ai_commentary` table with smart caching
- Reads from `indian_etf_analysis_results` table

---

#### `indian_etf_analysis.py` - Indian ETF Performance Analysis
**Purpose:** Analyzes Indian market ETF performance with sector and thematic exposure.

**Features:**
- Indian equity ETFs (Nifty 50, Bank Nifty, etc.)
- Sector-specific Indian ETFs
- Performance tracking with trend analysis
- Database persistence

**Usage:**
```bash
python indian_etf_analysis.py
```

---

## 📊 Data Flow

1. **Data Collection:**
   - Robinhood API → Holdings data
   - External brokerages → CSV imports
   - News APIs → Sentiment analysis data

2. **Analysis Pipeline:**
   - Risk calculation (Beta, volatility)
   - Trend analysis (30-day slopes)
   - LLM sentiment analysis (3-model majority voting)
   - CAGR calculations for historical performance

3. **Storage & Access:**
   - MySQL database for structured data
   - CSV exports for analysis
   - REST API for data access

## 🔧 Configuration

### Required Files:
- `config.json` - Encrypted credentials (created by `encrypt_password.py`)
- `holdings_cleaned.csv` - External brokerage data (optional)
- `Performance.xlsx` - Historical performance data (optional)

### Environment Variables:
- Python 3.8+ required
- MySQL database connection
- Ollama LLM service running locally

## 📈 Output Files

All output files are stored in the `output/` directory:

- `holdings_report.csv` - Current Robinhood holdings with analysis
- `llm_response_record.csv` - LLM sentiment analysis logs
- `Accuracy.csv` - Model performance metrics
- `trend_analysis_results.csv` - CAGR and trend analysis
- `perf_trans.csv` - Processed performance data

## 🚨 Security Notes

- All passwords are encrypted using Fernet encryption
- API keys should be kept secure and not committed to version control
- Database credentials are encrypted in config.json
- Use environment variables for production deployments

## 📋 Dependencies

See `requirements.txt` for full dependency list. Key libraries:
- `robin-stocks` - Robinhood API
- `pandas`, `numpy` - Data analysis
- `fastapi`, `uvicorn` - REST API
- `mysql-connector-python` - Database
- `yfinance` - Market data
- `cryptography` - Encryption
