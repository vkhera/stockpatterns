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
