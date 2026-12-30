# Technical Implementation Details: 2-Week & 3-Week Performance Metrics

## Overview
This document provides technical details about the implementation of 2-week and 3-week performance metrics across the ETF analysis system.

## 1. Data Generation Layer

### File: leveraged_etf_analysis.py
**Function**: `analyze_etf()` (Line ~1067)

**Implementation**:
```python
def analyze_etf(ticker, group):
    """Helper function to analyze a single ETF with all metrics"""
    print(f"  Analyzing {ticker}...")
    
    # Get performance metrics - NOW INCLUDES 2-WEEK AND 3-WEEK
    week_perf = get_etf_performance(ticker, 7)      # 1 Week: 7 days
    two_week_perf = get_etf_performance(ticker, 14) # 2 Weeks: 14 days (NEW)
    three_week_perf = get_etf_performance(ticker, 21)# 3 Weeks: 21 days (NEW)
    month_perf = get_etf_performance(ticker, 30)    # 1 Month: 30 days
    six_month_perf = get_etf_performance(ticker, 182)
    ytd_perf = get_ytd_return(ticker)
    
    # ... rest of implementation
```

**Output Dataset**: CSV file `recent-etf-performance-{ddmmyyyy}.csv`
- New columns added between 1-week and 1-month columns
- Values are percentages (rounded to 2 decimal places)
- NULL values handled gracefully

### File: indian_etf_analysis.py
**Function**: `analyze_indian_etfs()` (Line ~1032)

**Implementation**:
```python
# Within the analysis loop
week_perf = get_return(ticker, now - timedelta(days=7), now)
two_week_perf = get_return(ticker, now - timedelta(days=14), now)   # NEW
three_week_perf = get_return(ticker, now - timedelta(days=21), now) # NEW
month_perf = get_return(ticker, now - timedelta(days=30), now)
# ... rest of implementation

all_results.append({
    "ETF_Ticker": ticker,
    "ETF_Name": etf_name,
    "Group": group,
    "1_Week_Performance_%": round_value(week_perf),
    "2_Week_Performance_%": round_value(two_week_perf),     # NEW
    "3_Week_Performance_%": round_value(three_week_perf),   # NEW
    "1_Month_Performance_%": round_value(month_perf),
    # ... other fields
})
```

**Output Dataset**: CSV file `india_etf_performance_{ddmmyyyy}.csv`

## 2. Data Normalization Layer

### File: etf_performance_service.py
**Function**: `_normalize_etf_dataframe()` (Line ~179)

**Purpose**: Ensure numeric columns are properly converted and NULL values handled

**Implementation**:
```python
def _normalize_etf_dataframe(df):
    numeric_cols = [
        "1_Week_Performance_%",
        "2_Week_Performance_%",        # NEW
        "3_Week_Performance_%",        # NEW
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
```

**Key Points**:
- Uses `pd.to_numeric()` with `errors="coerce"` to handle invalid values
- Automatically converts strings to floats
- Invalid values become NaN (then displayed as None in JSON)
- Ensures consistent data types across all numeric columns

## 3. Presentation Layer - Main Dashboard

### File: etf_performance_service.py
**Route**: `@app.get("/dashboard")` (Line ~826)

**Dashboard Structure - Previous (2x2 grid)**:
```
Row 1: [1 Week] [1 Month]
Row 2: [6 Month] [YTD]
```

**Dashboard Structure - New (3x2 grid)**:
```
Row 1: [1 Week] [2 Week]
Row 2: [3 Week] [1 Month]
Row 3: [6 Month] [YTD]
```

**Height Adjustment**:
- Previous: `height=800`
- New: `height=1200`
- Rationale: 3 rows need 50% more vertical space

**Chart Details**:
Each subplot is a horizontal bar chart with:
- **X-axis**: Performance percentage
- **Y-axis**: ETF Tickers (automatically selected: top 15 + bottom 10 if > 25 ETFs)
- **Color Scale**: RdYlGn (Red-Yellow-Green)
- **Value Labels**: Displayed outside bars for readability
- **Hover Template**: Shows ETF name, ticker, AUM, and exact percentage

**Code Example - 2-Week Chart**:
```python
fig.add_trace(
    go.Bar(
        y=group_data['ETF_Ticker'],
        x=group_data['2_Week_Performance_%'],  # NEW COLUMN
        orientation='h',
        name='2 Week',
        marker=dict(color=group_data['2_Week_Performance_%'], 
                   colorscale='RdYlGn',
                   showscale=False),
        text=group_data['2_Week_Performance_%'].round(2),
        textposition='outside',
        customdata=customdata,
        hovertemplate='<b>%{y}</b><br>%{customdata[0]}<br>AUM: %{customdata[1]}<br>Performance: %{x:.2f}%<extra></extra>'
    ),
    row=1, col=2  # Position in 3x2 grid
)
```

## 4. Presentation Layer - India Dashboard

### File: etf_performance_service.py
**Route**: `@app.get("/indiadashboard")` (Line ~1207)

**Changes**: Identical to main dashboard
- Same 3x2 grid layout
- Same height (1200px)
- Same 6 performance metrics
- Note: India dashboard doesn't have AUM data, so hover shows only ETF name

**Code Implementation**:
- Customdata adjusted for India data (no AUM field):
  ```python
  customdata = np.column_stack((group_data['ETF_Name'],))
  ```
- Hover template simplified:
  ```python
  hovertemplate='<b>%{y}</b><br>%{customdata[0]}<br>Performance: %{x:.2f}%<extra></extra>'
  ```

## 5. Data Flow Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  1. Data Generation                                             │
│     ├─ leveraged_etf_analysis.analyze_all_etfs()              │
│     │   └─ Calls get_etf_performance(ticker, 7/14/21/30/182)  │
│     └─ indian_etf_analysis.analyze_indian_etfs()              │
│         └─ Calls get_return(ticker, start_date, end_date)     │
│                                                                 │
│  ↓                                                              │
│                                                                 │
│  2. CSV Storage                                                │
│     ├─ recent-etf-performance-{ddmmyyyy}.csv                  │
│     │   (Leveraged, Country, Sector, Subsector, Thematic)     │
│     └─ india_etf_performance_{ddmmyyyy}.csv                   │
│                                                                 │
│  ↓                                                              │
│                                                                 │
│  3. Data Loading (etf_performance_service)                     │
│     ├─ load_etf_data()                                         │
│     │   └─ _load_latest_csv_dataset()                          │
│     ├─ _normalize_etf_dataframe()  ← NEW columns here          │
│     └─ load_india_etf_data()                                   │
│                                                                 │
│  ↓                                                              │
│                                                                 │
│  4. Presentation                                               │
│     ├─ /dashboard endpoint                                     │
│     │   └─ Renders 3x2 grid with 6 performance charts         │
│     └─ /indiadashboard endpoint                               │
│         └─ Renders 3x2 grid with 6 performance charts         │
│                                                                 │
│  ↓                                                              │
│                                                                 │
│  5. Browser Display                                            │
│     └─ Interactive Plotly charts with hover details           │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

## 6. Performance Calculation Formulas

### For leveraged_etf_analysis.py:
```python
def get_etf_performance(ticker, days):
    now = datetime.now()
    start = now - timedelta(days=days)
    data = get_price_history(ticker, start=start, end=now)
    
    start_price = data["Close"].iloc[0]
    end_price = data["Close"].iloc[-1]
    
    # Formula: ((End - Start) / Start) * 100
    return (end_price - start_price) / start_price * 100
```

### For indian_etf_analysis.py:
```python
def get_return(ticker, start_date, end_date):
    start_price = get_price_at_date(ticker, start_date)
    end_price = get_price_at_date(ticker, end_date)
    
    # Formula: ((End - Start) / Start) * 100
    return ((end_price - start_price) / start_price) * 100
```

## 7. API Endpoints

### GET /api/etf-performance
Returns JSON with new columns:
```json
{
  "data": [
    {
      "ETF_Ticker": "SPY",
      "ETF_Name": "SPDR S&P 500 ETF Trust",
      "Group": "Sector",
      "AUM": "$435.2B",
      "1_Week_Performance_%": 2.5,
      "2_Week_Performance_%": 3.1,
      "3_Week_Performance_%": 2.8,
      "1_Month_Performance_%": 4.2,
      "6_Month_Performance_%": 15.3,
      "YTD_Performance_%": 18.5
    },
    ...
  ]
}
```

### GET /api/top-etfs?n=10&period=1-week
Still works as before, now with more data available for filtering

## 8. Testing Checklist

- [ ] Run `python leveraged_etf_analysis.py` and verify CSV contains new columns
- [ ] Run `python indian_etf_analysis.py` and verify CSV contains new columns
- [ ] Check CSV file header: should have 2_Week_Performance_% and 3_Week_Performance_%
- [ ] Visit `/dashboard` endpoint and verify 3x2 grid displays correctly
- [ ] Visit `/indiadashboard` endpoint and verify 3x2 grid displays correctly
- [ ] Hover over bars to verify tooltip shows correct values
- [ ] Check JSON API response includes new columns
- [ ] Verify color scaling works correctly (Red=negative, Green=positive)
- [ ] Verify text labels don't overlap with bars
- [ ] Check performance on different screen sizes

## 9. Backward Compatibility

✅ **All existing functionality preserved**:
- Existing column names unchanged
- API contracts unchanged (only new fields added)
- Database queries still work
- CSV exports still readable by existing tools
- Previous API responses still valid, now with additional fields

## 10. Future Enhancements

Possible future additions:
- 4-week performance metric
- 10-day performance for more granular tracking
- Performance momentum calculations (change in performance over time)
- Volatility metrics for the new time periods
- Comparative analysis across time periods (1-week vs 2-week momentum)
