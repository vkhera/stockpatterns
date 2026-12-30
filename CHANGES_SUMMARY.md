# Changes Summary: Added 2-Week and 3-Week Performance Metrics

## Overview
Added 2-week and 3-week performance metrics to the ETF performance analysis across all relevant files. This allows users to identify if ETF performance is a one-off anomaly for just the last week or part of an emerging trend over the past 2-3 weeks.

## Files Modified

### 1. **leveraged_etf_analysis.py**
**Changes in `analyze_etf()` function (around line 1067)**
- Added calculation for 2-week performance: `two_week_perf = get_etf_performance(ticker, 14)`
- Added calculation for 3-week performance: `three_week_perf = get_etf_performance(ticker, 21)`
- Added new fields to the returned dictionary:
  - `"2_Week_Performance_%": two_week_perf`
  - `"3_Week_Performance_%": three_week_perf`

**Before:**
```python
week_perf = get_etf_performance(ticker, 7)
month_perf = get_etf_performance(ticker, 30)
...
return {
    "1_Week_Performance_%": week_perf,
    "1_Month_Performance_%": month_perf,
    ...
}
```

**After:**
```python
week_perf = get_etf_performance(ticker, 7)
two_week_perf = get_etf_performance(ticker, 14)
three_week_perf = get_etf_performance(ticker, 21)
month_perf = get_etf_performance(ticker, 30)
...
return {
    "1_Week_Performance_%": week_perf,
    "2_Week_Performance_%": two_week_perf,
    "3_Week_Performance_%": three_week_perf,
    "1_Month_Performance_%": month_perf,
    ...
}
```

### 2. **indian_etf_analysis.py**
**Changes in `analyze_indian_etfs()` function (around line 1032)**
- Added calculation for 2-week performance: `two_week_perf = get_return(ticker, now - timedelta(days=14), now)`
- Added calculation for 3-week performance: `three_week_perf = get_return(ticker, now - timedelta(days=21), now)`
- Added new fields to the results dictionary:
  - `"2_Week_Performance_%": round_value(two_week_perf)`
  - `"3_Week_Performance_%": round_value(three_week_perf)`

### 3. **etf_performance_service.py**
**Changes in `_normalize_etf_dataframe()` function (around line 179)**
- Added two new columns to numeric normalization:
  - `"2_Week_Performance_%"`
  - `"3_Week_Performance_%"`

**Changes in `/dashboard` endpoint (around line 850)**
- Updated subplot grid from 2x2 to 3x2 to show 6 performance metrics
- Added new subplot for 2-Week Performance
- Added new subplot for 3-Week Performance
- Increased chart height from 800px to 1200px to accommodate additional row
- Charts now display in this order:
  1. 1 Week Performance (Row 1, Col 1)
  2. 2 Week Performance (Row 1, Col 2)
  3. 3 Week Performance (Row 2, Col 1)
  4. 1 Month Performance (Row 2, Col 2)
  5. 6 Month Performance (Row 3, Col 1)
  6. YTD Performance (Row 3, Col 2)

**Changes in `/indiadashboard` endpoint (around line 1270)**
- Same updates as `/dashboard` endpoint
- Updated subplot grid from 2x2 to 3x2
- Increased chart height from 800px to 1200px
- Added 2-Week and 3-Week Performance charts

## CSV Output Changes
Both `recent-etf-performance-{ddmmyyyy}.csv` and `india_etf_performance_{ddmmyyyy}.csv` files will now include the new columns:
- `2_Week_Performance_%`
- `3_Week_Performance_%`

These columns will appear between the `1_Week_Performance_%` and `1_Month_Performance_%` columns.

## Benefits
1. **Trend Detection**: Users can now distinguish between random weekly volatility and emerging trends
2. **Performance Analysis**: View performance trajectory over 1, 2, 3 weeks, and 1 month to identify patterns
3. **Decision Making**: Better informed investment decisions with multi-week trend visibility
4. **Data Completeness**: Each CSV export now contains more comprehensive performance data

## Backward Compatibility
- The API still supports filtering and querying by existing columns
- All existing endpoints remain functional
- The changes are additive and don't modify existing columns

## Testing Recommendations
1. Run the ETF analysis scripts to generate new CSV files with the new columns
2. Verify the `/dashboard` endpoint displays all 6 performance charts correctly
3. Verify the `/indiadashboard` endpoint displays all 6 performance charts correctly
4. Check that the CSV files contain the new columns with correct values
5. Verify that the JSON API endpoints return the new performance metrics
