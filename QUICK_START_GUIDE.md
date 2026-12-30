# Quick Start Guide: 2-Week & 3-Week Performance Metrics

## What Changed?

✅ Added **2-week** and **3-week** performance metrics to the ETF analysis system
✅ Updated dashboards to show **6 performance charts** instead of 4
✅ Now you can see if ETF performance is a trend or a one-off event

## Modified Files

| File | Changes |
|------|---------|
| `leveraged_etf_analysis.py` | Added 2-week and 3-week performance calculation |
| `indian_etf_analysis.py` | Added 2-week and 3-week performance calculation |
| `etf_performance_service.py` | Added columns to normalization + updated dashboards |

## CSV Output Changes

Generated CSV files now include these **new columns**:
- `2_Week_Performance_%` (between 1-week and 1-month)
- `3_Week_Performance_%` (between 1-week and 1-month)

**Files affected**:
- `recent-etf-performance-{ddmmyyyy}.csv`
- `india_etf_performance_{ddmmyyyy}.csv`

## Dashboard Changes

### Before (2×2 Grid - 800px height)
```
1 Week        | 1 Month
6 Month       | YTD
```

### After (3×2 Grid - 1200px height)
```
1 Week        | 2 Week
3 Week        | 1 Month
6 Month       | YTD
```

## How to Use

### 1. Generate Fresh Data
```bash
# Update ETF performance data
python leveraged_etf_analysis.py

# Update India ETF performance data
python indian_etf_analysis.py
```

### 2. View the Dashboard
Open in browser:
- **Main Dashboard**: `http://localhost:8000/dashboard`
- **India Dashboard**: `http://localhost:8000/indiadashboard`

### 3. Check the Data
The CSV files in `./output/` now contain the new columns:
- `recent-etf-performance-*.csv`
- `india_etf_performance_*.csv`

### 4. Query the API
```bash
# Get all ETF data with new columns
curl http://localhost:8000/api/etf-performance

# Get top 10 ETFs
curl "http://localhost:8000/api/top-etfs?n=10"
```

## Reading the Charts

Look across the 3-week row of charts to spot trends:

### Example 1: One-off Rally
```
1 Week: +3.5%  →  2 Week: +2.1%  →  3 Week: +1.2%
❌ Performance is FADING - this was a temporary spike
```

### Example 2: Emerging Trend
```
1 Week: +2.5%  →  2 Week: +2.8%  →  3 Week: +3.2%
✅ Performance is ACCELERATING - trend is strengthening
```

### Example 3: Consistent Growth
```
1 Week: +2.5%  →  2 Week: +2.4%  →  3 Week: +2.6%
✅ Performance is STEADY - consistent uptrend
```

## Interpretation Guide

| Pattern | Meaning | Action |
|---------|---------|--------|
| 1W > 2W > 3W (declining) | Momentum fading | Monitor closely |
| 1W < 2W < 3W (increasing) | Momentum building | Strong signal |
| 1W ≈ 2W ≈ 3W (consistent) | Steady trend | Reliable data |
| 1W + 2W + (3W flat) | Reversal starting | Watch for confirmation |
| 1W - 2W - (3W worsening) | Accelerating decline | Risk indicator |

## Key Metrics Comparison

| When You Want | Use This Chart |
|---|---|
| Latest market reaction | 1 Week |
| Early trend signal | 2 Week |
| **Trend confirmation** | **3 Week** ← NEW |
| Month established trend | 1 Month |
| Quarterly performance | 6 Month |
| Annual returns | YTD |

## Common Questions

**Q: Why 2-week and 3-week?**
A: To identify if a 1-week move is an isolated event or the start of a trend. By week 3, patterns become clearer.

**Q: Do I need to change anything in my code?**
A: No! The changes are backward compatible. All existing features work as before.

**Q: Will old CSV files still work?**
A: Yes! Existing columns are unchanged. New columns are just added to the end.

**Q: How often does the data update?**
A: Depends on your cron jobs. Typically daily or on-demand when you run the scripts.

**Q: Can I see the new columns in the JSON API?**
A: Yes! Query `/api/etf-performance` to see all data including new 2-week and 3-week metrics.

## Troubleshooting

### Dashboard shows only 4 charts
- **Solution**: The CSS or chart height might be caching. Clear browser cache and reload.

### New columns missing from CSV
- **Solution**: Make sure you regenerated the CSV using the updated scripts, not from an old cached file.

### "2_Week_Performance_% not found" error
- **Solution**: This means the normalization skipped the new columns. Check if columns exist in the CSV.

### Numbers look wrong
- **Solution**: Performance is calculated as `(end_price - start_price) / start_price * 100`. Check the date range.

## Documentation Files

📄 **CHANGES_SUMMARY.md** - What was changed and where
📄 **DASHBOARD_LAYOUT.md** - Visual layout and use cases
📄 **IMPLEMENTATION_DETAILS.md** - Technical deep dive
📄 **QUICK_START_GUIDE.md** - This file!

## Next Steps

1. ✅ Run the analysis scripts to generate new CSV data
2. ✅ Open `/dashboard` in your browser
3. ✅ Compare 1-week, 2-week, and 3-week performance
4. ✅ Identify trends vs one-off movements
5. ✅ Use insights for investment decisions

## Support

For issues or questions:
1. Check the IMPLEMENTATION_DETAILS.md for technical info
2. Review DASHBOARD_LAYOUT.md for visual reference
3. Check data in the CSV files directly
4. Verify scripts ran successfully with no errors

---

**Version**: 1.1.0
**Updated**: 2026-12-29
**New Features**: 2-week and 3-week performance metrics
