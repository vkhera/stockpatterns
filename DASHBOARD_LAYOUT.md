# Updated Dashboard Layout

## New Dashboard Chart Organization (3x2 Grid)

The `/dashboard` and `/indiadashboard` endpoints now display performance metrics in a 3x2 grid layout:

```
┌─────────────────────────────────────────────────────────────────────────┐
│                   {Group} ETFs Performance Analysis                      │
├─────────────────────────────────┬─────────────────────────────────────┤
│  1 Week Performance             │  2 Week Performance                 │
│  (Horizontal Bar Chart)         │  (Horizontal Bar Chart)             │
│  ► Shows last 7 days            │  ► Shows last 14 days               │
│    performance                  │    performance                      │
│  ► Color-coded: Red=Loss        │  ► Color-coded: Red=Loss            │
│    Green=Gain                   │    Green=Gain                       │
├─────────────────────────────────┼─────────────────────────────────────┤
│  3 Week Performance             │  1 Month Performance                │
│  (Horizontal Bar Chart)         │  (Horizontal Bar Chart)             │
│  ► Shows last 21 days           │  ► Shows last 30 days               │
│    performance                  │    performance                      │
│  ► Helps spot emerging trends   │  ► Standard monthly view            │
│    over 3 weeks                 │                                     │
├─────────────────────────────────┼─────────────────────────────────────┤
│  6 Month Performance            │  YTD Performance                    │
│  (Horizontal Bar Chart)         │  (Horizontal Bar Chart)             │
│  ► Shows last 182 days          │  ► Shows performance since Jan 1    │
│    performance                  │    of current year                  │
│  ► Longer-term trend            │  ► Year-to-date returns             │
└─────────────────────────────────┴─────────────────────────────────────┘
```

## Height Changes
- **Previous dashboard height**: 800px
- **New dashboard height**: 1200px
- **Reason**: Addition of third row with 2 more performance charts

## Chart Features (All Charts)
- **Type**: Horizontal bar chart
- **X-Axis**: Performance percentage (%)
- **Y-Axis**: ETF Ticker symbols
- **Data Labels**: Performance values displayed outside bars
- **Color Scale**: Red-Yellow-Green (RdYlGn) - Red=negative, Green=positive
- **Hover Info**: 
  - ETF Ticker
  - Full ETF Name
  - AUM (for main dashboard) or just name (for India dashboard)
  - Exact performance percentage

## Performance Metric Ordering
The charts are arranged to show a progression from short-term to long-term performance:

1. **1 Week** → Most recent/volatile
2. **2 Week** → Emerging pattern indicator
3. **3 Week** → Trend confirmation (is it holding for 3 weeks?)
4. **1 Month** → Established monthly trend
5. **6 Month** → Medium-term performance
6. **YTD** → Longest-term view

## Use Cases for Each Metric

| Metric | Use Case | Insight |
|--------|----------|---------|
| 1 Week | Immediate market reaction | Is this a one-off move? |
| 2 Week | Early trend detection | Is momentum starting? |
| 3 Week | Trend confirmation | Is the move holding? |
| 1 Month | Standard reporting period | Monthly established trend |
| 6 Month | Medium-term health | Quarterly business impact |
| YTD | Annual performance | How's the year going? |

## Comparative Analysis Example

**Scenario: ETF showing strong 1-week performance**

Looking across the row:
- If **1-week = +3.5%**, **2-week = +2.1%**, **3-week = +1.2%** → Recent spike, momentum fading
- If **1-week = +3.5%**, **2-week = +3.2%**, **3-week = +3.1%** → Consistent uptrend
- If **1-week = +3.5%**, **2-week = -1.0%**, **3-week = -2.5%** → Strong but isolated rally

This visual comparison makes it easy to identify:
- One-off movements
- Building trends
- Trend reversals
- Momentum changes

## CSV Column Order
In the generated CSV files, the performance columns appear in this sequence:
```
ETF_Ticker, ETF_Name, Group, AUM, AUM_Billions,
1_Week_Performance_%,        # NEW: Existing
2_Week_Performance_%,        # NEW: Recently Added
3_Week_Performance_%,        # NEW: Recently Added
1_Month_Performance_%,       # Existing
6_Month_Performance_%,       # Existing
YTD_Performance_%,          # Existing
Trend_SMA, ...
```

## Responsive Design
- Charts maintain horizontal bar format for optimal readability
- Text labels show outside bars to prevent overlap
- ETF tickers remain visible even with many holdings per group
- Grid automatically organizes 2 columns × 3 rows

## Performance Impact
- Slightly larger page size due to additional charts
- Load time increase is minimal (additional data per chart is small)
- Rendering time increases proportionally with chart count
- Mobile responsiveness maintained (charts stack vertically if needed)
