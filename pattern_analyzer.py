"""
Pattern Analyzer Module
Analyzes stock data for patterns with >60% probability
"""

import pandas as pd
import numpy as np
from datetime import datetime
import os
import json


class PatternAnalyzer:
    def __init__(self, ticker, daily_data, minute_data=None, data_folder="data"):
        self.ticker = ticker.upper()
        self.daily_data = daily_data
        self.minute_data = minute_data
        self.data_folder = data_folder
        self.patterns_found = []
    
    def analyze_all_patterns(self):
        """Run all pattern analysis"""
        print(f"\n{'='*60}")
        print(f"PATTERN ANALYSIS FOR {self.ticker}")
        print(f"{'='*60}\n")
        
        # Analyze daily patterns
        if self.daily_data is not None and not self.daily_data.empty:
            self.analyze_daily_patterns()
        else:
            print("No daily data available for analysis")
        
        # Analyze minute patterns
        if self.minute_data is not None and not self.minute_data.empty:
            self.analyze_minute_patterns()
        
        # Save patterns to file
        if self.patterns_found:
            self.save_patterns()
            print(f"\n{'='*60}")
            print(f"FOUND {len(self.patterns_found)} PATTERN(S) WITH >60% PROBABILITY")
            print(f"{'='*60}")
        else:
            print(f"\n{'='*60}")
            print("NO PATTERNS FOUND WITH >60% PROBABILITY")
            print(f"{'='*60}")
        
        return self.patterns_found
    
    def analyze_daily_patterns(self):
        """Analyze daily data for patterns"""
        print("DAILY DATA PATTERNS:")
        print("-" * 60)
        
        df = self.daily_data.copy()
        
        # Validate required columns
        required_columns = ['Open', 'Close']
        missing = [col for col in required_columns if col not in df.columns]
        if missing:
            print(f"Error: Missing columns: {missing}")
            return
        
        # Add calculated columns
        df['Daily_Return'] = ((df['Close'] - df['Open']) / df['Open'] * 100)
        df['Is_Positive'] = df['Daily_Return'] > 0
        df['Weekday'] = pd.to_datetime(df.index).dayofweek
        df['Weekday_Name'] = pd.to_datetime(df.index).day_name()
        df['Month'] = pd.to_datetime(df.index).month
        df['Month_Name'] = pd.to_datetime(df.index).month_name()
        
        # Analyze patterns
        self._analyze_weekday_patterns(df)
        self._analyze_monthly_patterns(df)
        self._analyze_monthly_returns(df)
        self._analyze_consecutive_patterns(df)
        self._analyze_gap_patterns(df)
        self._analyze_week_of_month_patterns(df)
    
    def _analyze_weekday_patterns(self, df):
        """Pattern 1: Weekday performance"""
        weekday_stats = df.groupby('Weekday_Name').agg({
            'Is_Positive': ['sum', 'count', 'mean']
        })
        weekday_stats.columns = ['Positive_Days', 'Total_Days', 'Win_Rate']
        weekday_stats['Win_Rate'] = weekday_stats['Win_Rate'] * 100
        weekday_stats = weekday_stats.sort_values('Win_Rate', ascending=False)
        
        print("\n1. WEEKDAY PERFORMANCE (Open to Close):")
        print(weekday_stats.to_string())
        
        for day, row in weekday_stats.iterrows():
            if row['Win_Rate'] > 60 and row['Total_Days'] >= 20:
                pattern = {
                    'type': 'Weekday_Positive_Close',
                    'description': f"{day}s end positive {row['Win_Rate']:.1f}% of the time",
                    'probability': row['Win_Rate'],
                    'sample_size': int(row['Total_Days'])
                }
                self.patterns_found.append(pattern)
                print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
    
    def _analyze_monthly_patterns(self, df):
        """Pattern 2: Monthly performance"""
        month_stats = df.groupby('Month_Name').agg({
            'Is_Positive': ['sum', 'count', 'mean']
        })
        month_stats.columns = ['Positive_Days', 'Total_Days', 'Win_Rate']
        month_stats['Win_Rate'] = month_stats['Win_Rate'] * 100
        month_stats = month_stats.sort_values('Win_Rate', ascending=False)
        
        print("\n\n2. MONTHLY PERFORMANCE:")
        print(month_stats.to_string())
        
        for month, row in month_stats.iterrows():
            if row['Win_Rate'] > 60 and row['Total_Days'] >= 10:
                pattern = {
                    'type': 'Monthly_Positive_Close',
                    'description': f"{month} ends positive {row['Win_Rate']:.1f}% of the time",
                    'probability': row['Win_Rate'],
                    'sample_size': int(row['Total_Days'])
                }
                self.patterns_found.append(pattern)
                print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
    
    def _analyze_monthly_returns(self, df):
        """Pattern 3: Monthly average returns over multiple years"""
        # Calculate monthly returns (entire month performance)
        df_monthly = df.copy()
        df_monthly['Year'] = pd.to_datetime(df_monthly.index).year
        df_monthly['Month'] = pd.to_datetime(df_monthly.index).month
        df_monthly['Month_Name'] = pd.to_datetime(df_monthly.index).month_name()
        
        # Group by year and month to get monthly returns
        monthly_returns = []
        for (year, month), group in df_monthly.groupby(['Year', 'Month']):
            if len(group) >= 5:  # At least 5 trading days in the month
                month_open = group.iloc[0]['Open']
                month_close = group.iloc[-1]['Close']
                month_return = ((month_close - month_open) / month_open * 100)
                month_name = group.iloc[0]['Month_Name']
                monthly_returns.append({
                    'Year': year,
                    'Month': month,
                    'Month_Name': month_name,
                    'Return': month_return
                })
        
        if not monthly_returns:
            print("\n\n3. MONTHLY AVERAGE RETURNS: Insufficient data")
            return
        
        monthly_df = pd.DataFrame(monthly_returns)
        
        # Calculate statistics by month
        month_stats = monthly_df.groupby('Month_Name')['Return'].agg([
            'mean', 'median', 'std', 'count', 'min', 'max',
            lambda x: (x > 0).sum() / len(x) * 100  # Win rate
        ])
        month_stats.columns = ['Avg_Return', 'Median_Return', 'Std_Dev', 'Sample_Size', 'Min_Return', 'Max_Return', 'Win_Rate']
        
        # Sort by calendar order
        month_order = ['January', 'February', 'March', 'April', 'May', 'June',
                      'July', 'August', 'September', 'October', 'November', 'December']
        month_stats = month_stats.reindex([m for m in month_order if m in month_stats.index])
        
        print("\n\n3. MONTHLY AVERAGE RETURNS (10-Year Analysis):")
        print("="*80)
        print(f"{'Month':<12} {'Avg Return':<12} {'Median':<10} {'Win Rate':<10} {'Std Dev':<10} {'Sample':<8}")
        print("-"*80)
        
        for month, row in month_stats.iterrows():
            avg_return_str = f"{row['Avg_Return']:+.2f}%"
            median_str = f"{row['Median_Return']:+.2f}%"
            win_rate_str = f"{row['Win_Rate']:.1f}%"
            std_str = f"{row['Std_Dev']:.2f}%"
            
            print(f"{month:<12} {avg_return_str:<12} {median_str:<10} {win_rate_str:<10} {std_str:<10} {int(row['Sample_Size']):<8}")
        
        # Highlight best and worst months
        best_month = month_stats['Avg_Return'].idxmax()
        worst_month = month_stats['Avg_Return'].idxmin()
        
        print("\n" + "-"*80)
        print(f"Best performing month:  {best_month} (avg: {month_stats.loc[best_month, 'Avg_Return']:+.2f}%)")
        print(f"Worst performing month: {worst_month} (avg: {month_stats.loc[worst_month, 'Avg_Return']:+.2f}%)")
        
        # Find months with high win rate and positive returns
        strong_months = month_stats[
            (month_stats['Avg_Return'] > 2) & 
            (month_stats['Win_Rate'] > 60) & 
            (month_stats['Sample_Size'] >= 5)
        ]
        
        if not strong_months.empty:
            print("\n✓ STRONG MONTHS (Avg return >2% AND Win rate >60%):")
            for month, row in strong_months.iterrows():
                print(f"  • {month}: {row['Avg_Return']:+.2f}% average, {row['Win_Rate']:.1f}% win rate (n={int(row['Sample_Size'])})")
        
        # Years of data
        years_analyzed = monthly_df['Year'].nunique()
        date_range = f"{monthly_df['Year'].min()} - {monthly_df['Year'].max()}"
        print(f"\nAnalysis period: {date_range} ({years_analyzed} years)")
        
        # Check current month progress
        self._check_current_month_progress(df, month_stats)
    
    def _check_current_month_progress(self, df, month_stats):
        """Check if current month has achieved its historical average target"""
        from datetime import datetime
        
        current_date = datetime.now()
        current_month_name = current_date.strftime('%B')
        current_year = current_date.year
        current_month_num = current_date.month
        
        # Filter data for current month
        df_current = df.copy()
        df_current['Year'] = pd.to_datetime(df_current.index).year
        df_current['Month'] = pd.to_datetime(df_current.index).month
        
        current_month_data = df_current[
            (df_current['Year'] == current_year) & 
            (df_current['Month'] == current_month_num)
        ]
        
        if current_month_data.empty:
            print(f"\n{'='*80}")
            print(f"CURRENT MONTH PROGRESS: No data available for {current_month_name} {current_year}")
            return
        
        # Calculate current month performance so far
        month_start_price = current_month_data.iloc[0]['Open']
        month_current_price = current_month_data.iloc[-1]['Close']
        current_month_return = ((month_current_price - month_start_price) / month_start_price * 100)
        
        # Get historical average for this month
        if current_month_name not in month_stats.index:
            print(f"\n{'='*80}")
            print(f"CURRENT MONTH PROGRESS: Insufficient historical data for {current_month_name}")
            return
        
        historical_avg = month_stats.loc[current_month_name, 'Avg_Return']
        historical_median = month_stats.loc[current_month_name, 'Median_Return']
        historical_win_rate = month_stats.loc[current_month_name, 'Win_Rate']
        
        # Calculate progress metrics
        days_elapsed = len(current_month_data)
        days_in_month = current_date.day
        
        print(f"\n{'='*80}")
        print(f"CURRENT MONTH PROGRESS: {current_month_name} {current_year}")
        print("="*80)
        print(f"Historical {current_month_name} Average: {historical_avg:+.2f}%")
        print(f"Historical {current_month_name} Median:  {historical_median:+.2f}%")
        print(f"Historical {current_month_name} Win Rate: {historical_win_rate:.1f}%")
        print(f"\nCurrent Month Performance (MTD):")
        print(f"  Trading days elapsed: {days_elapsed}")
        print(f"  Month start price: ${month_start_price:.2f}")
        print(f"  Current price:     ${month_current_price:.2f}")
        print(f"  MTD Return:        {current_month_return:+.2f}%")
        
        # Compare to target
        difference = current_month_return - historical_avg
        percentage_of_target = (current_month_return / historical_avg * 100) if historical_avg != 0 else 0
        
        print(f"\nTarget Achievement:")
        if current_month_return >= historical_avg:
            print(f"  ✓ TARGET ACHIEVED!")
            print(f"  Current return ({current_month_return:+.2f}%) exceeds historical average ({historical_avg:+.2f}%)")
            print(f"  Outperformance: {difference:+.2f}% ({abs(difference/historical_avg*100):.1f}% above target)" if historical_avg != 0 else f"  Outperformance: {difference:+.2f}%")
        else:
            print(f"  ⚠ TARGET NOT YET ACHIEVED")
            print(f"  Current return ({current_month_return:+.2f}%) below historical average ({historical_avg:+.2f}%)")
            print(f"  Shortfall: {difference:.2f}% ({abs(difference/historical_avg*100):.1f}% below target)" if historical_avg != 0 else f"  Shortfall: {difference:.2f}%")
            
            # Calculate what's needed
            if historical_avg > 0:
                required_gain = ((1 + historical_avg/100) * month_start_price - month_current_price) / month_current_price * 100
                target_price = month_start_price * (1 + historical_avg/100)
                print(f"  Need {required_gain:+.2f}% gain from current price to reach target")
                print(f"  Target EOMonth price: ${target_price:.2f}")
        
        # Status message
        print(f"\nStatus:")
        if current_month_return > 0 and historical_avg > 0:
            if current_month_return >= historical_avg:
                print(f"  📈 {current_month_name} is performing ABOVE historical average")
            else:
                print(f"  📊 {current_month_name} is positive but BELOW historical average")
        elif current_month_return > 0 and historical_avg < 0:
            print(f"  📈 {current_month_name} is outperforming (positive vs negative historical average)")
        elif current_month_return < 0 and historical_avg > 0:
            print(f"  📉 {current_month_name} is underperforming (negative vs positive historical average)")
        else:
            print(f"  📉 {current_month_name} is negative (historical average also negative)")
    
    def _analyze_consecutive_patterns(self, df):
        """Pattern 3: Consecutive day patterns"""
        df['Prev_Day_Positive'] = df['Is_Positive'].shift(1)
        df_consecutive = df.dropna(subset=['Prev_Day_Positive'])
        
        if df_consecutive.empty:
            print("\n\n3. CONSECUTIVE DAY PATTERNS: Insufficient data")
            return
        
        consecutive_stats = df_consecutive.groupby('Prev_Day_Positive')['Is_Positive'].agg(['sum', 'count', 'mean'])
        consecutive_stats.columns = ['Positive_Days', 'Total_Days', 'Win_Rate']
        consecutive_stats['Win_Rate'] = consecutive_stats['Win_Rate'] * 100
        
        print("\n\n4. CONSECUTIVE DAY PATTERNS:")
        if True in consecutive_stats.index:
            print(f"After a positive day: {consecutive_stats.loc[True, 'Win_Rate']:.1f}% chance of another positive day (n={int(consecutive_stats.loc[True, 'Total_Days'])})")
        if False in consecutive_stats.index:
            print(f"After a negative day: {consecutive_stats.loc[False, 'Win_Rate']:.1f}% chance of positive day (n={int(consecutive_stats.loc[False, 'Total_Days'])})")
        
        for prev_day, row in consecutive_stats.iterrows():
            if row['Win_Rate'] > 60 and row['Total_Days'] >= 20:
                prev_day_str = "positive" if prev_day else "negative"
                pattern = {
                    'type': 'Consecutive_Day_Pattern',
                    'description': f"After a {prev_day_str} day, {row['Win_Rate']:.1f}% chance of positive close",
                    'probability': row['Win_Rate'],
                    'sample_size': int(row['Total_Days'])
                }
                self.patterns_found.append(pattern)
                print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
    
    def _analyze_gap_patterns(self, df):
        """Pattern 5: Gap up/down patterns"""
        df['Gap'] = ((df['Open'] - df['Close'].shift(1)) / df['Close'].shift(1) * 100)
        df['Gap_Direction'] = df['Gap'].apply(lambda x: 'Gap_Up' if x > 0.5 else ('Gap_Down' if x < -0.5 else 'Flat'))
        
        gap_stats = df.groupby('Gap_Direction')['Is_Positive'].agg(['sum', 'count', 'mean'])
        gap_stats.columns = ['Positive_Days', 'Total_Days', 'Win_Rate']
        gap_stats['Win_Rate'] = gap_stats['Win_Rate'] * 100
        
        print("\n\n5. GAP PATTERNS (>0.5% gap):")
        print(gap_stats.to_string())
        
        for gap_type, row in gap_stats.iterrows():
            if row['Win_Rate'] > 60 and row['Total_Days'] >= 10:
                pattern = {
                    'type': 'Gap_Pattern',
                    'description': f"After {gap_type}, {row['Win_Rate']:.1f}% chance of positive close",
                    'probability': row['Win_Rate'],
                    'sample_size': int(row['Total_Days'])
                }
                self.patterns_found.append(pattern)
                print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
    
    def _analyze_week_of_month_patterns(self, df):
        """Pattern 6: Week of month patterns"""
        df['Week_of_Month'] = (pd.to_datetime(df.index).day - 1) // 7 + 1
        df['Is_First_Week'] = df['Week_of_Month'] == 1
        df['Is_Last_Week'] = df['Week_of_Month'] >= 4
        
        first_week_rate = df[df['Is_First_Week']]['Is_Positive'].mean() * 100
        first_week_count = df[df['Is_First_Week']]['Is_Positive'].count()
        last_week_rate = df[df['Is_Last_Week']]['Is_Positive'].mean() * 100
        last_week_count = df[df['Is_Last_Week']]['Is_Positive'].count()
        
        print("\n\n6. WEEK OF MONTH PATTERNS:")
        print(f"First week of month: {first_week_rate:.1f}% positive (n={first_week_count})")
        print(f"Last week of month: {last_week_rate:.1f}% positive (n={last_week_count})")
        
        if first_week_rate > 60 and first_week_count >= 10:
            pattern = {
                'type': 'Week_of_Month',
                'description': f"First week of month: {first_week_rate:.1f}% positive close rate",
                'probability': first_week_rate,
                'sample_size': int(first_week_count)
            }
            self.patterns_found.append(pattern)
            print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
        
        if last_week_rate > 60 and last_week_count >= 10:
            pattern = {
                'type': 'Week_of_Month',
                'description': f"Last week of month: {last_week_rate:.1f}% positive close rate",
                'probability': last_week_rate,
                'sample_size': int(last_week_count)
            }
            self.patterns_found.append(pattern)
            print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
    
    def analyze_minute_patterns(self):
        """Analyze minute-level data patterns"""
        print("\n\n" + "="*60)
        print("MINUTE DATA PATTERNS:")
        print("-" * 60)
        
        df = self.minute_data.copy()
        
        if df.empty:
            print("No minute data available.")
            return
        
        # Add time-based columns
        df['Time'] = pd.to_datetime(df.index).time
        df['Hour'] = pd.to_datetime(df.index).hour
        df['Minute'] = pd.to_datetime(df.index).minute
        df['Weekday_Name'] = pd.to_datetime(df.index).day_name()
        df['Date'] = pd.to_datetime(df.index).date
        
        # Calculate daily open and close from minute data
        daily_summary = df.groupby('Date').agg({
            'Open': 'first',
            'Close': 'last'
        })
        daily_summary['Daily_Return'] = ((daily_summary['Close'] - daily_summary['Open']) / daily_summary['Open'] * 100)
        daily_summary['Is_Positive'] = daily_summary['Daily_Return'] > 0
        
        # Merge with minute data
        df['Date_Index'] = df['Date']
        df = df.merge(daily_summary[['Is_Positive']], left_on='Date_Index', right_index=True, how='left')
        
        if 'Is_Positive' not in df.columns or df['Is_Positive'].isna().all():
            print("Insufficient data for minute pattern analysis")
            return
        
        # Hour-based analysis
        hour_stats = df.groupby('Hour')['Is_Positive'].agg(['sum', 'count', 'mean'])
        hour_stats.columns = ['Positive_Days', 'Total_Samples', 'Win_Rate']
        hour_stats['Win_Rate'] = hour_stats['Win_Rate'] * 100
        
        print("\n1. HOURLY PATTERNS (correlation with daily positive close):")
        print(hour_stats.to_string())
        
        # First/Last hour analysis
        first_hour_data = df[df['Hour'] <= 10]
        last_hour_data = df[df['Hour'] >= 15]
        
        print(f"\n2. INTRADAY TIME PATTERNS:")
        if not first_hour_data.empty and not first_hour_data['Is_Positive'].isna().all():
            first_hour_rate = first_hour_data['Is_Positive'].mean() * 100
            first_hour_count = len(first_hour_data['Date'].unique())
            print(f"Days with activity in first hour: {first_hour_rate:.1f}% end positive (n={first_hour_count})")
        
        if not last_hour_data.empty and not last_hour_data['Is_Positive'].isna().all():
            last_hour_rate = last_hour_data['Is_Positive'].mean() * 100
            last_hour_count = len(last_hour_data['Date'].unique())
            print(f"Days with activity in last hour: {last_hour_rate:.1f}% end positive (n={last_hour_count})")
    
    def save_patterns(self):
        """Save found patterns to JSON file"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        pattern_file = os.path.join(self.data_folder, f"{self.ticker}_patterns_{timestamp}.json")
        
        output = {
            'ticker': self.ticker,
            'analysis_date': datetime.now().isoformat(),
            'patterns_found': self.patterns_found,
            'total_patterns': len(self.patterns_found)
        }
        
        with open(pattern_file, 'w') as f:
            json.dump(output, f, indent=2)
        
        print(f"\nPatterns saved to: {pattern_file}")


def analyze_stock_patterns(ticker, daily_data, minute_data=None, data_folder="data"):
    """
    Convenience function to analyze stock patterns
    
    Args:
        ticker: Stock/ETF ticker symbol
        daily_data: Daily price data as pandas DataFrame
        minute_data: Minute price data as pandas DataFrame (optional)
        data_folder: Folder to store pattern results
    
    Returns:
        List of patterns found
    """
    analyzer = PatternAnalyzer(ticker, daily_data, minute_data, data_folder)
    return analyzer.analyze_all_patterns()
