import yfinance as yf
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import os
import json

class StockAnalyzer:
    def __init__(self, ticker):
        self.ticker = ticker.upper()
        self.data_folder = "data"
        self.minute_data = None
        self.daily_data = None
        
        # Create data folder if it doesn't exist
        if not os.path.exists(self.data_folder):
            os.makedirs(self.data_folder)
    
    def fetch_data(self):
        """
        Fetch stock data using yfinance (free API).
        Note: Minute data is limited to ~7-30 days, so we fetch daily data for 2+ years.
        """
        print(f"\nFetching data for {self.ticker}...")
        
        # Fetch daily data for 2 years (more reliable for pattern analysis)
        end_date = datetime.now()
        start_date = end_date - timedelta(days=730)  # 2 years
        
        print(f"Downloading daily data from {start_date.date()} to {end_date.date()}...")
        self.daily_data = yf.download(self.ticker, start=start_date, end=end_date, progress=False)
        
        # Handle multi-level columns (happens with single ticker downloads sometimes)
        if isinstance(self.daily_data.columns, pd.MultiIndex):
            self.daily_data.columns = self.daily_data.columns.get_level_values(0)
        
        # Validate data
        if self.daily_data.empty:
            print(f"Error: No data returned for {self.ticker}")
            return None, None
        
        # Try to fetch minute data (limited history, typically 7-30 days)
        try:
            print(f"Downloading minute data (last 30 days)...")
            self.minute_data = yf.download(self.ticker, period="30d", interval="1m", progress=False)
            
            # Handle multi-level columns for minute data too
            if isinstance(self.minute_data.columns, pd.MultiIndex):
                self.minute_data.columns = self.minute_data.columns.get_level_values(0)
        except Exception as e:
            print(f"Could not fetch minute data: {e}")
            self.minute_data = None
        
        # Save data to files
        self.save_data()
        
        return self.daily_data, self.minute_data
    
    def save_data(self):
        """Save fetched data to CSV files in data folder"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        if self.daily_data is not None and not self.daily_data.empty:
            daily_file = os.path.join(self.data_folder, f"{self.ticker}_daily_{timestamp}.csv")
            self.daily_data.to_csv(daily_file)
            print(f"Daily data saved to: {daily_file}")
        
        if self.minute_data is not None and not self.minute_data.empty:
            minute_file = os.path.join(self.data_folder, f"{self.ticker}_minute_{timestamp}.csv")
            self.minute_data.to_csv(minute_file)
            print(f"Minute data saved to: {minute_file}")
    
    def analyze_patterns(self):
        """Analyze data for patterns with >75% probability"""
        print(f"\n{'='*60}")
        print(f"PATTERN ANALYSIS FOR {self.ticker}")
        print(f"{'='*60}\n")
        
        patterns_found = []
        
        # Analyze daily data
        if self.daily_data is not None and not self.daily_data.empty:
            patterns_found.extend(self.analyze_daily_patterns())
        
        # Analyze minute data
        if self.minute_data is not None and not self.minute_data.empty:
            patterns_found.extend(self.analyze_minute_patterns())
        
        # Save patterns to JSON file
        if patterns_found:
            self.save_patterns(patterns_found)
        else:
            print("No patterns found with >75% probability.")
        
        return patterns_found
    
    def analyze_daily_patterns(self):
        """Analyze daily data for patterns"""
        print("DAILY DATA PATTERNS:")
        print("-" * 60)
        
        patterns = []
        df = self.daily_data.copy()
        
        # Validate required columns exist
        required_columns = ['Open', 'Close']
        missing_columns = [col for col in required_columns if col not in df.columns]
        if missing_columns:
            print(f"Error: Missing required columns: {missing_columns}")
            print(f"Available columns: {list(df.columns)}")
            return patterns
        
        # Add useful columns
        df['Daily_Return'] = ((df['Close'] - df['Open']) / df['Open'] * 100)
        df['Is_Positive'] = df['Daily_Return'] > 0
        df['Weekday'] = pd.to_datetime(df.index).dayofweek
        df['Weekday_Name'] = pd.to_datetime(df.index).day_name()
        df['Month'] = pd.to_datetime(df.index).month
        df['Month_Name'] = pd.to_datetime(df.index).month_name()
        df['Week_of_Year'] = pd.to_datetime(df.index).isocalendar().week
        
        # Pattern 1: Weekday performance
        weekday_stats = df.groupby('Weekday_Name').agg({
            'Is_Positive': ['sum', 'count', 'mean']
        })
        weekday_stats.columns = ['Positive_Days', 'Total_Days', 'Win_Rate']
        weekday_stats['Win_Rate'] = weekday_stats['Win_Rate'] * 100
        weekday_stats = weekday_stats.sort_values('Win_Rate', ascending=False)
        
        print("\n1. WEEKDAY PERFORMANCE (Open to Close):")
        print(weekday_stats.to_string())
        
        for day, row in weekday_stats.iterrows():
            if row['Win_Rate'] > 75 and row['Total_Days'] >= 20:
                pattern = {
                    'type': 'Weekday_Positive_Close',
                    'description': f"{day}s end positive {row['Win_Rate']:.1f}% of the time",
                    'probability': row['Win_Rate'],
                    'sample_size': int(row['Total_Days'])
                }
                patterns.append(pattern)
                print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
        
        # Pattern 2: Month performance
        month_stats = df.groupby('Month_Name').agg({
            'Is_Positive': ['sum', 'count', 'mean']
        })
        month_stats.columns = ['Positive_Days', 'Total_Days', 'Win_Rate']
        month_stats['Win_Rate'] = month_stats['Win_Rate'] * 100
        month_stats = month_stats.sort_values('Win_Rate', ascending=False)
        
        print("\n\n2. MONTHLY PERFORMANCE:")
        print(month_stats.to_string())
        
        for month, row in month_stats.iterrows():
            if row['Win_Rate'] > 75 and row['Total_Days'] >= 10:
                pattern = {
                    'type': 'Monthly_Positive_Close',
                    'description': f"{month} ends positive {row['Win_Rate']:.1f}% of the time",
                    'probability': row['Win_Rate'],
                    'sample_size': int(row['Total_Days'])
                }
                patterns.append(pattern)
                print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
        
        # Pattern 3: Consecutive days pattern
        df['Prev_Day_Positive'] = df['Is_Positive'].shift(1)
        df_consecutive = df.dropna(subset=['Prev_Day_Positive'])  # Remove first row with NaN
        
        if not df_consecutive.empty:
            consecutive_stats = df_consecutive.groupby('Prev_Day_Positive')['Is_Positive'].agg(['sum', 'count', 'mean'])
            consecutive_stats.columns = ['Positive_Days', 'Total_Days', 'Win_Rate']
            consecutive_stats['Win_Rate'] = consecutive_stats['Win_Rate'] * 100
            
            print("\n\n3. CONSECUTIVE DAY PATTERNS:")
            if True in consecutive_stats.index:
                print("After a positive day:", f"{consecutive_stats.loc[True, 'Win_Rate']:.1f}% chance of another positive day (n={int(consecutive_stats.loc[True, 'Total_Days'])})")
            if False in consecutive_stats.index:
                print("After a negative day:", f"{consecutive_stats.loc[False, 'Win_Rate']:.1f}% chance of positive day (n={int(consecutive_stats.loc[False, 'Total_Days'])})")
            
            for prev_day, row in consecutive_stats.iterrows():
                if row['Win_Rate'] > 75 and row['Total_Days'] >= 20:
                    prev_day_str = "positive" if prev_day else "negative"
                    pattern = {
                        'type': 'Consecutive_Day_Pattern',
                        'description': f"After a {prev_day_str} day, {row['Win_Rate']:.1f}% chance of positive close",
                        'probability': row['Win_Rate'],
                        'sample_size': int(row['Total_Days'])
                    }
                    patterns.append(pattern)
                    print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
        
        # Pattern 4: Gap up/down analysis
        df['Gap'] = ((df['Open'] - df['Close'].shift(1)) / df['Close'].shift(1) * 100)
        df['Gap_Direction'] = df['Gap'].apply(lambda x: 'Gap_Up' if x > 0.5 else ('Gap_Down' if x < -0.5 else 'Flat'))
        
        gap_stats = df.groupby('Gap_Direction')['Is_Positive'].agg(['sum', 'count', 'mean'])
        gap_stats.columns = ['Positive_Days', 'Total_Days', 'Win_Rate']
        gap_stats['Win_Rate'] = gap_stats['Win_Rate'] * 100
        
        print("\n\n4. GAP PATTERNS (>0.5% gap):")
        print(gap_stats.to_string())
        
        for gap_type, row in gap_stats.iterrows():
            if row['Win_Rate'] > 75 and row['Total_Days'] >= 10:
                pattern = {
                    'type': 'Gap_Pattern',
                    'description': f"After {gap_type}, {row['Win_Rate']:.1f}% chance of positive close",
                    'probability': row['Win_Rate'],
                    'sample_size': int(row['Total_Days'])
                }
                patterns.append(pattern)
                print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
        
        # Pattern 5: First/Last week of month
        df['Week_of_Month'] = (pd.to_datetime(df.index).day - 1) // 7 + 1
        df['Is_First_Week'] = df['Week_of_Month'] == 1
        df['Is_Last_Week'] = df['Week_of_Month'] >= 4
        
        first_week_rate = df[df['Is_First_Week']]['Is_Positive'].mean() * 100
        first_week_count = df[df['Is_First_Week']]['Is_Positive'].count()
        last_week_rate = df[df['Is_Last_Week']]['Is_Positive'].mean() * 100
        last_week_count = df[df['Is_Last_Week']]['Is_Positive'].count()
        
        print("\n\n5. WEEK OF MONTH PATTERNS:")
        print(f"First week of month: {first_week_rate:.1f}% positive (n={first_week_count})")
        print(f"Last week of month: {last_week_rate:.1f}% positive (n={last_week_count})")
        
        if first_week_rate > 75 and first_week_count >= 10:
            pattern = {
                'type': 'Week_of_Month',
                'description': f"First week of month: {first_week_rate:.1f}% positive close rate",
                'probability': first_week_rate,
                'sample_size': int(first_week_count)
            }
            patterns.append(pattern)
            print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
        
        if last_week_rate > 75 and last_week_count >= 10:
            pattern = {
                'type': 'Week_of_Month',
                'description': f"Last week of month: {last_week_rate:.1f}% positive close rate",
                'probability': last_week_rate,
                'sample_size': int(last_week_count)
            }
            patterns.append(pattern)
            print(f"\n✓ PATTERN FOUND: {pattern['description']} (n={pattern['sample_size']})")
        
        return patterns
    
    def analyze_minute_patterns(self):
        """Analyze minute data for intraday patterns"""
        print("\n\n" + "="*60)
        print("MINUTE DATA PATTERNS:")
        print("-" * 60)
        
        patterns = []
        df = self.minute_data.copy()
        
        if df.empty:
            print("No minute data available.")
            return patterns
        
        # Add time-based columns
        df['Time'] = pd.to_datetime(df.index).time
        df['Hour'] = pd.to_datetime(df.index).hour
        df['Minute'] = pd.to_datetime(df.index).minute
        df['Weekday_Name'] = pd.to_datetime(df.index).day_name()
        
        # Group by trading day
        df['Date'] = pd.to_datetime(df.index).date
        
        # Calculate daily open and close from minute data
        daily_summary = df.groupby('Date').agg({
            'Open': 'first',
            'Close': 'last'
        })
        daily_summary['Daily_Return'] = ((daily_summary['Close'] - daily_summary['Open']) / daily_summary['Open'] * 100)
        daily_summary['Is_Positive'] = daily_summary['Daily_Return'] > 0
        
        # Pattern 1: Hour of day performance
        df['Date_Index'] = df['Date']
        df = df.merge(daily_summary[['Is_Positive']], left_on='Date_Index', right_index=True, how='left')
        
        if 'Is_Positive' in df.columns and not df['Is_Positive'].isna().all():
            hour_stats = df.groupby('Hour')['Is_Positive'].agg(['sum', 'count', 'mean'])
            hour_stats.columns = ['Positive_Days', 'Total_Samples', 'Win_Rate']
            hour_stats['Win_Rate'] = hour_stats['Win_Rate'] * 100
            
            print("\n1. HOURLY PATTERNS (correlation with daily positive close):")
            print(hour_stats.to_string())
        else:
            print("\n1. HOURLY PATTERNS: Insufficient data for analysis")
        
        # Pattern 2: First/Last hour analysis
        if 'Is_Positive' in df.columns:
            first_hour_data = df[df['Hour'] <= 10]  # First hour (9:30-10:30)
            last_hour_data = df[df['Hour'] >= 15]   # Last hour (3:00-4:00)
            
            print(f"\n2. INTRADAY TIME PATTERNS:")
            if not first_hour_data.empty and not first_hour_data['Is_Positive'].isna().all():
                first_hour_rate = first_hour_data['Is_Positive'].mean() * 100
                first_hour_count = len(first_hour_data['Date'].unique())
                print(f"Days with activity in first hour: {first_hour_rate:.1f}% end positive (n={first_hour_count})")
            
            if not last_hour_data.empty and not last_hour_data['Is_Positive'].isna().all():
                last_hour_rate = last_hour_data['Is_Positive'].mean() * 100
                last_hour_count = len(last_hour_data['Date'].unique())
                print(f"Days with activity in last hour: {last_hour_rate:.1f}% end positive (n={last_hour_count})")
        
        return patterns
    
    def save_patterns(self, patterns):
        """Save found patterns to JSON file"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        pattern_file = os.path.join(self.data_folder, f"{self.ticker}_patterns_{timestamp}.json")
        
        output = {
            'ticker': self.ticker,
            'analysis_date': datetime.now().isoformat(),
            'patterns_found': patterns
        }
        
        with open(pattern_file, 'w') as f:
            json.dump(output, f, indent=2)
        
        print(f"\n\nPatterns saved to: {pattern_file}")
    
    def run_full_analysis(self):
        """Run complete analysis pipeline"""
        print(f"\n{'#'*60}")
        print(f"# STOCK ANALYSIS FOR {self.ticker}")
        print(f"{'#'*60}")
        
        # Fetch data
        self.fetch_data()
        
        if self.daily_data is None or self.daily_data.empty:
            print(f"\nError: Could not fetch data for {self.ticker}")
            return None
        
        print(f"\nData Summary:")
        print(f"- Daily data points: {len(self.daily_data)}")
        if self.minute_data is not None:
            print(f"- Minute data points: {len(self.minute_data)}")
        
        # Analyze patterns
        patterns = self.analyze_patterns()
        
        print(f"\n{'#'*60}")
        print(f"# ANALYSIS COMPLETE")
        print(f"{'#'*60}")
        
        return patterns


def main():
    """Main execution function"""
    # Example usage
    ticker = input("Enter stock/ETF ticker symbol (e.g., SPY, AAPL, QQQ): ").strip()
    
    if not ticker:
        print("No ticker provided. Using default: SPY")
        ticker = "SPY"
    
    analyzer = StockAnalyzer(ticker)
    analyzer.run_full_analysis()


if __name__ == "__main__":
    main()
