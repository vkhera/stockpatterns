"""
Data Fetcher Module
Handles downloading and updating stock/ETF data from yfinance
"""

import yfinance as yf
import pandas as pd
from datetime import datetime, timedelta
import os
import glob


class DataFetcher:
    def __init__(self, ticker, data_folder="data"):
        self.ticker = ticker.upper()
        self.data_folder = data_folder
        
        # Create data folder if it doesn't exist
        if not os.path.exists(self.data_folder):
            os.makedirs(self.data_folder)
            print(f"Created data folder: {self.data_folder}")
    
    def get_existing_data_info(self):
        """Check if data already exists and get the date range"""
        pattern = os.path.join(self.data_folder, f"{self.ticker}_daily_*.csv")
        existing_files = glob.glob(pattern)
        
        if not existing_files:
            return None, None, None
        
        # Get the most recent file
        latest_file = max(existing_files, key=os.path.getctime)
        
        try:
            df = pd.read_csv(latest_file, index_col=0, parse_dates=True)
            
            # Handle multi-level columns if present
            if isinstance(df.columns, pd.MultiIndex):
                df.columns = df.columns.get_level_values(0)
            
            if df.empty:
                return None, None, None
            
            start_date = df.index.min()
            end_date = df.index.max()
            
            print(f"\nFound existing data: {latest_file}")
            print(f"Date range: {start_date.date()} to {end_date.date()}")
            print(f"Total rows: {len(df)}")
            
            return df, start_date, end_date
        except Exception as e:
            print(f"Error reading existing file: {e}")
            return None, None, None
    
    def fetch_daily_data(self, start_date=None, end_date=None, years=2):
        """
        Fetch daily stock data from yfinance
        If dates not specified, fetches data for specified number of years
        """
        if end_date is None:
            end_date = datetime.now()
        
        if start_date is None:
            start_date = end_date - timedelta(days=365*years)
        
        print(f"\nFetching daily data for {self.ticker}...")
        print(f"Date range: {start_date.date()} to {end_date.date()}")
        
        try:
            data = yf.download(self.ticker, start=start_date, end=end_date, progress=False)
            
            # Handle multi-level columns
            if isinstance(data.columns, pd.MultiIndex):
                data.columns = data.columns.get_level_values(0)
            
            if data.empty:
                print(f"No data returned for {self.ticker}")
                return None
            
            print(f"Downloaded {len(data)} daily data points")
            return data
            
        except Exception as e:
            print(f"Error downloading data: {e}")
            return None
    
    def fetch_minute_data(self, period="60d"):
        """
        Fetch 5-minute interval data
        Note: yfinance allows up to 60 days of historical data for 5m interval
        """
        print(f"\nFetching 5-minute data for {self.ticker} (period: {period})...")
        
        try:
            data = yf.download(self.ticker, period=period, interval="5m", progress=False)
            
            # Handle multi-level columns
            if isinstance(data.columns, pd.MultiIndex):
                data.columns = data.columns.get_level_values(0)
            
            if data.empty:
                print(f"No minute data returned for {self.ticker}")
                return None
            
            print(f"Downloaded {len(data)} minute data points")
            return data
            
        except Exception as e:
            print(f"Error downloading minute data: {e}")
            return None
    
    def merge_and_update_data(self, existing_data, new_data):
        """Merge existing data with new data, avoiding duplicates"""
        if existing_data is None:
            return new_data
        
        if new_data is None:
            return existing_data
        
        # Combine and remove duplicates
        combined = pd.concat([existing_data, new_data])
        combined = combined[~combined.index.duplicated(keep='last')]
        combined = combined.sort_index()
        
        print(f"\nMerged data: {len(combined)} total rows")
        return combined
    
    def save_data(self, daily_data, minute_data=None):
        """Save data to CSV files in data folder"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        saved_files = {}
        
        # Save daily data
        if daily_data is not None and not daily_data.empty:
            daily_file = os.path.join(self.data_folder, f"{self.ticker}_daily_{timestamp}.csv")
            daily_data.to_csv(daily_file)
            saved_files['daily'] = daily_file
            print(f"\nSaved daily data: {daily_file}")
        
        # Save minute data
        if minute_data is not None and not minute_data.empty:
            minute_file = os.path.join(self.data_folder, f"{self.ticker}_minute_{timestamp}.csv")
            minute_data.to_csv(minute_file)
            saved_files['minute'] = minute_file
            print(f"Saved minute data: {minute_file}")
        
        return saved_files
    
    def get_or_update_data(self):
        """
        Main function to get data - checks for existing data and updates if needed
        Returns: (daily_data, minute_data)
        """
        print(f"\n{'='*60}")
        print(f"DATA FETCHER - {self.ticker}")
        print(f"{'='*60}")
        
        # Check for existing data
        existing_data, start_date, end_date = self.get_existing_data_info()
        
        daily_data = None
        
        if existing_data is None:
            # No existing data - fetch all (10 years for monthly analysis)
            print("\nNo existing data found. Fetching full 10-year dataset...")
            daily_data = self.fetch_daily_data(years=10)
        else:
            # Existing data found - check if update needed
            today = datetime.now()
            days_old = (today - end_date).days
            
            print(f"\nData is {days_old} days old")
            
            if days_old <= 1:
                print("Data is up to date. No update needed.")
                daily_data = existing_data
            else:
                print(f"Updating data from {end_date.date()} to today...")
                new_data = self.fetch_daily_data(start_date=end_date, end_date=today)
                daily_data = self.merge_and_update_data(existing_data, new_data)
        
        # Always fetch fresh minute data (it's only 30 days anyway)
        minute_data = self.fetch_minute_data()
        
        # Save the data
        if daily_data is not None:
            self.save_data(daily_data, minute_data)
        
        print(f"\n{'='*60}")
        print(f"DATA FETCH COMPLETE")
        print(f"{'='*60}")
        
        return daily_data, minute_data


def fetch_stock_data(ticker, data_folder="data"):
    """
    Convenience function to fetch or update stock data
    
    Args:
        ticker: Stock/ETF ticker symbol
        data_folder: Folder to store data files
    
    Returns:
        (daily_data, minute_data) as pandas DataFrames
    """
    fetcher = DataFetcher(ticker, data_folder)
    return fetcher.get_or_update_data()
