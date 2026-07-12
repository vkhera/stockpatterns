"""
Intraday Time Predictor Module
Predicts price movements at specific times during the trading day using 5-minute data
"""

import pandas as pd
import numpy as np
from datetime import datetime, time
import pytz


class IntradayPredictor:
    def __init__(self, ticker, minute_data):
        self.ticker = ticker.upper()
        self.minute_data = minute_data
        self.eastern_tz = pytz.timezone('US/Eastern')
        
        # Target times to predict
        self.target_times = [
            time(14, 0),   # 2:00 PM
            time(15, 0),   # 3:00 PM
            time(15, 30)   # 3:30 PM
        ]
    
    def analyze_time_patterns(self):
        """Analyze historical patterns at specific times of day"""
        if self.minute_data is None or self.minute_data.empty:
            print(f"   Debug: minute_data is None or empty")
            return None
        
        print(f"   Debug: Found {len(self.minute_data)} 5-minute bars to analyze")
        
        df = self.minute_data.copy()
        
        # Add time components
        df['Time'] = pd.to_datetime(df.index).time
        df['Hour'] = pd.to_datetime(df.index).hour
        df['Minute'] = pd.to_datetime(df.index).minute
        df['Date'] = pd.to_datetime(df.index).date
        
        # Get current time
        current_time = datetime.now(self.eastern_tz)
        current_hour = current_time.hour
        current_minute = current_time.minute
        
        predictions = []
        
        for target_time in self.target_times:
            target_hour = target_time.hour
            target_minute = target_time.minute
            
            # Skip if target time has already passed today
            if (target_hour < current_hour) or (target_hour == current_hour and target_minute <= current_minute):
                continue
            
            # Find data around current time and target time for each day
            prediction = self._predict_for_time(df, current_hour, current_minute, target_hour, target_minute)
            
            if prediction:
                prediction['target_time'] = target_time.strftime('%I:%M %p')
                predictions.append(prediction)
        
        return predictions
    
    def _predict_for_time(self, df, current_hour, current_minute, target_hour, target_minute):
        """Predict price movement from current time to target time"""
        
        # Round current time to nearest 5-minute interval
        current_minute_rounded = (current_minute // 5) * 5
        
        time_pairs = []
        
        # Group by date to analyze day-by-day patterns
        for date, day_data in df.groupby('Date'):
            # Find the bar closest to current time
            current_bars = day_data[
                (day_data['Hour'] == current_hour) & 
                (day_data['Minute'] == current_minute_rounded)
            ]
            
            # Find the bar at target time
            target_bars = day_data[
                (day_data['Hour'] == target_hour) & 
                (day_data['Minute'] == target_minute)
            ]
            
            if not current_bars.empty and not target_bars.empty:
                current_price = current_bars.iloc[0]['Close']
                target_price = target_bars.iloc[0]['Close']
                
                price_change = target_price - current_price
                pct_change = (price_change / current_price) * 100
                
                time_pairs.append({
                    'date': date,
                    'current_price': current_price,
                    'target_price': target_price,
                    'price_change': price_change,
                    'pct_change': pct_change,
                    'is_positive': price_change > 0
                })
        
        if len(time_pairs) < 5:  # Need at least 5 days of data
            return None
        
        # Calculate statistics
        pairs_df = pd.DataFrame(time_pairs)
        
        avg_pct_change = pairs_df['pct_change'].mean()
        median_pct_change = pairs_df['pct_change'].median()
        std_dev = pairs_df['pct_change'].std()
        win_rate = (pairs_df['is_positive'].sum() / len(pairs_df)) * 100
        sample_size = len(pairs_df)
        
        # Determine direction and probability
        if avg_pct_change > 0:
            direction = 'UP'
            probability = win_rate
        else:
            direction = 'DOWN'
            probability = 100 - win_rate
        
        return {
            'avg_pct_change': avg_pct_change,
            'median_pct_change': median_pct_change,
            'std_dev': std_dev,
            'win_rate': win_rate,
            'direction': direction,
            'probability': probability,
            'sample_size': sample_size
        }
    
    def get_current_price_predictions(self):
        """Get price predictions for target times based on current price"""
        predictions = self.analyze_time_patterns()
        
        if not predictions:
            return None
        
        # Get current price from latest data
        current_price = self.minute_data['Close'].iloc[-1]
        
        results = []
        for pred in predictions:
            estimated_price = current_price * (1 + pred['avg_pct_change'] / 100)
            
            results.append({
                'target_time': pred['target_time'],
                'current_price': current_price,
                'predicted_price': estimated_price,
                'expected_change_pct': pred['avg_pct_change'],
                'direction': pred['direction'],
                'probability': pred['probability'],
                'sample_size': pred['sample_size']
            })
        
        return results
    
    def print_predictions(self):
        """Print formatted predictions"""
        predictions = self.get_current_price_predictions()
        
        if not predictions:
            print(f"\n⚠ Insufficient intraday data for time-based predictions")
            print(f"   (Need at least 5 days of 5-minute data)")
            return None
        
        print(f"\n{'='*80}")
        print(f" INTRADAY TIME PREDICTIONS FOR {self.ticker} ".center(80))
        print(f"{'='*80}")
        
        current_time = datetime.now(self.eastern_tz)
        print(f"\nCurrent Time: {current_time.strftime('%I:%M %p ET')}")
        
        print(f"\n{'Time':<12} {'Current $':<12} {'Predicted $':<14} {'Change':<12} {'Direction':<10} {'Probability':<12}")
        print("-"*80)
        
        for pred in predictions:
            time_str = pred['target_time']
            current = pred['current_price']
            predicted = pred['predicted_price']
            change = pred['expected_change_pct']
            direction = pred['direction']
            prob = pred['probability']
            
            print(f"{time_str:<12} ${current:<10.2f} ${predicted:<12.2f} {change:>+6.2f}%{'':<5} {direction:<10} {prob:>5.1f}%")
        
        print("\n" + "="*80)
        
        return predictions


def predict_intraday_times(ticker, minute_data):
    """
    Convenience function to predict prices at specific times
    
    Args:
        ticker: Stock/ETF ticker symbol
        minute_data: 5-minute price data as pandas DataFrame
    
    Returns:
        List of predictions for target times
    """
    predictor = IntradayPredictor(ticker, minute_data)
    return predictor.get_current_price_predictions()
