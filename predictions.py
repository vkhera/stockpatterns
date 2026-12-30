"""
Stock Price Prediction Module
Predicts end-of-day stock direction during market hours using historical patterns
"""

import pandas as pd
import numpy as np
from datetime import datetime, time, timedelta
import pytz
import yfinance as yf


class StockPredictor:
    def __init__(self, ticker, daily_data, data_folder="data"):
        self.ticker = ticker.upper()
        self.daily_data = daily_data
        self.data_folder = data_folder
        self.predictions = []
        
        # US Market hours (Eastern Time)
        self.market_open = time(9, 30)
        self.market_close = time(16, 0)
        self.eastern_tz = pytz.timezone('US/Eastern')
    
    def is_market_open(self):
        """Check if US market is currently open"""
        now = datetime.now(self.eastern_tz)
        current_time = now.time()
        current_day = now.weekday()
        
        # Check if weekday (Monday=0, Friday=4)
        if current_day > 4:
            return False, "Market is closed (Weekend)"
        
        # Check if during trading hours
        if current_time < self.market_open:
            return False, f"Market opens at {self.market_open.strftime('%I:%M %p')} ET"
        
        if current_time >= self.market_close:
            return False, f"Market closed at {self.market_close.strftime('%I:%M %p')} ET"
        
        return True, "Market is open"
    
    def get_current_market_time(self):
        """Get current time in Eastern timezone"""
        return datetime.now(self.eastern_tz)
    
    def fetch_today_data(self):
        """Fetch today's intraday data"""
        try:
            print(f"\nFetching today's intraday data for {self.ticker}...")
            today_data = yf.download(self.ticker, period="1d", interval="5m", progress=False)
            
            # Handle multi-level columns
            if isinstance(today_data.columns, pd.MultiIndex):
                today_data.columns = today_data.columns.get_level_values(0)
            
            if today_data.empty:
                print("No intraday data available")
                return None
            
            print(f"Fetched {len(today_data)} 5-minute bars for today")
            return today_data
            
        except Exception as e:
            print(f"Error fetching today's data: {e}")
            return None
    
    def calculate_historical_patterns(self):
        """Calculate historical pattern probabilities"""
        if self.daily_data is None or self.daily_data.empty:
            return {}
        
        df = self.daily_data.copy()
        
        # Add calculated columns
        df['Daily_Return'] = ((df['Close'] - df['Open']) / df['Open'] * 100)
        df['Is_Positive'] = df['Daily_Return'] > 0
        df['Weekday'] = pd.to_datetime(df.index).dayofweek
        df['Weekday_Name'] = pd.to_datetime(df.index).day_name()
        df['Gap'] = ((df['Open'] - df['Close'].shift(1)) / df['Close'].shift(1) * 100)
        df['Prev_Day_Positive'] = df['Is_Positive'].shift(1)
        
        patterns = {}
        
        # Overall win rate
        patterns['overall'] = {
            'win_rate': df['Is_Positive'].mean() * 100,
            'sample_size': len(df)
        }
        
        # Today's weekday pattern
        current_day = self.get_current_market_time().strftime('%A')
        day_data = df[df['Weekday_Name'] == current_day]
        if not day_data.empty:
            patterns['weekday'] = {
                'day': current_day,
                'win_rate': day_data['Is_Positive'].mean() * 100,
                'sample_size': len(day_data)
            }
        
        # Gap pattern
        gap_up = df[df['Gap'] > 0.5]
        gap_down = df[df['Gap'] < -0.5]
        patterns['gap_up'] = {
            'win_rate': gap_up['Is_Positive'].mean() * 100 if not gap_up.empty else 50,
            'sample_size': len(gap_up)
        }
        patterns['gap_down'] = {
            'win_rate': gap_down['Is_Positive'].mean() * 100 if not gap_down.empty else 50,
            'sample_size': len(gap_down)
        }
        
        # Consecutive day pattern
        df_consecutive = df.dropna(subset=['Prev_Day_Positive'])
        if not df_consecutive.empty:
            after_positive = df_consecutive[df_consecutive['Prev_Day_Positive'] == True]
            after_negative = df_consecutive[df_consecutive['Prev_Day_Positive'] == False]
            
            patterns['after_positive'] = {
                'win_rate': after_positive['Is_Positive'].mean() * 100 if not after_positive.empty else 50,
                'sample_size': len(after_positive)
            }
            patterns['after_negative'] = {
                'win_rate': after_negative['Is_Positive'].mean() * 100 if not after_negative.empty else 50,
                'sample_size': len(after_negative)
            }
        
        return patterns
    
    def analyze_todays_action(self, today_data):
        """Analyze today's intraday price action"""
        if today_data is None or today_data.empty:
            return None
        
        current_price = today_data['Close'].iloc[-1]
        open_price = today_data['Open'].iloc[0]
        high_price = today_data['High'].max()
        low_price = today_data['Low'].min()
        
        # Get yesterday's close from historical data
        yesterday_close = self.daily_data['Close'].iloc[-1]
        
        # Calculate metrics
        intraday_return = ((current_price - open_price) / open_price) * 100
        gap = ((open_price - yesterday_close) / yesterday_close) * 100
        range_pct = ((high_price - low_price) / open_price) * 100
        position_in_range = ((current_price - low_price) / (high_price - low_price)) * 100 if high_price != low_price else 50
        
        return {
            'open': open_price,
            'current': current_price,
            'high': high_price,
            'low': low_price,
            'yesterday_close': yesterday_close,
            'intraday_return': intraday_return,
            'gap': gap,
            'range_pct': range_pct,
            'position_in_range': position_in_range,
            'is_gap_up': gap > 0.5,
            'is_gap_down': gap < -0.5
        }
    
    def make_prediction(self):
        """Make end-of-day prediction based on patterns and current action"""
        print(f"\n{'='*70}")
        print(f" EOD PREDICTION FOR {self.ticker} ".center(70))
        print(f"{'='*70}")
        
        # Check if market is open
        is_open, message = self.is_market_open()
        current_time = self.get_current_market_time()
        
        print(f"\nCurrent time (ET): {current_time.strftime('%Y-%m-%d %I:%M:%S %p')}")
        print(f"Market status: {message}")
        
        if not is_open:
            print("\n⚠ Predictions only available during market hours (9:30 AM - 4:00 PM ET)")
            print("Please run this during active trading hours.")
            return None
        
        # Calculate time until close
        close_time = current_time.replace(hour=16, minute=0, second=0, microsecond=0)
        time_remaining = close_time - current_time
        hours_remaining = time_remaining.seconds / 3600
        
        print(f"Time until market close: {int(time_remaining.seconds // 3600)}h {int((time_remaining.seconds % 3600) // 60)}m")
        
        # Fetch today's data
        today_data = self.fetch_today_data()
        if today_data is None:
            print("\n❌ Cannot make prediction: No intraday data available")
            return None
        
        # Analyze today's action
        today_metrics = self.analyze_todays_action(today_data)
        if today_metrics is None:
            print("\n❌ Cannot make prediction: Unable to analyze today's data")
            return None
        
        # Get historical patterns
        patterns = self.calculate_historical_patterns()
        
        # Display current market status
        print(f"\n{'CURRENT MARKET STATUS':^70}")
        print("-" * 70)
        print(f"Yesterday Close:  ${today_metrics['yesterday_close']:.2f}")
        print(f"Today's Open:     ${today_metrics['open']:.2f}")
        print(f"Current Price:    ${today_metrics['current']:.2f}")
        print(f"Intraday Change:  {today_metrics['intraday_return']:+.2f}%")
        print(f"Gap at Open:      {today_metrics['gap']:+.2f}%")
        print(f"Position in Range: {today_metrics['position_in_range']:.1f}% (Low=${today_metrics['low']:.2f}, High=${today_metrics['high']:.2f})")
        
        # Build prediction model
        print(f"\n{'PREDICTION ANALYSIS':^70}")
        print("-" * 70)
        
        signals = []
        
        # Signal 1: Overall historical bias
        if patterns['overall']['sample_size'] >= 50:
            signals.append({
                'name': 'Historical Overall',
                'probability': patterns['overall']['win_rate'],
                'weight': 0.15,
                'sample_size': patterns['overall']['sample_size']
            })
        
        # Signal 2: Day of week pattern
        if 'weekday' in patterns and patterns['weekday']['sample_size'] >= 20:
            signals.append({
                'name': f"{patterns['weekday']['day']} Pattern",
                'probability': patterns['weekday']['win_rate'],
                'weight': 0.25,
                'sample_size': patterns['weekday']['sample_size']
            })
        
        # Signal 3: Gap pattern
        if today_metrics['is_gap_up'] and patterns['gap_up']['sample_size'] >= 10:
            signals.append({
                'name': 'Gap Up Pattern',
                'probability': patterns['gap_up']['win_rate'],
                'weight': 0.20,
                'sample_size': patterns['gap_up']['sample_size']
            })
        elif today_metrics['is_gap_down'] and patterns['gap_down']['sample_size'] >= 10:
            signals.append({
                'name': 'Gap Down Pattern',
                'probability': patterns['gap_down']['win_rate'],
                'weight': 0.20,
                'sample_size': patterns['gap_down']['sample_size']
            })
        
        # Signal 4: Current intraday momentum
        if today_metrics['intraday_return'] > 1:
            momentum_prob = 65  # Strong upward momentum suggests continuation
            signals.append({
                'name': 'Strong Upward Momentum',
                'probability': momentum_prob,
                'weight': 0.25,
                'sample_size': 'N/A'
            })
        elif today_metrics['intraday_return'] < -1:
            momentum_prob = 35  # Strong downward momentum
            signals.append({
                'name': 'Strong Downward Momentum',
                'probability': momentum_prob,
                'weight': 0.25,
                'sample_size': 'N/A'
            })
        elif today_metrics['intraday_return'] > 0.2:
            momentum_prob = 58
            signals.append({
                'name': 'Positive Momentum',
                'probability': momentum_prob,
                'weight': 0.15,
                'sample_size': 'N/A'
            })
        elif today_metrics['intraday_return'] < -0.2:
            momentum_prob = 42
            signals.append({
                'name': 'Negative Momentum',
                'probability': momentum_prob,
                'weight': 0.15,
                'sample_size': 'N/A'
            })
        
        # Signal 5: Position in range (late day consideration)
        if hours_remaining < 2:  # Last 2 hours of trading
            if today_metrics['position_in_range'] > 70:
                signals.append({
                    'name': 'Trading Near High',
                    'probability': 60,
                    'weight': 0.15,
                    'sample_size': 'N/A'
                })
            elif today_metrics['position_in_range'] < 30:
                signals.append({
                    'name': 'Trading Near Low',
                    'probability': 45,
                    'weight': 0.15,
                    'sample_size': 'N/A'
                })
        
        # Calculate weighted prediction
        if not signals:
            print("\nInsufficient data for prediction")
            return None
        
        total_weight = sum(s['weight'] for s in signals)
        weighted_prob = sum(s['probability'] * s['weight'] for s in signals) / total_weight
        
        # Display signals
        print("\nSignals Contributing to Prediction:")
        for signal in signals:
            print(f"  • {signal['name']:<30} {signal['probability']:>5.1f}% (weight: {signal['weight']:.2f}, n={signal['sample_size']})")
        
        print(f"\n{'FINAL PREDICTION':^70}")
        print("=" * 70)
        print(f"Probability of POSITIVE close: {weighted_prob:.1f}%")
        print(f"Probability of NEGATIVE close: {100-weighted_prob:.1f}%")
        
        # Recommendation
        if weighted_prob >= 60:
            direction = "UP ↗"
            confidence = "MODERATE" if weighted_prob < 70 else "HIGH"
            print(f"\n✓ PREDICTION: Price likely to close {direction}")
            print(f"  Confidence: {confidence} ({weighted_prob:.1f}%)")
        elif weighted_prob <= 40:
            direction = "DOWN ↘"
            confidence = "MODERATE" if weighted_prob > 30 else "HIGH"
            print(f"\n✓ PREDICTION: Price likely to close {direction}")
            print(f"  Confidence: {confidence} ({100-weighted_prob:.1f}%)")
        else:
            print(f"\n⚠ PREDICTION: UNCERTAIN - No clear directional bias")
            print(f"  Probability too close to 50% for reliable prediction")
        
        # Calculate estimated EOD range
        if today_metrics['intraday_return'] > 0:
            est_eod_low = today_metrics['open'] * 0.998
            est_eod_high = today_metrics['current'] * 1.005
        else:
            est_eod_low = today_metrics['current'] * 0.995
            est_eod_high = today_metrics['open'] * 1.002
        
        print(f"\nEstimated EOD Price Range: ${est_eod_low:.2f} - ${est_eod_high:.2f}")
        
        print("\n" + "=" * 70)
        print("\n⚠ DISCLAIMER: This is a statistical prediction based on historical")
        print("patterns. Not financial advice. Past performance doesn't guarantee")
        print("future results. Use for informational purposes only.")
        print("=" * 70)
        
        prediction_result = {
            'ticker': self.ticker,
            'timestamp': current_time.isoformat(),
            'current_price': today_metrics['current'],
            'prediction_probability': weighted_prob,
            'direction': 'UP' if weighted_prob >= 60 else ('DOWN' if weighted_prob <= 40 else 'UNCERTAIN'),
            'confidence': confidence if weighted_prob >= 60 or weighted_prob <= 40 else 'LOW',
            'signals': signals,
            'today_metrics': today_metrics
        }
        
        return prediction_result


def predict_eod_price(ticker, daily_data, data_folder="data"):
    """
    Convenience function to predict end-of-day price direction
    
    Args:
        ticker: Stock/ETF ticker symbol
        daily_data: Historical daily price data as pandas DataFrame
        data_folder: Folder to store prediction results
    
    Returns:
        Prediction result dictionary or None if market is closed
    """
    predictor = StockPredictor(ticker, daily_data, data_folder)
    return predictor.make_prediction()
