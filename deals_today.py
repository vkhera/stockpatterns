"""
Daily Deals Analyzer
Scans multiple stocks from interest.csv and identifies trading opportunities
with >55% probability of closing higher
"""

import pandas as pd
import os
import sys
from datetime import datetime
from data_fetcher import fetch_stock_data
from pattern_analyzer import analyze_stock_patterns
from predictions import predict_eod_price
from intraday_predictor import IntradayPredictor


class TeeOutput:
    """Class to write output to both console and file"""
    def __init__(self, filename):
        self.terminal = sys.stdout
        self.log = open(filename, 'w', encoding='utf-8')
    
    def write(self, message):
        self.terminal.write(message)
        self.log.write(message)
    
    def flush(self):
        self.terminal.flush()
        self.log.flush()
    
    def close(self):
        self.log.close()
        sys.stdout = self.terminal


class DealsAnalyzer:
    def __init__(self, interest_file="interest.csv", data_folder="data"):
        self.interest_file = interest_file
        self.data_folder = data_folder
        self.results = []
        
    def load_tickers(self):
        """Load tickers from interest.csv"""
        if not os.path.exists(self.interest_file):
            print(f"❌ Error: {self.interest_file} not found!")
            print(f"\nPlease create {self.interest_file} with a 'Ticker' column.")
            print("Example format:")
            print("Ticker")
            print("SPY")
            print("AAPL")
            print("QQQ")
            return []
        
        try:
            df = pd.read_csv(self.interest_file)
            
            if 'Ticker' not in df.columns:
                print(f"❌ Error: 'Ticker' column not found in {self.interest_file}")
                print(f"Available columns: {list(df.columns)}")
                return []
            
            tickers = df['Ticker'].dropna().str.strip().str.upper().tolist()
            print(f"✓ Loaded {len(tickers)} ticker(s) from {self.interest_file}")
            return tickers
            
        except Exception as e:
            print(f"❌ Error reading {self.interest_file}: {e}")
            return []
    
    def analyze_ticker(self, ticker):
        """Analyze a single ticker and return prediction result"""
        print(f"\n{'='*70}")
        print(f" ANALYZING: {ticker} ".center(70, '='))
        print(f"{'='*70}")
        
        try:
            # Step 1: Fetch data
            print(f"\n[1/3] Fetching data for {ticker}...")
            daily_data, minute_data = fetch_stock_data(ticker, self.data_folder)
            
            if daily_data is None or daily_data.empty:
                print(f"❌ No data available for {ticker}")
                return None
            
            print(f"✓ Data loaded: {len(daily_data)} daily records")
            
            # Calculate monthly target info
            monthly_target_info = self.calculate_monthly_target(daily_data)
            
            # Step 2: Quick pattern analysis (optional, mainly for context)
            print(f"\n[2/3] Analyzing patterns for {ticker}...")
            patterns = analyze_stock_patterns(ticker, daily_data, minute_data, self.data_folder)
            
            # Step 3: Get EOD prediction
            print(f"\n[3/3] Getting EOD prediction for {ticker}...")
            prediction = predict_eod_price(ticker, daily_data, self.data_folder)
            
            if prediction is None:
                print(f"⚠ No prediction available for {ticker} (market may be closed)")
                return None
            
            # Step 4: Get intraday time predictions
            intraday_predictions = None
            if minute_data is not None and not minute_data.empty:
                print(f"\n[4/4] Getting intraday time predictions for {ticker}...")
                try:
                    intraday_predictor = IntradayPredictor(ticker, minute_data)
                    intraday_predictions = intraday_predictor.print_predictions()
                except Exception as e:
                    print(f"⚠ Could not generate intraday predictions: {e}")
            
            result = {
                'ticker': ticker,
                'prediction': prediction,
                'patterns_found': len(patterns),
                'monthly_target': monthly_target_info,
                'intraday_predictions': intraday_predictions,
                'timestamp': datetime.now()
            }
            
            return result
            
        except Exception as e:
            print(f"❌ Error analyzing {ticker}: {e}")
            import traceback
            traceback.print_exc()
            return None
    
    def calculate_monthly_target(self, daily_data):
        """Calculate historical monthly average and current month progress"""
        import pandas as pd
        from datetime import datetime
        
        try:
            df = daily_data.copy()
            
            # Add date components
            df['Year'] = pd.to_datetime(df.index).year
            df['Month'] = pd.to_datetime(df.index).month
            df['Month_Name'] = pd.to_datetime(df.index).month_name()
            
            current_date = datetime.now()
            current_month_name = current_date.strftime('%B')
            current_year = current_date.year
            current_month_num = current_date.month
            
            # Calculate historical monthly returns
            monthly_returns = []
            for (year, month), group in df.groupby(['Year', 'Month']):
                if len(group) >= 5:  # At least 5 trading days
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
                return None
            
            monthly_df = pd.DataFrame(monthly_returns)
            
            # Get historical average for current month
            current_month_history = monthly_df[monthly_df['Month_Name'] == current_month_name]
            
            if current_month_history.empty:
                return None
            
            historical_avg = current_month_history['Return'].mean()
            historical_median = current_month_history['Return'].median()
            sample_size = len(current_month_history)
            
            # Calculate current month performance
            current_month_data = df[
                (df['Year'] == current_year) & 
                (df['Month'] == current_month_num)
            ]
            
            if current_month_data.empty:
                return {
                    'historical_avg': historical_avg,
                    'historical_median': historical_median,
                    'current_mtd': None,
                    'target_achieved': None,
                    'sample_size': sample_size
                }
            
            month_start_price = current_month_data.iloc[0]['Open']
            month_current_price = current_month_data.iloc[-1]['Close']
            current_mtd = ((month_current_price - month_start_price) / month_start_price * 100)
            
            target_achieved = current_mtd >= historical_avg
            
            return {
                'month_name': current_month_name,
                'historical_avg': historical_avg,
                'historical_median': historical_median,
                'current_mtd': current_mtd,
                'target_achieved': target_achieved,
                'sample_size': sample_size,
                'shortfall': current_mtd - historical_avg
            }
            
        except Exception as e:
            print(f"Error calculating monthly target: {e}")
            return None
    
    def scan_all_tickers(self):
        """Scan all tickers and identify opportunities"""
        tickers = self.load_tickers()
        
        if not tickers:
            print("\n❌ No tickers to analyze. Please check interest.csv")
            return []
        
        print(f"\n{'='*70}")
        print(f" SCANNING {len(tickers)} TICKER(S) FOR OPPORTUNITIES ".center(70))
        print(f"{'='*70}")
        
        opportunities = []
        all_results = []  # Store all results for summary table
        failed = []
        no_prediction = []
        
        for i, ticker in enumerate(tickers, 1):
            print(f"\n[{i}/{len(tickers)}] Processing {ticker}...")
            
            result = self.analyze_ticker(ticker)
            
            if result is None:
                no_prediction.append(ticker)
                continue
            
            all_results.append(result)  # Store all results
            
            # Check if prediction meets threshold (>55%)
            prob = result['prediction']['prediction_probability']
            direction = result['prediction']['direction']
            
            if direction == 'UP' and prob > 55:
                opportunities.append(result)
                print(f"\n🎯 OPPORTUNITY FOUND: {ticker} ({prob:.1f}% probability)")
            elif direction == 'DOWN' and (100 - prob) > 55:
                # If strong DOWN signal, also note it
                result['prediction']['inverse_signal'] = True
                opportunities.append(result)
                print(f"\n⚠ AVOID: {ticker} ({100-prob:.1f}% probability of decline)")
            else:
                print(f"\n→ {ticker}: No clear signal ({prob:.1f}%)")
        
        self.results = opportunities
        self.all_results = all_results  # Store for summary table
        
        # Print summary
        self.print_summary(tickers, opportunities, all_results, no_prediction)
        
        return opportunities
    
    def print_summary(self, all_tickers, opportunities, all_results, no_prediction):
        """Print summary of analysis"""
        print(f"\n\n{'='*70}")
        print(f" ANALYSIS SUMMARY ".center(70))
        print(f"{'='*70}")
        
        print(f"\nTotal tickers analyzed: {len(all_tickers)}")
        print(f"Opportunities found: {len([o for o in opportunities if not o['prediction'].get('inverse_signal', False)])}")
        print(f"Tickers to avoid: {len([o for o in opportunities if o['prediction'].get('inverse_signal', False)])}")
        print(f"No prediction available: {len(no_prediction)}")
        
        if opportunities:
            buy_opportunities = [o for o in opportunities if not o['prediction'].get('inverse_signal', False)]
            avoid_list = [o for o in opportunities if o['prediction'].get('inverse_signal', False)]
            
            if buy_opportunities:
                print(f"\n{'BUY OPPORTUNITIES (>55% UP probability)':^70}")
                print("="*70)
                print(f"{'Ticker':<10} {'Probability':<15} {'Current $':<12} {'Confidence':<15} {'Patterns':<10}")
                print("-"*70)
                
                # Sort by probability
                buy_opportunities.sort(key=lambda x: x['prediction']['prediction_probability'], reverse=True)
                
                for opp in buy_opportunities:
                    ticker = opp['ticker']
                    pred = opp['prediction']
                    prob = pred['prediction_probability']
                    price = pred['current_price']
                    confidence = pred.get('confidence', 'N/A')
                    patterns = opp['patterns_found']
                    
                    print(f"{ticker:<10} {prob:>6.1f}% UP{'':<6} ${price:>8.2f}   {confidence:<15} {patterns:<10}")
            
            if avoid_list:
                print(f"\n{'STOCKS TO AVOID (>55% DOWN probability)':^70}")
                print("="*70)
                print(f"{'Ticker':<10} {'Probability':<15} {'Current $':<12} {'Confidence':<15}")
                print("-"*70)
                
                for opp in avoid_list:
                    ticker = opp['ticker']
                    pred = opp['prediction']
                    prob = 100 - pred['prediction_probability']
                    price = pred['current_price']
                    confidence = pred.get('confidence', 'N/A')
                    
                    print(f"{ticker:<10} {prob:>6.1f}% DOWN{'':<4} ${price:>8.2f}   {confidence:<15}")
        
        # Print comprehensive EOD prediction table for all analyzed tickers
        if all_results:
            print(f"\n{'='*120}")
            print(f" END-OF-DAY PREDICTIONS FOR ALL TICKERS ".center(120))
            print(f"{'='*120}")
            print(f"{'Ticker':<8} {'Current':<12} {'Predicted EOD Range':<28} {'Direction':<10} {'Prob':<8} {'Signal':<12} {'MTD Target':<20}")
            print("-"*120)
            
            for result in all_results:
                ticker = result['ticker']
                pred = result['prediction']
                monthly = result.get('monthly_target')
                
                current_price = pred['current_price']
                prob = pred['prediction_probability']
                direction = pred['direction']
                
                # Get today's metrics for EOD range
                today_metrics = pred.get('today_metrics', {})
                
                # Calculate estimated EOD range
                if today_metrics:
                    if today_metrics.get('intraday_return', 0) > 0:
                        est_eod_low = today_metrics['open'] * 0.998
                        est_eod_high = current_price * 1.005
                    else:
                        est_eod_low = current_price * 0.995
                        est_eod_high = today_metrics['open'] * 1.002
                    
                    eod_range = f"${est_eod_low:.2f} - ${est_eod_high:.2f}"
                else:
                    eod_range = "N/A"
                
                # Determine signal strength
                if direction == 'UP' and prob > 55:
                    signal = "🟢 BUY"
                elif direction == 'DOWN' and (100 - prob) > 55:
                    signal = "🔴 AVOID"
                    direction = "DOWN"
                    prob = 100 - prob
                elif direction == 'UNCERTAIN':
                    signal = "⚪ NEUTRAL"
                else:
                    signal = "⚪ NEUTRAL"
                
                # Monthly target status
                if monthly and monthly.get('current_mtd') is not None:
                    mtd = monthly['current_mtd']
                    hist_avg = monthly['historical_avg']
                    
                    if monthly['target_achieved']:
                        target_status = f"✓ {mtd:+.1f}% (Tgt:{hist_avg:+.1f}%)"
                    else:
                        target_status = f"⚠ {mtd:+.1f}% (Tgt:{hist_avg:+.1f}%)"
                else:
                    target_status = "N/A"
                
                print(f"{ticker:<8} ${current_price:<10.2f} {eod_range:<28} {direction:<10} {prob:>5.1f}%{'':<2} {signal:<12} {target_status:<20}")
            
            # Add legend
            print("\n" + "-"*120)
            print("Legend: ✓ = Monthly target achieved | ⚠ = Target pending | MTD = Month-to-date return | Tgt = Historical average")
        
        if no_prediction:
            print(f"\n⚠ No predictions available for: {', '.join(no_prediction)}")
            print("  (Market may be closed or insufficient data)")
        
        print("\n" + "="*100)
        print(f"\nAnalysis completed at: {datetime.now().strftime('%Y-%m-%d %I:%M:%S %p')}")
        print("="*100)
    
    def save_results(self, filename=None):
        """Save results to CSV file"""
        if not self.results:
            print("\nNo results to save.")
            return
        
        if filename is None:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"deals_analysis_{timestamp}.csv"
        
        # Prepare data for CSV
        csv_data = []
        for result in self.results:
            pred = result['prediction']
            csv_data.append({
                'Ticker': result['ticker'],
                'Probability': pred['prediction_probability'],
                'Direction': pred['direction'],
                'Confidence': pred.get('confidence', 'N/A'),
                'Current_Price': pred['current_price'],
                'Patterns_Found': result['patterns_found'],
                'Timestamp': result['timestamp'].strftime('%Y-%m-%d %H:%M:%S')
            })
        
        df = pd.DataFrame(csv_data)
        filepath = os.path.join(self.data_folder, filename)
        df.to_csv(filepath, index=False)
        
        print(f"\n✓ Results saved to: {filepath}")


def main():
    """Main execution function"""
    # Setup output file with date pattern
    date_str = datetime.now().strftime("%d%m%Y")
    output_filename = f"run_{date_str}.txt"
    
    # Redirect output to both console and file
    tee = TeeOutput(output_filename)
    sys.stdout = tee
    
    try:
        print("="*70)
        print(" DAILY DEALS ANALYZER ".center(70))
        print("="*70)
        print("\nThis tool scans tickers from interest.csv and identifies")
        print("opportunities with >55% probability of closing higher.\n")
        print(f"Output will be saved to: {output_filename}\n")
        
        analyzer = DealsAnalyzer(interest_file="interest.csv", data_folder="data")
        
        # Scan all tickers
        opportunities = analyzer.scan_all_tickers()
        
        # Save results
        if opportunities:
            save = input("\nSave results to CSV? (y/n): ").strip().lower()
            if save == 'y':
                analyzer.save_results()
        
        print("\n" + "="*70)
        print(" SCAN COMPLETE ".center(70))
        print("="*70 + "\n")
        
    finally:
        # Restore stdout and close file
        tee.close()
        print(f"Analysis output saved to: {output_filename}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\nScan cancelled by user.")
    except Exception as e:
        print(f"\n\n❌ ERROR: {e}")
        import traceback
        traceback.print_exc()
