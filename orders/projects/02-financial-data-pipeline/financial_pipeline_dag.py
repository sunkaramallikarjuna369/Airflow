"""
Financial Data Pipeline
=======================

Real-time stock data ingestion and portfolio analysis.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import dag, task, task_group
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
import json


# Datasets
stock_prices = Dataset("timescaledb://finance/stock_prices")
portfolio_metrics = Dataset("timescaledb://finance/portfolio_metrics")
risk_report = Dataset("s3://finance-reports/risk/")


def market_hours_only(context):
    """Check if current time is within market hours."""
    now = datetime.now()
    if now.weekday() >= 5:  # Weekend
        return False
    if now.hour < 9 or now.hour >= 16:  # Outside 9 AM - 4 PM
        return False
    return True


def on_failure_alert(context):
    """Critical alert for financial pipeline failures."""
    task = context['task_instance']
    print(f"CRITICAL ALERT: Financial pipeline task {task.task_id} failed!")
    # In production: PagerDuty, SMS alerts


@dag(
    dag_id='stock_price_ingestion',
    schedule_interval='*/5 9-16 * * 1-5',  # Every 5 min during market hours
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        'owner': 'quant_team',
        'retries': 3,
        'retry_delay': timedelta(seconds=30),
        'on_failure_callback': on_failure_alert,
        'sla': timedelta(minutes=2),
    },
    tags=['project', 'finance', 'real-time'],
)
def stock_price_ingestion():
    """Ingest real-time stock prices during market hours."""
    
    @task
    def fetch_stock_prices():
        """Fetch current prices from stock API."""
        print("Fetching stock prices...")
        # In production: Call Yahoo Finance, Alpha Vantage, etc.
        symbols = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'META', 'NVDA', 'TSLA']
        prices = {
            symbol: {
                "price": 150.00 + hash(symbol) % 100,
                "volume": 1000000 + hash(symbol) % 500000,
                "timestamp": datetime.now().isoformat(),
            }
            for symbol in symbols
        }
        return prices
    
    @task
    def validate_prices(prices):
        """Validate price data quality."""
        print("Validating prices...")
        for symbol, data in prices.items():
            if data['price'] <= 0:
                raise ValueError(f"Invalid price for {symbol}: {data['price']}")
            if data['volume'] < 0:
                raise ValueError(f"Invalid volume for {symbol}: {data['volume']}")
        return {"validated": True, "count": len(prices)}
    
    @task(outlets=[stock_prices])
    def store_prices(prices, validation):
        """Store prices in TimescaleDB."""
        print(f"Storing {validation['count']} price records...")
        # In production: INSERT INTO stock_prices
        return {"stored": True, "records": validation['count']}
    
    @task
    def check_price_alerts(prices):
        """Check for price alert triggers."""
        print("Checking price alerts...")
        alerts = []
        # In production: Compare against user-defined thresholds
        return {"alerts_triggered": len(alerts)}
    
    prices = fetch_stock_prices()
    validation = validate_prices(prices)
    store_prices(prices, validation)
    check_price_alerts(prices)

stock_price_ingestion()


@dag(
    dag_id='daily_market_analysis',
    schedule_interval='0 17 * * 1-5',  # 5 PM ET after market close
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        'owner': 'quant_team',
        'retries': 2,
        'on_failure_callback': on_failure_alert,
    },
    tags=['project', 'finance', 'analysis'],
)
def daily_market_analysis():
    """Daily market analysis after market close."""
    
    @task
    def calculate_daily_returns():
        """Calculate daily returns for all tracked stocks."""
        print("Calculating daily returns...")
        return {
            "AAPL": 0.015,
            "GOOGL": -0.008,
            "MSFT": 0.012,
            "AMZN": 0.005,
        }
    
    @task
    def calculate_portfolio_performance(returns):
        """Calculate portfolio performance metrics."""
        print("Calculating portfolio performance...")
        portfolio_return = sum(returns.values()) / len(returns)
        return {
            "daily_return": portfolio_return,
            "ytd_return": 0.125,
            "benchmark_diff": 0.02,
        }
    
    @task_group(group_id='risk_calculations')
    def calculate_risk_metrics(returns):
        
        @task
        def calculate_var():
            """Calculate Value at Risk."""
            print("Calculating VaR...")
            return {"var_95": -0.025, "var_99": -0.04}
        
        @task
        def calculate_sharpe_ratio():
            """Calculate Sharpe Ratio."""
            print("Calculating Sharpe Ratio...")
            return {"sharpe_ratio": 1.85}
        
        @task
        def calculate_beta():
            """Calculate portfolio beta."""
            print("Calculating Beta...")
            return {"beta": 1.12}
        
        @task
        def calculate_volatility():
            """Calculate portfolio volatility."""
            print("Calculating Volatility...")
            return {"volatility": 0.18, "annualized_vol": 0.28}
        
        return {
            "var": calculate_var(),
            "sharpe": calculate_sharpe_ratio(),
            "beta": calculate_beta(),
            "volatility": calculate_volatility(),
        }
    
    @task(outlets=[portfolio_metrics])
    def store_metrics(performance, risk):
        """Store all metrics to database."""
        print("Storing metrics...")
        return {"stored": True}
    
    @task(outlets=[risk_report])
    def generate_risk_report(risk_metrics):
        """Generate daily risk report."""
        print("Generating risk report...")
        return {"report_path": "s3://finance-reports/risk/daily_report.pdf"}
    
    @task
    def send_daily_summary(performance, risk_report):
        """Send daily summary to stakeholders."""
        print("Sending daily summary...")
        return {"sent": True}
    
    returns = calculate_daily_returns()
    performance = calculate_portfolio_performance(returns)
    risk = calculate_risk_metrics(returns)
    store_metrics(performance, risk)
    report = generate_risk_report(risk)
    send_daily_summary(performance, report)

daily_market_analysis()


@dag(
    dag_id='weekly_compliance_report',
    schedule_interval='0 20 * * 0',  # Sunday 8 PM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['project', 'finance', 'compliance'],
)
def weekly_compliance_report():
    """Generate weekly compliance and regulatory reports."""
    
    @task
    def gather_trading_data():
        """Gather all trading data for the week."""
        print("Gathering trading data...")
        return {"trades": 1500, "volume": 50000000}
    
    @task
    def check_compliance_rules(trading_data):
        """Check against compliance rules."""
        print("Checking compliance rules...")
        return {
            "position_limits": "passed",
            "concentration_limits": "passed",
            "restricted_securities": "passed",
        }
    
    @task
    def generate_regulatory_report(compliance_results):
        """Generate regulatory report."""
        print("Generating regulatory report...")
        return {"report": "weekly_compliance_report.pdf"}
    
    data = gather_trading_data()
    compliance = check_compliance_rules(data)
    generate_regulatory_report(compliance)

weekly_compliance_report()
