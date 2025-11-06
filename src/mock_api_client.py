import os
import time
import asyncio
import threading
import random
from typing import Optional, Dict, Any, Callable, List
import json

from config import config
from utils.logger import setup_logger, get_logger

# Create logs directory if it doesn't exist
os.makedirs("logs", exist_ok=True)

# Override log file path for local testing
log_file = os.path.join("logs", "mock-api-client.log")

logger = setup_logger(
    log_level=config.LOGGING_CONFIG["level"],
    service_name="mock-api-client",
    log_file=log_file
)


class DataBuffer:
    """Thread-safe buffer for collecting data before sending to Kafka."""
    
    def __init__(self, max_size: int = 1000):
        self.max_size = max_size
        self.buffer = []
        self.lock = threading.Lock()
        
    def add(self, data: Dict[str, Any]):
        """Add data to buffer."""
        with self.lock:
            self.buffer.append(data)
            if len(self.buffer) >= self.max_size:
                return self.flush()
            return []
    
    def flush(self) -> List[Dict[str, Any]]:
        """Flush and return all buffered data."""
        with self.lock:
            data = self.buffer.copy()
            self.buffer.clear()
            return data
    
    def size(self) -> int:
        """Get current buffer size."""
        with self.lock:
            return len(self.buffer)


class MockGrowwSDKClient:
    """
    Mock Groww SDK client for testing without real credentials.
    Simulates real market data patterns for testing the entire pipeline.
    """
    
    def __init__(self, data_callback: Optional[Callable] = None):
        """
        Initialize the Mock Groww SDK client.
        
        Args:
            data_callback: Callback function to handle collected data
        """
        self.data_config = config.DATA_CONFIG
        self.data_callback = data_callback
        
        # Data buffers
        self.stock_buffer = DataBuffer(config.DATA_CONFIG["buffer_size"])
        self.order_buffer = DataBuffer(config.DATA_CONFIG["buffer_size"])
        self.position_buffer = DataBuffer(config.DATA_CONFIG["buffer_size"])
        
        # Control flags
        self.running = False
        self.mock_feed_thread: Optional[threading.Thread] = None
        self.mock_api_thread: Optional[threading.Thread] = None
        self.buffer_flush_thread: Optional[threading.Thread] = None
        
        # Mock data state
        self.stock_prices = {
            "RELIANCE": 2500.0,
            "INFY": 1450.0,
            "TCS": 3200.0,
            "HDFCBANK": 1650.0,
            "ICICIBANK": 950.0,
            "WIPRO": 420.0,
            "LT": 2800.0,
            "ADANIPOWER": 350.0,
            "TATAMOTORS": 890.0,
            "BAJFINANCE": 6500.0
        }
        
        self.order_counter = 1000
        self.position_counter = 1
        
        logger.info("MockGrowwSDKClient initialized - NO REAL CREDENTIALS NEEDED", 
                   mock_stocks=len(self.stock_prices))
    
    async def initialize(self):
        """Initialize Mock SDK clients."""
        try:
            logger.info("🎭 Mock Groww SDK clients initialized successfully - SIMULATED DATA ONLY")
            await asyncio.sleep(0.1)  # Simulate initialization time
            
        except Exception as e:
            logger.error("Failed to initialize Mock SDK clients", error=str(e))
            raise
    
    def _generate_mock_stock_data(self) -> Dict[str, Any]:
        """Generate realistic mock stock data."""
        symbol = random.choice(list(self.stock_prices.keys()))
        current_price = self.stock_prices[symbol]
        
        # Generate realistic price movement (-2% to +2%)
        price_change = random.uniform(-0.02, 0.02)
        new_price = current_price * (1 + price_change)
        self.stock_prices[symbol] = round(new_price, 2)
        
        return {
            "type": "stock_ltp",
            "symbol": symbol,
            "exchange": "NSE",
            "segment": "CASH",
            "data": {
                "ltp": new_price,
                "open": round(current_price * random.uniform(0.99, 1.01), 2),
                "high": round(new_price * random.uniform(1.0, 1.02), 2),
                "low": round(new_price * random.uniform(0.98, 1.0), 2),
                "volume": random.randint(10000, 1000000),
                "change": round(new_price - current_price, 2),
                "change_percent": round(price_change * 100, 2)
            },
            "timestamp": time.time(),
            "source": "mock_groww_sdk_feed"
        }
    
    def _generate_mock_market_depth(self) -> Dict[str, Any]:
        """Generate mock market depth data."""
        symbol = random.choice(list(self.stock_prices.keys()))
        price = self.stock_prices[symbol]
        
        # Generate realistic bid/ask spreads
        bid_prices = [round(price - (i * 0.5), 2) for i in range(1, 6)]
        ask_prices = [round(price + (i * 0.5), 2) for i in range(1, 6)]
        
        return {
            "type": "market_depth",
            "symbol": symbol,
            "exchange": "NSE",
            "segment": "CASH",
            "data": {
                "bids": [{"price": p, "quantity": random.randint(100, 5000)} for p in bid_prices],
                "asks": [{"price": p, "quantity": random.randint(100, 5000)} for p in ask_prices],
                "total_bid_qty": sum(random.randint(100, 5000) for _ in bid_prices),
                "total_ask_qty": sum(random.randint(100, 5000) for _ in ask_prices)
            },
            "timestamp": time.time(),
            "source": "mock_groww_sdk_feed"
        }
    
    def _generate_mock_order_data(self) -> Dict[str, Any]:
        """Generate mock order data."""
        symbol = random.choice(list(self.stock_prices.keys()))
        order_types = ["BUY", "SELL"]
        statuses = ["COMPLETE", "OPEN", "CANCELLED", "PARTIAL"]
        
        self.order_counter += 1
        
        return {
            "type": "order_update",
            "data": {
                "growwOrderId": f"MOCK_ORDER_{self.order_counter}",
                "symbol": symbol,
                "exchange": "NSE",
                "order_type": random.choice(order_types),
                "quantity": random.choice([10, 50, 100, 200, 500]),
                "price": round(self.stock_prices[symbol] * random.uniform(0.99, 1.01), 2),
                "status": random.choice(statuses),
                "order_time": time.strftime('%Y-%m-%d %H:%M:%S'),
                "filled_quantity": random.randint(0, 100) if random.choice(statuses) == "PARTIAL" else 0
            },
            "timestamp": time.time(),
            "source": "mock_groww_sdk_feed"
        }
    
    def _generate_mock_position_data(self) -> Dict[str, Any]:
        """Generate mock position data."""
        symbol = random.choice(list(self.stock_prices.keys()))
        
        return {
            "type": "position_update",
            "data": {
                "symbolIsin": f"INE{random.randint(100000, 999999)}01",
                "symbol": symbol,
                "exchange": "NSE",
                "quantity": random.choice([50, 100, 200, 500, 1000]),
                "avg_price": round(self.stock_prices[symbol] * random.uniform(0.95, 1.05), 2),
                "current_price": self.stock_prices[symbol],
                "pnl": round(random.uniform(-1000, 1000), 2),
                "pnl_percent": round(random.uniform(-5, 5), 2)
            },
            "timestamp": time.time(),
            "source": "mock_groww_sdk_feed"
        }
    
    def _generate_mock_holdings_data(self) -> Dict[str, Any]:
        """Generate mock holdings data."""
        holdings = []
        
        for symbol in random.sample(list(self.stock_prices.keys()), 3):
            holdings.append({
                "symbol": symbol,
                "quantity": random.choice([10, 25, 50, 100]),
                "avg_price": round(self.stock_prices[symbol] * random.uniform(0.8, 1.2), 2),
                "current_price": self.stock_prices[symbol],
                "investment_value": round(random.uniform(5000, 50000), 2),
                "current_value": round(random.uniform(5000, 55000), 2)
            })
        
        return {
            "type": "holdings",
            "data": holdings,
            "timestamp": time.time(),
            "source": "mock_groww_sdk_api"
        }
    
    def _mock_feed_worker(self):
        """Worker thread for generating mock real-time feed data."""
        logger.info("🎭 Starting Mock Feed Worker - Simulating Real-time Data")
        
        while self.running:
            try:
                # Generate different types of market data
                data_generators = [
                    self._generate_mock_stock_data,
                    self._generate_mock_market_depth,
                    self._generate_mock_order_data,
                    self._generate_mock_position_data
                ]
                
                # Generate 1-3 pieces of data per cycle
                for _ in range(random.randint(1, 3)):
                    generator = random.choice(data_generators)
                    mock_data = generator()
                    
                    # Route to appropriate buffer
                    if mock_data["type"] in ["stock_ltp", "market_depth"]:
                        flushed_data = self.stock_buffer.add(mock_data)
                        if flushed_data and self.data_callback:
                            self.data_callback("stocks", flushed_data)
                    elif mock_data["type"] == "order_update":
                        flushed_data = self.order_buffer.add(mock_data)
                        if flushed_data and self.data_callback:
                            self.data_callback("orders", flushed_data)
                    elif mock_data["type"] == "position_update":
                        flushed_data = self.position_buffer.add(mock_data)
                        if flushed_data and self.data_callback:
                            self.data_callback("positions", flushed_data)
                
                # Simulate realistic feed frequency (100-500ms)
                time.sleep(random.uniform(0.1, 0.5))
                
            except Exception as e:
                logger.error("Error in mock feed worker", error=str(e))
                time.sleep(1)
    
    def _mock_api_worker(self):
        """Worker thread for generating mock API data."""
        logger.info("🎭 Starting Mock API Worker - Simulating Periodic API Calls")
        
        while self.running:
            try:
                # Generate holdings data
                holdings_data = self._generate_mock_holdings_data()
                flushed_data = self.position_buffer.add(holdings_data)
                if flushed_data and self.data_callback:
                    self.data_callback("positions", flushed_data)
                
                # Sleep for collection interval
                time.sleep(self.data_config["collection_interval"])
                
            except Exception as e:
                logger.error("Error in mock API worker", error=str(e))
                time.sleep(5)
    
    def _buffer_flush_worker(self):
        """Worker thread for periodic buffer flushing."""
        logger.info("🎭 Starting Mock Buffer Flush Worker")
        
        while self.running:
            try:
                # Flush all buffers periodically
                stock_data = self.stock_buffer.flush()
                if stock_data and self.data_callback:
                    self.data_callback("stocks", stock_data)
                
                order_data = self.order_buffer.flush()
                if order_data and self.data_callback:
                    self.data_callback("orders", order_data)
                
                position_data = self.position_buffer.flush()
                if position_data and self.data_callback:
                    self.data_callback("positions", position_data)
                
                # Sleep for flush interval
                time.sleep(self.data_config["flush_interval"])
                
            except Exception as e:
                logger.error("Error in mock buffer flush worker", error=str(e))
                time.sleep(1)
    
    async def start(self):
        """Start the mock SDK client and data generation."""
        if self.running:
            logger.warning("Mock SDK client is already running")
            return
        
        logger.info("🎭 Starting Mock Groww SDK client - GENERATING FAKE DATA FOR TESTING")
        self.running = True
        
        try:
            # Initialize mock clients
            await self.initialize()
            
            # Start worker threads
            self.mock_feed_thread = threading.Thread(
                target=self._mock_feed_worker, 
                daemon=True
            )
            self.mock_feed_thread.start()
            
            self.mock_api_thread = threading.Thread(
                target=self._mock_api_worker,
                daemon=True
            )
            self.mock_api_thread.start()
            
            self.buffer_flush_thread = threading.Thread(
                target=self._buffer_flush_worker,
                daemon=True
            )
            self.buffer_flush_thread.start()
            
            logger.info("🎭 Mock data generation started - Press Ctrl+C to stop")
            
            # Keep running and generating data
            while self.running:
                await asyncio.sleep(1)
            
        except Exception as e:
            logger.error("Error starting mock SDK client", error=str(e))
            await self.stop()
            raise
    
    async def stop(self):
        """Stop the mock SDK client and cleanup resources."""
        logger.info("🎭 Stopping Mock Groww SDK client...")
        self.running = False
        
        # Flush remaining data
        try:
            if self.data_callback:
                stock_data = self.stock_buffer.flush()
                if stock_data:
                    self.data_callback("stocks", stock_data)
                
                order_data = self.order_buffer.flush()
                if order_data:
                    self.data_callback("orders", order_data)
                
                position_data = self.position_buffer.flush()
                if position_data:
                    self.data_callback("positions", position_data)
        except Exception as e:
            logger.warning("Error flushing final mock data", error=str(e))
        
        logger.info("🎭 Mock SDK client stopped")
    
    def get_health_status(self) -> Dict[str, Any]:
        """Get health status of the mock SDK client."""
        return {
            "status": "healthy" if self.running else "stopped",
            "running": self.running,
            "mode": "MOCK_DATA_ONLY",
            "sdk_clients": {
                "groww_api": "mock_initialized",
                "groww_feed": "mock_initialized"
            },
            "buffers": {
                "stocks": self.stock_buffer.size(),
                "orders": self.order_buffer.size(),
                "positions": self.position_buffer.size()
            },
            "threads": {
                "mock_feed": self.mock_feed_thread.is_alive() if self.mock_feed_thread else False,
                "mock_api": self.mock_api_thread.is_alive() if self.mock_api_thread else False,
                "buffer_flush": self.buffer_flush_thread.is_alive() if self.buffer_flush_thread else False
            },
            "mock_stocks": list(self.stock_prices.keys()),
            "current_prices": self.stock_prices
        }


# Alias for easy testing
GrowwSDKClient = MockGrowwSDKClient