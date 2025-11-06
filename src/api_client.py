import os
import sys
import time
import asyncio
import threading
from typing import Optional, Dict, Any, Callable, List
import json

# Add the growwapi package to the Python path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'growwapi-1.1.0'))

from growwapi import GrowwAPI, GrowwFeed
from config import config
from utils.logger import setup_logger, get_logger

logger = setup_logger(
    log_level=config.LOGGING_CONFIG["level"],
    service_name="api-client",
    log_file=config.LOGGING_CONFIG["file"]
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


class GrowwSDKClient:
    """
    Groww SDK client for connecting to Groww services using the official SDK.
    Handles data collection and buffering for the data ingestion service using GrowwAPI and GrowwFeed.
    """
    
    def __init__(self, data_callback: Optional[Callable] = None):
        """
        Initialize the Groww SDK client.
        
        Args:
            data_callback: Callback function to handle collected data
        """
        self.api_config = config.get_api_config("groww")
        self.data_config = config.DATA_CONFIG
        self.data_callback = data_callback
        
        # Initialize SDK clients
        self.groww_api: Optional[GrowwAPI] = None
        self.groww_feed: Optional[GrowwFeed] = None
        
        # Data buffers
        self.stock_buffer = DataBuffer(config.DATA_CONFIG["buffer_size"])
        self.order_buffer = DataBuffer(config.DATA_CONFIG["buffer_size"])
        self.position_buffer = DataBuffer(config.DATA_CONFIG["buffer_size"])
        
        # Control flags
        self.running = False
        self.feed_thread: Optional[threading.Thread] = None
        self.api_polling_thread: Optional[threading.Thread] = None
        self.buffer_flush_thread: Optional[threading.Thread] = None
        
        logger.info("GrowwSDKClient initialized", config=self.api_config)
    
    async def initialize(self):
        """Initialize Groww SDK clients."""
        try:
            if not self.api_config.get("token"):
                raise ValueError("Groww API token not configured")
            
            # Initialize the Groww API client (SDK)
            self.groww_api = GrowwAPI(self.api_config["token"])
            
            # Initialize the Groww Feed client (SDK)
            self.groww_feed = GrowwFeed(self.groww_api)
            
            logger.info("Groww SDK clients initialized successfully")
            
        except Exception as e:
            logger.error("Failed to initialize Groww SDK clients", error=str(e))
            raise
    
    def setup_market_data_subscriptions(self):
        """Set up subscriptions for real-time market data using Groww SDK Feed."""
        try:
            # Subscribe to equity order updates using SDK
            self.groww_feed.subscribe_equity_order_updates(
                on_data_received=self._on_order_update
            )
            
            # Subscribe to FNO position updates using SDK (if available)
            try:
                self.groww_feed.subscribe_fno_position_updates(
                    on_data_received=self._on_position_update
                )
            except Exception as e:
                logger.warning("Could not subscribe to FNO position updates", error=str(e))
            
            # Subscribe to stock LTP and market depth using SDK
            instruments = self._get_default_instruments()
            if instruments:
                # Subscribe to Last Traded Price (LTP) updates
                self.groww_feed.subscribe_ltp(
                    instruments,
                    on_data_received=self._on_stock_update
                )
                
                # Subscribe to market depth data
                self.groww_feed.subscribe_market_depth(
                    instruments,
                    on_data_received=self._on_market_depth_update
                )
                
                logger.info("Market data subscriptions setup complete using Groww SDK", 
                          instruments=len(instruments))
            
        except Exception as e:
            logger.error("Failed to setup market data subscriptions", error=str(e))
            raise
    
    def _get_default_instruments(self) -> List[Dict[str, str]]:
        """Get default instruments to subscribe to."""
        return [
            {"exchange": "NSE", "segment": "CASH", "exchange_token": "2885"},  # Reliance
            {"exchange": "NSE", "segment": "CASH", "exchange_token": "1594"},  # Infosys
            {"exchange": "NSE", "segment": "CASH", "exchange_token": "11536"}, # TCS
            {"exchange": "NSE", "segment": "CASH", "exchange_token": "3045"},  # HDFC Bank
            {"exchange": "NSE", "segment": "CASH", "exchange_token": "1333"},  # ICICI Bank
        ]
    
    def _on_stock_update(self, metadata=None):
        """Handle stock price updates from Groww SDK Feed."""
        try:
            # Get LTP data using SDK method
            ltp_data = self.groww_feed.get_ltp()
            if ltp_data:
                for exchange in ltp_data:
                    for segment in ltp_data[exchange]:
                        for symbol, price_data in ltp_data[exchange][segment].items():
                            enriched_data = {
                                "type": "stock_ltp",
                                "symbol": symbol,
                                "exchange": exchange,
                                "segment": segment,
                                "data": price_data,
                                "timestamp": time.time(),
                                "source": "groww_sdk_feed"
                            }
                            
                            # Add to buffer
                            flushed_data = self.stock_buffer.add(enriched_data)
                            if flushed_data and self.data_callback:
                                self.data_callback("stocks", flushed_data)
                                
        except Exception as e:
            logger.error("Error processing stock update from SDK", error=str(e))
    
    def _on_market_depth_update(self, metadata=None):
        """Handle market depth updates from Groww SDK Feed."""
        try:
            # Get market depth data using SDK method
            depth_data = self.groww_feed.get_market_depth()
            if depth_data:
                for exchange in depth_data:
                    for segment in depth_data[exchange]:
                        for symbol, market_data in depth_data[exchange][segment].items():
                            enriched_data = {
                                "type": "market_depth",
                                "symbol": symbol,
                                "exchange": exchange,
                                "segment": segment,
                                "data": market_data,
                                "timestamp": time.time(),
                                "source": "groww_sdk_feed"
                            }
                            
                            # Add to buffer
                            flushed_data = self.stock_buffer.add(enriched_data)
                            if flushed_data and self.data_callback:
                                self.data_callback("stocks", flushed_data)
                                
        except Exception as e:
            logger.error("Error processing market depth update from SDK", error=str(e))
    
    def _on_order_update(self, metadata=None):
        """Handle order updates from Groww SDK Feed."""
        try:
            # Get order update data using SDK method
            order_data = self.groww_feed.get_equity_order_update()
            if order_data:
                enriched_data = {
                    "type": "order_update",
                    "data": order_data,
                    "timestamp": time.time(),
                    "source": "groww_sdk_feed"
                }
                
                # Add to buffer
                flushed_data = self.order_buffer.add(enriched_data)
                if flushed_data and self.data_callback:
                    self.data_callback("orders", flushed_data)
                    
        except Exception as e:
            logger.error("Error processing order update from SDK", error=str(e))
    
    def _on_position_update(self, metadata=None):
        """Handle position updates from Groww SDK Feed."""
        try:
            # Get position update data using SDK method
            position_data = self.groww_feed.get_fno_position_update()
            if position_data:
                enriched_data = {
                    "type": "position_update",
                    "data": position_data,
                    "timestamp": time.time(),
                    "source": "groww_sdk_feed"
                }
                
                # Add to buffer
                flushed_data = self.position_buffer.add(enriched_data)
                if flushed_data and self.data_callback:
                    self.data_callback("positions", flushed_data)
                    
        except Exception as e:
            logger.error("Error processing position update from SDK", error=str(e))
    
    def _api_polling_worker(self):
        """Worker thread for periodic API data collection using Groww SDK."""
        logger.info("Starting API polling worker using Groww SDK")
        
        while self.running:
            try:
                # Collect user data periodically using SDK
                self._collect_user_data()
                
                # Sleep for collection interval
                time.sleep(self.data_config["collection_interval"])
                
            except Exception as e:
                logger.error("Error in API polling worker", error=str(e))
                time.sleep(5)  # Wait before retrying
    
    def _collect_user_data(self):
        """Collect user-specific data from Groww API using SDK."""
        try:
            current_time = time.time()
            
            # Get holdings using SDK
            try:
                holdings = self.groww_api.get_holdings_for_user(timeout=10)
                if holdings:
                    data = {
                        "type": "holdings",
                        "data": holdings,
                        "timestamp": current_time,
                        "source": "groww_sdk_api"
                    }
                    flushed_data = self.position_buffer.add(data)
                    if flushed_data and self.data_callback:
                        self.data_callback("positions", flushed_data)
                        
            except Exception as e:
                logger.warning("Could not fetch holdings using SDK", error=str(e))
            
            # Get positions using SDK
            try:
                positions = self.groww_api.get_positions_for_user(timeout=10)
                if positions:
                    data = {
                        "type": "positions",
                        "data": positions,
                        "timestamp": current_time,
                        "source": "groww_sdk_api"
                    }
                    flushed_data = self.position_buffer.add(data)
                    if flushed_data and self.data_callback:
                        self.data_callback("positions", flushed_data)
                        
            except Exception as e:
                logger.warning("Could not fetch positions using SDK", error=str(e))
            
            # Get order list using SDK
            try:
                orders = self.groww_api.get_order_list(timeout=10)
                if orders:
                    data = {
                        "type": "order_list",
                        "data": orders,
                        "timestamp": current_time,
                        "source": "groww_sdk_api"
                    }
                    flushed_data = self.order_buffer.add(data)
                    if flushed_data and self.data_callback:
                        self.data_callback("orders", flushed_data)
                        
            except Exception as e:
                logger.warning("Could not fetch order list using SDK", error=str(e))
                
        except Exception as e:
            logger.error("Error collecting user data using SDK", error=str(e))
    
    def _buffer_flush_worker(self):
        """Worker thread for periodic buffer flushing."""
        logger.info("Starting buffer flush worker")
        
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
                logger.error("Error in buffer flush worker", error=str(e))
                time.sleep(1)
    
    async def start(self):
        """Start the SDK client and data collection."""
        if self.running:
            logger.warning("SDK client is already running")
            return
        
        logger.info("Starting Groww SDK client...")
        self.running = True
        
        try:
            # Initialize SDK clients
            await self.initialize()
            
            # Setup feed subscriptions using SDK
            self.setup_market_data_subscriptions()
            
            # Start worker threads
            self.api_polling_thread = threading.Thread(
                target=self._api_polling_worker, 
                daemon=True
            )
            self.api_polling_thread.start()
            
            self.buffer_flush_thread = threading.Thread(
                target=self._buffer_flush_worker,
                daemon=True
            )
            self.buffer_flush_thread.start()
            
            # Start feed consumption using SDK (this will block)
            logger.info("Starting market data feed consumption using Groww SDK...")
            if self.groww_feed:
                self.groww_feed.consume()
            
        except Exception as e:
            logger.error("Error starting SDK client", error=str(e))
            await self.stop()
            raise
    
    async def stop(self):
        """Stop the SDK client and cleanup resources."""
        logger.info("Stopping Groww SDK client...")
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
            logger.warning("Error flushing final data", error=str(e))
        
        logger.info("SDK client stopped")
    
    def get_health_status(self) -> Dict[str, Any]:
        """Get health status of the SDK client."""
        return {
            "status": "healthy" if self.running else "stopped",
            "running": self.running,
            "sdk_clients": {
                "groww_api": "initialized" if self.groww_api else "not_initialized",
                "groww_feed": "initialized" if self.groww_feed else "not_initialized"
            },
            "buffers": {
                "stocks": self.stock_buffer.size(),
                "orders": self.order_buffer.size(),
                "positions": self.position_buffer.size()
            },
            "threads": {
                "api_polling": self.api_polling_thread.is_alive() if self.api_polling_thread else False,
                "buffer_flush": self.buffer_flush_thread.is_alive() if self.buffer_flush_thread else False
            }
        }