#!/usr/bin/env python3
"""
Dry run version of main.py using mock data - NO GROWW CREDENTIALS NEEDED
"""

import os
import sys
import signal
import asyncio
from typing import List, Dict, Any

# Add src directory to Python path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

# Create logs directory if it doesn't exist
os.makedirs("logs", exist_ok=True)

# Override log file path for local testing
log_file = os.path.join("logs", "mock-main.log")

from config import config
from utils.logger import setup_logger, get_logger
from mock_api_client import MockGrowwSDKClient  # Use mock client
from producer import KafkaProducerService, create_topics_if_not_exist

# Setup logging with corrected path
logger = setup_logger(
    log_level=config.LOGGING_CONFIG["level"],
    service_name=config.SERVICE_NAME,
    log_file=log_file
)


class MockDataIngestionService:
    """
    Mock data ingestion service for testing without real Groww credentials.
    Generates realistic fake data to test the entire pipeline.
    """
    
    def __init__(self):
        self.running = False
        self.kafka_producer: KafkaProducerService = None
        self.api_client: MockGrowwSDKClient = None
        self.main_task = None
        self.message_count = 0
        
        logger.info("🎭 MockDataIngestionService initialized - NO REAL CREDENTIALS NEEDED", 
                   service=config.SERVICE_NAME, 
                   version=config.VERSION)
    
    def _setup_kafka_producer(self):
        """Initialize Kafka producer service."""
        try:
            self.kafka_producer = KafkaProducerService()
            logger.info("✅ Kafka producer service initialized")
        except Exception as e:
            logger.error("❌ Failed to initialize Kafka producer", error=str(e))
            raise
    
    def _setup_mock_api_client(self):
        """Initialize mock SDK client with data callback."""
        try:
            self.api_client = MockGrowwSDKClient(data_callback=self._handle_data_batch)
            logger.info("🎭 Mock Groww SDK client initialized - GENERATING FAKE DATA")
        except Exception as e:
            logger.error("❌ Failed to initialize Mock Groww SDK client", error=str(e))
            raise
    
    def _handle_data_batch(self, data_type: str, data_batch: List[Dict[str, Any]]):
        """
        Handle incoming data batches from the mock API client.
        This is the main data pipeline entry point.
        
        Args:
            data_type: Type of data (stocks, orders, positions)
            data_batch: List of data records
        """
        try:
            if not data_batch:
                return
            
            self.message_count += len(data_batch)
            
            logger.info("📊 Processing mock data batch", 
                        type=data_type, 
                        count=len(data_batch),
                        total_processed=self.message_count)
            
            # Send to main ingestion topic for downstream processing
            self.kafka_producer.send_to_main_ingestion_topic(data_batch)
            
            # Also send to specific topic for immediate consumption
            if data_type == "stocks":
                self.kafka_producer.send_stock_data(data_batch)
                logger.debug("📈 Stock data sent to Kafka", count=len(data_batch))
            elif data_type == "orders":
                self.kafka_producer.send_order_data(data_batch)
                logger.debug("📋 Order data sent to Kafka", count=len(data_batch))
            elif data_type == "positions":
                self.kafka_producer.send_position_data(data_batch)
                logger.debug("💼 Position data sent to Kafka", count=len(data_batch))
            
            # Print real-time stats every 10 messages
            if self.message_count % 10 == 0:
                print(f"📊 Processed {self.message_count} mock messages so far...")
            
            logger.debug("✅ Mock data batch processed successfully", 
                       type=data_type, 
                       count=len(data_batch))
            
        except Exception as e:
            logger.error("❌ Error processing mock data batch", 
                        type=data_type, 
                        count=len(data_batch) if data_batch else 0,
                        error=str(e))
    
    async def start(self):
        """Start the mock data ingestion service."""
        if self.running:
            logger.warning("⚠️ Mock service is already running")
            return
        
        logger.info("🚀 Starting mock data ingestion service...")
        print("🎭 MOCK MODE: Generating fake market data for testing")
        print("🔗 No real Groww credentials needed!")
        self.running = True
        
        try:
            # Create Kafka topics
            print("📝 Creating Kafka topics...")
            create_topics_if_not_exist()
            
            # Initialize components
            print("🔌 Initializing Kafka producer...")
            self._setup_kafka_producer()
            
            print("🎭 Initializing mock SDK client...")
            self._setup_mock_api_client()
            
            # Start mock SDK client and keep running
            print("🎬 Starting mock data generation...")
            logger.info("✅ Mock data ingestion service started successfully")
            await self.api_client.start()
            
        except Exception as e:
            logger.error("❌ Error starting mock data ingestion service", error=str(e))
            print(f"💥 Error: {e}")
            await self.stop()
            raise
    
    async def stop(self):
        """Stop the mock data ingestion service."""
        if not self.running:
            return
            
        logger.info("🛑 Stopping mock data ingestion service...")
        print(f"\n🎭 Mock service stopping... Processed {self.message_count} total messages")
        self.running = False
        
        # Stop mock SDK client
        if self.api_client:
            await self.api_client.stop()
        
        # Close Kafka producer
        if self.kafka_producer:
            self.kafka_producer.close()
        
        logger.info("✅ Mock data ingestion service stopped")
        print("👋 Mock service stopped successfully!")
    
    def print_status(self):
        """Print current mock service status to console."""
        sdk_health = self.api_client.get_health_status() if self.api_client else {"status": "not_initialized"}
        kafka_health = self.kafka_producer.get_health_status() if self.kafka_producer else {"status": "not_initialized"}
        
        print(f"\n{'='*60}")
        print(f"🎭 MOCK SERVICE: {config.SERVICE_NAME} v{config.VERSION}")
        print(f"🌍 Environment: {config.ENVIRONMENT}")
        print(f"🔄 Running: {self.running}")
        print(f"📊 Messages Processed: {self.message_count}")
        print(f"🎭 Mock SDK Client: {sdk_health.get('status', 'unknown')}")
        print(f"📡 Kafka Producer: {kafka_health.get('status', 'unknown')}")
        
        if sdk_health.get("buffers"):
            buffers = sdk_health["buffers"]
            print(f"📦 Buffer Status: Stocks: {buffers.get('stocks', 0)}, Orders: {buffers.get('orders', 0)}, Positions: {buffers.get('positions', 0)}")
        
        if sdk_health.get("current_prices"):
            prices = sdk_health["current_prices"]
            sample_stocks = list(prices.items())[:3]
            print(f"💰 Sample Mock Prices: {', '.join([f'{s}: ₹{p:.2f}' for s, p in sample_stocks])}")
        
        print(f"📂 Kafka Topics: {list(config.KAFKA_CONFIG['topics'].keys())}")
        print(f"⚠️  NOTE: This is MOCK DATA ONLY - No real trading data!")
        print(f"{'='*60}\n")


# Global service instance
mock_service = MockDataIngestionService()


def signal_handler(signum, frame):
    """Handle shutdown signals."""
    logger.info("🛑 Received shutdown signal", signal=signum)
    print(f"\n🛑 Shutting down mock service...")
    asyncio.create_task(mock_service.stop())
    sys.exit(0)


async def main():
    """Main entry point - runs the mock data ingestion service."""
    print("🎭 MOCK GROWW DATA INGESTION SERVICE")
    print("=" * 60)
    print("🔥 NO REAL CREDENTIALS NEEDED!")
    print("🎬 Generates realistic fake market data for testing")
    print("📊 Tests entire Kafka pipeline with mock data")
    print("=" * 60)
    
    # Setup signal handlers for graceful shutdown
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        # Print initial status
        mock_service.print_status()
        
        # Start the mock service
        await mock_service.start()
        
    except KeyboardInterrupt:
        print(f"\n⚠️ Received interrupt signal")
        logger.info("🛑 Received interrupt signal")
        await mock_service.stop()
    except Exception as e:
        print(f"💥 Mock service error: {e}")
        logger.error("❌ Mock service error", error=str(e))
        await mock_service.stop()
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())