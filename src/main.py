import os
import sys
import signal
import asyncio
from typing import List, Dict, Any

from config import config
from utils.logger import setup_logger, get_logger
from api_client import GrowwSDKClient
from producer import KafkaProducerService, create_topics_if_not_exist

# Setup logging
logger = setup_logger(
    log_level=config.LOGGING_CONFIG["level"],
    service_name=config.SERVICE_NAME,
    log_file=config.LOGGING_CONFIG["file"]
)


class DataIngestionService:
    """
    Main data ingestion service that orchestrates API client and Kafka producer.
    Follows microservice architecture patterns for the data pipeline.
    """
    
    def __init__(self):
        self.running = False
        self.kafka_producer: KafkaProducerService = None
        self.api_client: GrowwSDKClient = None
        self.main_task = None
        
        logger.info("DataIngestionService initialized", 
                   service=config.SERVICE_NAME, 
                   version=config.VERSION)
    
    def _setup_kafka_producer(self):
        """Initialize Kafka producer service."""
        try:
            self.kafka_producer = KafkaProducerService()
            logger.info("Kafka producer service initialized")
        except Exception as e:
            logger.error("Failed to initialize Kafka producer", error=str(e))
            raise
    
    def _setup_api_client(self):
        """Initialize SDK client with data callback."""
        try:
            self.api_client = GrowwSDKClient(data_callback=self._handle_data_batch)
            logger.info("Groww SDK client initialized")
        except Exception as e:
            logger.error("Failed to initialize Groww SDK client", error=str(e))
            raise
    
    def _handle_data_batch(self, data_type: str, data_batch: List[Dict[str, Any]]):
        """
        Handle incoming data batches from the API client.
        This is the main data pipeline entry point.
        
        Args:
            data_type: Type of data (stocks, orders, positions)
            data_batch: List of data records
        """
        try:
            if not data_batch:
                return
            
            logger.debug("Processing data batch", 
                        type=data_type, 
                        count=len(data_batch))
            
            # Send to main ingestion topic for downstream processing
            self.kafka_producer.send_to_main_ingestion_topic(data_batch)
            
            # Also send to specific topic for immediate consumption
            if data_type == "stocks":
                self.kafka_producer.send_stock_data(data_batch)
            elif data_type == "orders":
                self.kafka_producer.send_order_data(data_batch)
            elif data_type == "positions":
                self.kafka_producer.send_position_data(data_batch)
            
            logger.info("Data batch processed successfully", 
                       type=data_type, 
                       count=len(data_batch))
            
        except Exception as e:
            logger.error("Error processing data batch", 
                        type=data_type, 
                        count=len(data_batch) if data_batch else 0,
                        error=str(e))
    
    async def start(self):
        """Start the data ingestion service."""
        if self.running:
            logger.warning("Service is already running")
            return
        
        logger.info("Starting data ingestion service...")
        self.running = True
        
        try:
            # Create Kafka topics
            create_topics_if_not_exist()
            
            # Initialize components
            self._setup_kafka_producer()
            self._setup_api_client()
            
            # Start SDK client and keep running
            logger.info("Data ingestion service started successfully")
            await self.api_client.start()
            
        except Exception as e:
            logger.error("Error starting data ingestion service", error=str(e))
            await self.stop()
            raise
    
    async def stop(self):
        """Stop the data ingestion service."""
        if not self.running:
            return
            
        logger.info("Stopping data ingestion service...")
        self.running = False
        
        # Stop SDK client
        if self.api_client:
            await self.api_client.stop()
        
        # Close Kafka producer
        if self.kafka_producer:
            self.kafka_producer.close()
        
        logger.info("Data ingestion service stopped")
    
    def print_status(self):
        """Print current service status to console."""
        sdk_health = self.api_client.get_health_status() if self.api_client else {"status": "not_initialized"}
        kafka_health = self.kafka_producer.get_health_status() if self.kafka_producer else {"status": "not_initialized"}
        
        print(f"\n{'='*50}")
        print(f"Service: {config.SERVICE_NAME} v{config.VERSION}")
        print(f"Environment: {config.ENVIRONMENT}")
        print(f"Running: {self.running}")
        print(f"Groww SDK Client: {sdk_health.get('status', 'unknown')}")
        print(f"Kafka Producer: {kafka_health.get('status', 'unknown')}")
        
        if sdk_health.get("buffers"):
            print(f"Buffer Status: {sdk_health['buffers']}")
        
        print(f"Kafka Topics: {list(config.KAFKA_CONFIG['topics'].keys())}")
        print(f"{'='*50}\n")


# Global service instance
service = DataIngestionService()


def signal_handler(signum, frame):
    """Handle shutdown signals."""
    logger.info("Received shutdown signal", signal=signum)
    asyncio.create_task(service.stop())
    sys.exit(0)


async def main():
    """Main entry point - runs the data ingestion service."""
    # Setup signal handlers for graceful shutdown
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        # Print initial status
        service.print_status()
        
        # Start the service
        await service.start()
        
    except KeyboardInterrupt:
        logger.info("Received interrupt signal")
        await service.stop()
    except Exception as e:
        logger.error("Service error", error=str(e))
        await service.stop()
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())