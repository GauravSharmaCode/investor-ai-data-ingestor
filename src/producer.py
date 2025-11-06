import os
import json
import time
import uuid
import logging
from typing import Optional, Dict, Any, List, Callable
from kafka import KafkaProducer
from kafka.errors import KafkaError
from config import config
from utils.logger import get_logger

logger = get_logger("kafka-producer")


class KafkaProducerService:
    """
    Kafka producer service for the data ingestion microservice.
    Handles publishing data to the main ingestion topic for downstream processing.
    """
    
    def __init__(self):
        self.producer_config = config.get_kafka_producer_config()
        self.topics = config.KAFKA_CONFIG["topics"]
        self.producer = None
        self.message_sequence = 0  # Sequence counter for message ordering
        self.session_id = str(uuid.uuid4())[:8]  # Unique session identifier
        self._setup_producer()
        logger.info("KafkaProducerService initialized", 
                   config=self.producer_config, 
                   session_id=self.session_id)
    
    def _setup_producer(self):
        """Initialize Kafka producer with proper configuration."""
        try:
            self.producer = KafkaProducer(
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: str(k).encode('utf-8') if k else None,
                **self.producer_config
            )
            logger.info("Kafka producer initialized successfully")
        except Exception as e:
            logger.error("Failed to initialize Kafka producer", error=str(e))
            raise
    
    def send_single_message(self, topic_type: str, data: Dict[str, Any], key: Optional[str] = None):
        """Send a single message to the specified topic."""
        topic_name = config.get_topic_name(topic_type)
        
        try:
            # Enrich data with metadata
            enriched_data = self._enrich_data(data)
            
            future = self.producer.send(topic_name, value=enriched_data, key=key)
            return future
            
        except KafkaError as e:
            logger.error("Failed to send message to Kafka", topic=topic_name, error=str(e))
            raise
        except Exception as e:
            logger.error("Unexpected error sending message", topic=topic_name, error=str(e))
            raise
    
    def send_batch(self, topic_type: str, data_batch: List[Dict[str, Any]], 
                   key_extractor: Optional[Callable] = None):
        """
        Send a batch of messages to the specified topic.
        
        Args:
            topic_type: Type of topic (ingestion, stocks, orders, positions)
            data_batch: List of data records to send
            key_extractor: Function to extract key from each record
        """
        if not data_batch:
            return
        
        topic_name = config.get_topic_name(topic_type)
        
        try:
            futures = []
            for data in data_batch:
                # Extract key using the key_extractor function
                key = key_extractor(data) if key_extractor else None
                
                # Enrich data with metadata
                enriched_data = self._enrich_data(data)
                
                # Send message
                future = self.producer.send(
                    topic_name, 
                    value=enriched_data, 
                    key=key
                )
                futures.append(future)
            
            logger.debug("Batch sent successfully", 
                        topic=topic_name, 
                        count=len(data_batch))
            
            return futures
            
        except KafkaError as e:
            logger.error("Failed to send batch to Kafka", 
                        topic=topic_name, 
                        count=len(data_batch),
                        error=str(e))
            raise
        except Exception as e:
            logger.error("Unexpected error sending batch", 
                        topic=topic_name, 
                        error=str(e))
            raise
    
    def _enrich_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Enrich data with service metadata and unique identifiers for deduplication."""
        self.message_sequence += 1
        
        # Generate unique message ID based on content and sequence
        content_hash = str(hash(json.dumps(data, sort_keys=True, default=str)))
        message_id = f"{self.session_id}-{self.message_sequence}-{content_hash[:8]}"
        
        # Create deterministic group ID for similar messages
        data_type = 'unknown'
        symbol_or_id = 'no-identifier'
        
        # Safely extract type and identifier from various data structures
        if isinstance(data, dict):
            data_type = data.get('type', 'unknown')
            symbol_or_id = (data.get('symbol') or 
                           data.get('order_id') or 
                           data.get('data', {}).get('symbol') if isinstance(data.get('data'), dict) else None or 
                           data.get('data', {}).get('growwOrderId') if isinstance(data.get('data'), dict) else None or 
                           'no-identifier')
        elif isinstance(data, list) and len(data) > 0 and isinstance(data[0], dict):
            # For list data, try to extract from first item
            first_item = data[0]
            data_type = first_item.get('type', 'list-data')
            symbol_or_id = first_item.get('symbol', 'list-items')
        
        group_id = f"{data_type}-{symbol_or_id}"
        
        # For non-dict data, wrap it properly
        if not isinstance(data, dict):
            wrapped_data = {"data": data, "data_type": "non_dict"}
        else:
            wrapped_data = data
        
        return {
            **wrapped_data,
            # Message identification for deduplication
            "message_id": message_id,
            "message_group_id": group_id,
            "message_sequence": self.message_sequence,
            "session_id": self.session_id,
            
            # Content fingerprinting for duplicate detection
            "content_hash": content_hash,
            "data_fingerprint": self._generate_data_fingerprint(data),
            
            # Service metadata
            "service": config.SERVICE_NAME,
            "version": config.VERSION,
            "environment": config.ENVIRONMENT,
            
            # Timing information
            "ingestion_timestamp": time.time(),
            "ingestion_iso_time": time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime()),
            "ingestion_date": time.strftime('%Y-%m-%d', time.gmtime())
        }
    
    def _generate_data_fingerprint(self, data: Dict[str, Any]) -> str:
        """
        Generate a fingerprint for the core business data (excluding metadata).
        This helps identify true duplicates vs. metadata-only differences.
        """
        try:
            # Extract only business-relevant fields for fingerprinting
            core_fields = {}
            
            # Common financial data fields to include in fingerprint
            business_keys = [
                'symbol', 'price', 'volume', 'quantity', 'amount',
                'order_id', 'trade_id', 'transaction_id', 'isin',
                'timestamp', 'trade_time', 'order_time',
                'type', 'side', 'status', 'instrument_token'
            ]
            
            # Handle case where data might be a list or other structure
            if isinstance(data, dict):
                # Include nested data fields
                if 'data' in data and isinstance(data['data'], dict):
                    for key, value in data['data'].items():
                        if key.lower() in [k.lower() for k in business_keys]:
                            core_fields[key] = value
                
                # Include top-level business fields
                for key, value in data.items():
                    if key.lower() in [k.lower() for k in business_keys]:
                        core_fields[key] = value
                        
                # If no business fields found, include all non-metadata fields
                if not core_fields:
                    excluded_keys = ['service', 'version', 'environment', 'ingestion_timestamp', 
                                   'ingestion_iso_time', 'message_id', 'session_id']
                    core_fields = {k: v for k, v in data.items() if k not in excluded_keys}
            else:
                # For non-dict data (like lists), use the entire content
                core_fields = {'content': data}
            
            # Generate hash of core business data
            return str(hash(json.dumps(core_fields, sort_keys=True, default=str)))
            
        except Exception as e:
            # Fallback: use string representation if JSON serialization fails
            return str(hash(str(data)))
    
    def send_stock_data(self, stock_data: List[Dict[str, Any]]):
        """Send stock market data batch."""
        def extract_key(data):
            # Use message_group_id as partition key for better distribution
            symbol = data.get('symbol') or data.get('data', {}).get('symbol')
            return f"stock-{symbol}" if symbol else None
        
        return self.send_batch("stocks", stock_data, extract_key)
    
    def send_order_data(self, order_data: List[Dict[str, Any]]):
        """Send order data batch."""
        def extract_key(data):
            # Use order ID or group ID for consistent partitioning
            order_id = (data.get('data', {}).get('growwOrderId') or 
                       data.get('data', {}).get('order_id') or 
                       data.get('order_id'))
            return f"order-{order_id}" if order_id else None
        
        return self.send_batch("orders", order_data, extract_key)
    
    def send_position_data(self, position_data: List[Dict[str, Any]]):
        """Send position data batch."""
        def extract_key(data):
            # Handle different position data structures
            try:
                # Check if data.data is a list (holdings batch) or dict (individual position)
                data_content = data.get('data', {})
                
                if isinstance(data_content, list):
                    # For holdings batch, use first item's symbol or type as key
                    if data_content and len(data_content) > 0:
                        first_item = data_content[0]
                        identifier = first_item.get('symbol', 'holdings')
                    else:
                        identifier = data.get('type', 'holdings')
                else:
                    # For individual position updates
                    identifier = (data_content.get('symbolIsin') or 
                                 data.get('symbol') or
                                 data_content.get('symbol'))
                
                return f"position-{identifier}" if identifier else "position-unknown"
                
            except (AttributeError, TypeError) as e:
                logger.warning("Could not extract position key", data_type=type(data), error=str(e))
                return "position-unknown"
        
        return self.send_batch("positions", position_data, extract_key)
    
    def send_to_main_ingestion_topic(self, data_batch: List[Dict[str, Any]]):
        """
        Send data to the main ingestion topic for downstream processing.
        This is the primary method for the data ingestion microservice.
        """
        def extract_key(data):
            # Try to extract a meaningful key from the data
            return (data.get('symbol') or 
                   data.get('order_id') or 
                   data.get('type') or 
                   str(time.time()))
        
        return self.send_batch("ingestion", data_batch, extract_key)
    
    def flush(self):
        """Flush pending messages."""
        if self.producer:
            self.producer.flush()
            logger.debug("Kafka producer flushed")
    
    def close(self):
        """Close Kafka producer connection."""
        try:
            if self.producer:
                self.producer.close()
                logger.info("Kafka producer closed")
        except Exception as e:
            logger.error("Error closing Kafka producer", error=str(e))
    
    def get_health_status(self) -> Dict[str, Any]:
        """Get health status of the producer."""
        try:
            # Try to get metadata to check connection
            if self.producer:
                metadata = self.producer.partitions_for(list(self.topics.values())[0])
                return {
                    "status": "healthy",
                    "connected": True,
                    "topics": list(self.topics.values())
                }
            else:
                return {
                    "status": "unhealthy",
                    "connected": False,
                    "error": "Producer not initialized"
                }
        except Exception as e:
            return {
                "status": "unhealthy",
                "connected": False,
                "error": str(e)
            }
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


def create_topics_if_not_exist():
    """Create Kafka topics if they don't exist."""
    try:
        from kafka.admin import KafkaAdminClient, NewTopic
        
        admin_client = KafkaAdminClient(
            bootstrap_servers=config.KAFKA_CONFIG["bootstrap_servers"]
        )
        
        topics_to_create = [
            NewTopic(name=config.get_topic_name("ingestion"), num_partitions=3, replication_factor=1),
            NewTopic(name=config.get_topic_name("stocks"), num_partitions=3, replication_factor=1),
            NewTopic(name=config.get_topic_name("orders"), num_partitions=3, replication_factor=1),
            NewTopic(name=config.get_topic_name("positions"), num_partitions=2, replication_factor=1)
        ]
        
        # Check existing topics
        existing_topics = admin_client.list_topics()
        topics_to_create = [topic for topic in topics_to_create if topic.name not in existing_topics]
        
        if topics_to_create:
            admin_client.create_topics(topics_to_create)
            logger.info("Created Kafka topics", topics=[topic.name for topic in topics_to_create])
        else:
            logger.info("All required Kafka topics already exist")
            
        admin_client.close()
        
    except Exception as e:
        logger.warning("Could not create topics automatically", error=str(e))


if __name__ == "__main__":
    # Test the producer service
    try:
        create_topics_if_not_exist()
        
        with KafkaProducerService() as producer:
            # Test sending a batch of messages
            test_data = [
                {
                    "type": "test_stock_data",
                    "symbol": "RELIANCE",
                    "price": 2500.50,
                    "volume": 1000000,
                    "test": True
                },
                {
                    "type": "test_stock_data", 
                    "symbol": "INFY",
                    "price": 1450.75,
                    "volume": 500000,
                    "test": True
                }
            ]
            
            producer.send_to_main_ingestion_topic(test_data)
            producer.flush()
            
            logger.info("Test batch sent successfully", count=len(test_data))
            
    except Exception as e:
        logger.error("Error in producer service test", error=str(e))