import os
import json
import time
import logging
from typing import Optional, Dict, Any, List
from kafka import KafkaProducer, KafkaConsumer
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
        self._setup_producer()
        logger.info("KafkaProducerService initialized", config=self.producer_config)
    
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
    
    def send_batch(self, topic_type: str, data_batch: List[Dict[str, Any]], 
                   key_extractor: Optional[callable] = None):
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
            
            # Wait for all messages to be sent (optional for performance)
            # for future in futures:
            #     future.get(timeout=10)
            
            logger.debug("Batch sent successfully", 
                        topic=topic_name, 
                        count=len(data_batch))
            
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
        """Enrich data with service metadata."""
        return {
            **data,
            "service": config.SERVICE_NAME,
            "version": config.VERSION,
            "ingestion_timestamp": time.time(),
            "ingestion_iso_time": time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime())
        }
    
    def setup_consumer(self, topics: list, group_id: Optional[str] = None):
        """Initialize Kafka consumer for specified topics."""
        try:
            consumer_group = group_id or os.getenv('KAFKA_CONSUMER_GROUP_ID', 'groww-data-consumer')
            self.consumer = KafkaConsumer(
                *topics,
                bootstrap_servers=self.bootstrap_servers,
                group_id=consumer_group,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                auto_offset_reset='latest',
                enable_auto_commit=True,
                auto_commit_interval_ms=1000
            )
            logger.info("Kafka consumer initialized", topics=topics, group_id=consumer_group)
            return self.consumer
        except Exception as e:
            logger.error("Failed to initialize Kafka consumer", error=str(e))
            raise
    
    def send_message(self, topic: str, data: Dict[Any, Any], key: Optional[str] = None):
        """Send a message to specified Kafka topic."""
        try:
            # Add timestamp to the data
            enriched_data = {
                **data,
                'ingestion_timestamp': time.time(),
                'ingestion_iso_time': time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime())
            }
            
            future = self.producer.send(topic, value=enriched_data, key=key)
            
            # Optional: Wait for the message to be sent (synchronous)
            # record_metadata = future.get(timeout=10)
            # logger.debug("Message sent successfully", topic=topic, partition=record_metadata.partition, offset=record_metadata.offset)
            
            return future
        except KafkaError as e:
            logger.error("Failed to send message to Kafka", topic=topic, error=str(e))
            raise
        except Exception as e:
            logger.error("Unexpected error sending message", topic=topic, error=str(e))
            raise
    
    def send_stock_data(self, stock_data: Dict[Any, Any], symbol: Optional[str] = None):
        """Send stock market data to Kafka."""
        return self.send_message(self.topics['stocks'], stock_data, key=symbol)
    
    def send_order_data(self, order_data: Dict[Any, Any], order_id: Optional[str] = None):
        """Send order data to Kafka."""
        return self.send_message(self.topics['orders'], order_data, key=order_id)
    
    def send_position_data(self, position_data: Dict[Any, Any], symbol: Optional[str] = None):
        """Send position data to Kafka."""
        return self.send_message(self.topics['positions'], position_data, key=symbol)
    
    def flush(self):
        """Flush pending messages."""
        if self.producer:
            self.producer.flush()
            logger.debug("Kafka producer flushed")
    
    def close(self):
        """Close Kafka connections."""
        try:
            if self.producer:
                self.producer.close()
                logger.info("Kafka producer closed")
            if self.consumer:
                self.consumer.close()
                logger.info("Kafka consumer closed")
        except Exception as e:
            logger.error("Error closing Kafka connections", error=str(e))
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


def create_topics_if_not_exist():
    """Create Kafka topics if they don't exist."""
    try:
        from kafka.admin import KafkaAdminClient, NewTopic
        
        admin_client = KafkaAdminClient(
            bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        )
        
        topics_to_create = [
            NewTopic(name=os.getenv('KAFKA_TOPIC_STOCKS', 'groww-stocks-data'), num_partitions=3, replication_factor=1),
            NewTopic(name=os.getenv('KAFKA_TOPIC_ORDERS', 'groww-orders-data'), num_partitions=3, replication_factor=1),
            NewTopic(name=os.getenv('KAFKA_TOPIC_POSITIONS', 'groww-positions-data'), num_partitions=3, replication_factor=1)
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
    # Test the Kafka manager
    try:
        create_topics_if_not_exist()
        
        with KafkaManager() as kafka_manager:
            # Test sending a message
            test_data = {
                "symbol": "RELIANCE",
                "price": 2500.50,
                "volume": 1000000,
                "test": True
            }
            
            kafka_manager.send_stock_data(test_data, "RELIANCE")
            kafka_manager.flush()
            
            logger.info("Test message sent successfully")
            
    except Exception as e:
        logger.error("Error in Kafka manager test", error=str(e))