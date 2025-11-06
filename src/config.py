import os
from typing import Dict, Any, Optional
from dotenv import load_dotenv


class Config:
    """Configuration management for the data ingestion service."""
    
    def __init__(self):
        # Load environment variables
        load_dotenv()
        
        # Service configuration
        self.SERVICE_NAME = "investor-ai-data-ingestion-service"
        self.VERSION = "1.0.0"
        self.ENVIRONMENT = os.getenv("ENVIRONMENT", "development")
        
        # Kafka configuration
        self.KAFKA_CONFIG = {
            "bootstrap_servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "topics": {
                "ingestion": os.getenv("KAFKA_INGESTION_TOPIC", "market-data-ingestion"),
                "stocks": os.getenv("KAFKA_TOPIC_STOCKS", "investor-ai-stocks-data"),
                "orders": os.getenv("KAFKA_TOPIC_ORDERS", "investor-ai-orders-data"),
                "positions": os.getenv("KAFKA_TOPIC_POSITIONS", "investor-ai-positions-data")
            },
            "producer": {
                "acks": "all",
                "retries": int(os.getenv("KAFKA_RETRIES", "3")),
                "batch_size": int(os.getenv("KAFKA_BATCH_SIZE", "16384")),
                "linger_ms": int(os.getenv("KAFKA_LINGER_MS", "10")),
                "compression_type": os.getenv("KAFKA_COMPRESSION", "gzip"),
                "max_in_flight_requests_per_connection": 5
            },
            "consumer": {
                "group_id": os.getenv("KAFKA_CONSUMER_GROUP_ID", "data-ingestion-consumer"),
                "auto_offset_reset": "latest",
                "enable_auto_commit": True,
                "auto_commit_interval_ms": 1000
            }
        }
        
        # API configuration
        self.API_CONFIG = {
            "groww": {
                "token": os.getenv("GROWW_API_TOKEN"),
                "base_url": os.getenv("GROWW_API_BASE_URL", "https://api.groww.in/v1"),
                "socket_url": os.getenv("GROWW_SOCKET_URL", "wss://socket-api.groww.in"),
                "timeout": int(os.getenv("API_TIMEOUT", "30")),
                "max_retries": int(os.getenv("API_MAX_RETRIES", "3")),
                "retry_delay": int(os.getenv("API_RETRY_DELAY", "1"))
            }
        }
        
        # Data collection configuration
        self.DATA_CONFIG = {
            "collection_interval": int(os.getenv("DATA_COLLECTION_INTERVAL", "1")),
            "batch_size": int(os.getenv("BATCH_SIZE", "100")),
            "buffer_size": int(os.getenv("BUFFER_SIZE", "1000")),
            "flush_interval": int(os.getenv("FLUSH_INTERVAL", "5"))
        }
        
        # Logging configuration
        self.LOGGING_CONFIG = {
            "level": os.getenv("LOG_LEVEL", "INFO"),
            "format": os.getenv("LOG_FORMAT", "json"),
            "file": os.getenv("LOG_FILE", "/app/logs/ingestion-service.log")
        }
        
        # Health check configuration
        self.HEALTH_CONFIG = {
            "port": int(os.getenv("HEALTH_CHECK_PORT", "8000")),
            "path": os.getenv("HEALTH_CHECK_PATH", "/health"),
            "enabled": os.getenv("HEALTH_CHECK_ENABLED", "true").lower() == "true"
        }
        
        # Validate required configuration
        self._validate_config()
    
    def _validate_config(self):
        """Validate that required configuration is present."""
        # Skip validation for mock mode
        if os.getenv("MOCK_MODE", "false").lower() == "true":
            print("🎭 MOCK MODE: Skipping Groww API token validation")
            return
            
        if not self.API_CONFIG["groww"]["token"]:
            raise ValueError("GROWW_API_TOKEN environment variable is required")
        
        if not self.KAFKA_CONFIG["bootstrap_servers"]:
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS environment variable is required")
    
    def get_kafka_producer_config(self) -> Dict[str, Any]:
        """Get Kafka producer configuration."""
        return {
            "bootstrap_servers": self.KAFKA_CONFIG["bootstrap_servers"],
            **self.KAFKA_CONFIG["producer"]
        }
    
    def get_kafka_consumer_config(self) -> Dict[str, Any]:
        """Get Kafka consumer configuration."""
        return {
            "bootstrap_servers": self.KAFKA_CONFIG["bootstrap_servers"],
            **self.KAFKA_CONFIG["consumer"]
        }
    
    def get_api_config(self, provider: str = "groww") -> Dict[str, Any]:
        """Get API configuration for a specific provider."""
        return self.API_CONFIG.get(provider, {})
    
    def get_topic_name(self, topic_type: str) -> str:
        """Get Kafka topic name for a specific data type."""
        return self.KAFKA_CONFIG["topics"].get(topic_type, f"unknown-{topic_type}")
    
    def is_production(self) -> bool:
        """Check if running in production environment."""
        return self.ENVIRONMENT.lower() == "production"
    
    def is_development(self) -> bool:
        """Check if running in development environment."""
        return self.ENVIRONMENT.lower() in ["development", "dev", "local"]


# Global configuration instance
config = Config()