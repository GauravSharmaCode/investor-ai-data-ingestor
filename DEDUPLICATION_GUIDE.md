# Message Deduplication Guide

## Message Structure

Each message now includes comprehensive deduplication metadata:

```json
{
  "original_data": {...},
  
  // Unique Message Identification
  "message_id": "a1b2c3d4-1234-12abcdef",      // Globally unique per message
  "message_group_id": "stock-RELIANCE",          // Groups similar messages
  "message_sequence": 12345,                     // Incremental sequence
  "session_id": "a1b2c3d4",                     // Unique per service restart
  
  // Content Fingerprinting
  "content_hash": "1234567890",                  // Hash of entire message
  "data_fingerprint": "abcdef1234",             // Hash of business data only
  
  // Timing Information
  "ingestion_timestamp": 1699123456.789,
  "ingestion_iso_time": "2025-11-05 14:30:56",
  "ingestion_date": "2025-11-05",
  
  // Service Metadata
  "service": "data-ingestion-service",
  "version": "1.0.0",
  "environment": "docker"
}
```

## Deduplication Strategies

### 1. **Exact Duplicate Detection (Recommended)**
```python
def is_exact_duplicate(message1, message2):
    return message1["content_hash"] == message2["content_hash"]
```

### 2. **Business Data Duplicate Detection**
```python
def is_business_duplicate(message1, message2):
    return message1["data_fingerprint"] == message2["data_fingerprint"]
```

### 3. **Time-Window Deduplication**
```python
def is_duplicate_in_window(new_message, existing_messages, window_seconds=60):
    new_time = new_message["ingestion_timestamp"]
    group_id = new_message["message_group_id"]
    
    for msg in existing_messages:
        if (msg["message_group_id"] == group_id and 
            abs(msg["ingestion_timestamp"] - new_time) <= window_seconds and
            msg["data_fingerprint"] == new_message["data_fingerprint"]):
            return True
    return False
```

### 4. **Sequence-Based Detection**
```python
def is_out_of_order_duplicate(new_message, last_processed_sequence, session_id):
    if (new_message["session_id"] == session_id and 
        new_message["message_sequence"] <= last_processed_sequence):
        return True  # Potential duplicate or out-of-order
    return False
```

## Implementation Examples

### Redis-Based Deduplication Cache
```python
import redis
import json

class DeduplicationCache:
    def __init__(self, redis_host='localhost', redis_port=6379, ttl=3600):
        self.redis = redis.Redis(host=redis_host, port=redis_port)
        self.ttl = ttl
    
    def is_duplicate(self, message):
        key = f"msg:{message['content_hash']}"
        if self.redis.exists(key):
            return True
        
        # Store for future deduplication
        self.redis.setex(key, self.ttl, json.dumps({
            'message_id': message['message_id'],
            'timestamp': message['ingestion_timestamp'],
            'group_id': message['message_group_id']
        }))
        return False
    
    def is_business_duplicate(self, message):
        key = f"biz:{message['data_fingerprint']}"
        return self.redis.exists(key)
```

### In-Memory Deduplication (Small Scale)
```python
from collections import defaultdict, deque
import time

class InMemoryDeduplicator:
    def __init__(self, max_age_seconds=300, max_size_per_group=1000):
        self.message_cache = defaultdict(deque)
        self.fingerprint_cache = defaultdict(deque)
        self.max_age = max_age_seconds
        self.max_size = max_size_per_group
    
    def is_duplicate(self, message):
        group_id = message["message_group_id"]
        fingerprint = message["data_fingerprint"]
        timestamp = message["ingestion_timestamp"]
        
        # Clean old entries
        self._cleanup_old_entries(group_id, timestamp)
        
        # Check for business duplicate
        if fingerprint in [msg["data_fingerprint"] for msg in self.message_cache[group_id]]:
            return True
        
        # Add to cache
        self.message_cache[group_id].append({
            "data_fingerprint": fingerprint,
            "message_id": message["message_id"],
            "timestamp": timestamp
        })
        
        # Limit cache size
        if len(self.message_cache[group_id]) > self.max_size:
            self.message_cache[group_id].popleft()
        
        return False
    
    def _cleanup_old_entries(self, group_id, current_time):
        cache = self.message_cache[group_id]
        while cache and (current_time - cache[0]["timestamp"]) > self.max_age:
            cache.popleft()
```

## Processing Service Integration

### Recommended Flow
```python
def process_kafka_message(message):
    # 1. Parse message
    data = json.loads(message.value.decode('utf-8'))
    
    # 2. Check for duplicates
    if deduplicator.is_duplicate(data):
        logger.info("Duplicate message detected", 
                   message_id=data["message_id"],
                   group_id=data["message_group_id"])
        return  # Skip processing
    
    # 3. Process business logic
    process_business_data(data)
    
    # 4. Update sequence tracking (optional)
    update_last_processed_sequence(data["session_id"], data["message_sequence"])
```

## Message Group ID Patterns

The producer generates group IDs based on data type and key identifier:

- **Stock Data**: `stock-{SYMBOL}` (e.g., `stock-RELIANCE`)
- **Order Data**: `order-{ORDER_ID}` (e.g., `order-12345`)
- **Position Data**: `position-{SYMBOL/ISIN}` (e.g., `position-INE002A01018`)
- **General**: `{TYPE}-{IDENTIFIER}`

## Monitoring and Alerting

### Metrics to Track
```python
# Duplicate detection rates
duplicate_rate = duplicates_detected / total_messages_processed

# Processing delays
processing_delay = current_time - message["ingestion_timestamp"]

# Out-of-order messages
out_of_order_count = messages_with_sequence < last_processed_sequence
```

### Example Monitoring
```python
def monitor_message_flow(message):
    metrics = {
        "message_id": message["message_id"],
        "group_id": message["message_group_id"],
        "processing_time": time.time() - message["ingestion_timestamp"],
        "sequence": message["message_sequence"],
        "is_duplicate": False  # Set based on deduplication result
    }
    
    # Send to monitoring system (Prometheus, DataDog, etc.)
    send_metrics(metrics)
```

## Best Practices

1. **Choose the Right Strategy**: Use `data_fingerprint` for business duplicates, `content_hash` for exact duplicates
2. **Set Appropriate TTL**: Balance memory usage vs. duplicate detection window
3. **Monitor Performance**: Track deduplication rates and processing latency
4. **Handle Edge Cases**: Out-of-order messages, service restarts, clock skew
5. **Log Duplicates**: Keep audit trail of detected duplicates for debugging

## Configuration Example

```python
# In your processing service config
DEDUPLICATION_CONFIG = {
    "strategy": "business_fingerprint",  # or "exact_match"
    "cache_ttl_seconds": 3600,          # 1 hour
    "window_seconds": 300,              # 5 minutes for time-window detection
    "max_cache_size": 10000,            # Per group
    "enable_sequence_check": True,
    "redis_host": "localhost",
    "redis_port": 6379
}
```

This approach gives you robust protection against data corruption from duplicates while maintaining high performance!