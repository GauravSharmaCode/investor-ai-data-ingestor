# Investor AI Data Ingestion Service

A high-performance microservice for ingesting real-time financial data from market APIs into Apache Kafka with comprehensive message deduplication. Features advanced data enrichment, fingerprinting, and session-based tracking for reliable financial data processing.

## 🎯 Key Features

- **Message Deduplication System**: Comprehensive duplicate detection with unique message IDs, content hashing, and business fingerprinting
- **Financial Data Protection**: Multi-layer deduplication prevents data corruption in financial calculations  
- **Real-time Data Processing**: Handles stocks, orders, and positions data with proper buffering
- **Session Tracking**: UUID-based session management with incremental message sequencing
- **Kafka Integration**: Robust producer with automatic topic creation and health monitoring
- **Docker Ready**: Full containerization with Docker Compose orchestration

## 🏗️ Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    Investor AI Data Ingestion Service           │
│                                                                 │
│  ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐ │
│  │   Mock Data     │    │   Message       │    │     Kafka       │ │
│  │   Generator     │───▶│ Enrichment &    │───▶│   Producer      │ │
│  │                 │    │ Deduplication   │    │                 │ │
│  │ • Stock Data    │    │                 │    │ • Auto Topics   │ │
│  │ • Order Data    │    │ • Message IDs   │    │ • Health Check  │ │
│  │ • Position Data │    │ • Content Hash  │    │ • Batch Send    │ │
│  └─────────────────┘    │ • Fingerprints  │    └─────────────────┘ │
│                         │ • Session Track │                       │
│                         └─────────────────┘                       │
└─────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────┐
│                        Kafka Topics                            │
│                                                                 │
│  • investor-ai-stocks-data     (Stock market data)             │
│  • investor-ai-orders-data     (Order executions)              │
│  • investor-ai-positions-data  (Position updates)              │
│  • market-data-ingestion       (Main processing topic)         │
└─────────────────────────────────────────────────────────────────┘
```

## � Message Deduplication System

Each message includes comprehensive metadata for duplicate detection:

```json
{
  "data": {...},
  "message_id": "123e4567-e89b-12d3-a456-426614174000",
  "message_group_id": "stock-data-AAPL", 
  "message_sequence": 42,
  "session_id": "session-abc123",
  "content_hash": "a1b2c3d4...",
  "data_fingerprint": "AAPL-NSE-1699123456",
  "service": "investor-ai-data-ingestion-service",
  "version": "1.0.0",
  "environment": "development",
  "ingestion_timestamp": "2025-11-06T02:52:46.749Z"
}
```

## 📁 Project Structure

```
/investor-ai-data-injestor-service
├── src/
│   ├── main.py              # Service entrypoint and orchestration
│   ├── producer.py          # Enhanced Kafka producer with deduplication
│   ├── mock_api_client.py   # Mock data generator for development/testing
│   ├── config.py            # Configuration management
│   └── utils/
│       └── logger.py        # Structured logging setup
├── scripts/
│   └── README.md            # Kafka management utilities documentation
├── logs/                    # Log files directory (auto-created)
├── requirements.txt         # Python dependencies
├── Dockerfile              # Container definition
├── docker-compose.yml      # Multi-service environment (Kafka, UI, etc.)
├── DEDUPLICATION_GUIDE.md  # Complete deduplication implementation guide
├── IMPLEMENTATION_SUCCESS.md # Implementation status and features
└── README.md
```

## 🔧 Configuration

### Environment Variables

Key configuration in `.env` file:

```bash
# Service Configuration
ENVIRONMENT=development
SERVICE_NAME=investor-ai-data-ingestion-service

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_INGESTION_TOPIC=market-data-ingestion
KAFKA_TOPIC_STOCKS=investor-ai-stocks-data
KAFKA_TOPIC_ORDERS=investor-ai-orders-data
KAFKA_TOPIC_POSITIONS=investor-ai-positions-data

# Data Collection (Mock Mode)
DATA_COLLECTION_INTERVAL=2
BUFFER_SIZE=100
FLUSH_INTERVAL=3

# Logging Configuration
LOG_LEVEL=INFO
LOG_FORMAT=json
LOG_FILE=logs/investor-ai-ingestion-service.log
```

### Kafka Topics

The service publishes to the following topics:

- **`market-data-ingestion`**: Main topic for downstream stream processing
- **`investor-ai-stocks-data`**: Real-time stock prices and market data
- **`investor-ai-orders-data`**: Order updates and trade executions  
- **`investor-ai-positions-data`**: Position updates and holdings data

## 🚀 Quick Start

### Prerequisites

- Docker and Docker Compose
- No API credentials needed (runs in mock mode)

### Development Setup

1. **Clone and navigate to the repository**:
   ```bash
   cd investor-ai-data-injestor-service
   ```

2. **Start the complete environment**:
   ```bash
   docker compose up -d
   ```

3. **Monitor service status**:
   ```bash
   docker compose logs investor-ai-data-ingestion-service -f
   ```

4. **Access Kafka UI**: 
   - Open http://localhost:8080
   - View topics and messages with deduplication metadata

5. **Check message deduplication**:
   - Each message includes unique `message_id` and `content_hash`
   - Messages are grouped by `message_group_id` for logical deduplication

### Processing Service Integration

For downstream services consuming these messages, see `DEDUPLICATION_GUIDE.md` for complete implementation patterns.

## 📊 Data Flow & Deduplication

### Message Structure

Every message includes deduplication metadata:

```json
{
  "data": {...original_data...},
  "message_id": "unique-uuid",
  "message_group_id": "stock-data-AAPL",
  "message_sequence": 123,
  "session_id": "session-uuid", 
  "content_hash": "sha256-hash",
  "data_fingerprint": "business-logic-fingerprint",
  "service": "investor-ai-data-ingestion-service",
  "ingestion_timestamp": "2025-11-06T02:52:46.749Z"
}
```

### Deduplication Strategies

1. **Message ID**: Unique UUID per message
2. **Content Hash**: SHA-256 of data content  
3. **Business Fingerprint**: Domain-specific duplicate detection
4. **Session Tracking**: Sequence-based detection within sessions

## 🔍 Monitoring

### Real-time Status

```bash
# View live logs
docker compose logs investor-ai-data-ingestion-service -f

# Check all services  
docker compose ps

# Access Kafka UI
open http://localhost:8080
```

### Health Checks

- Service health monitoring via Docker
- Kafka connectivity validation
- Buffer status tracking
- Message throughput metrics

## 🧪 Testing & Validation

### Quick Validation

```bash
# Check topics are created
docker compose exec investor-ai-kafka kafka-topics --bootstrap-server localhost:9092 --list

# Consume messages to verify structure
docker compose exec investor-ai-kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic investor-ai-stocks-data --from-beginning
```

## � Documentation

- **`DEDUPLICATION_GUIDE.md`**: Complete guide for implementing message deduplication in processing services
- **`IMPLEMENTATION_SUCCESS.md`**: Detailed implementation status and features
- **`scripts/README.md`**: Kafka management utilities

## 🐳 Docker Deployment

### Complete Stack

```bash
# Start everything
docker compose up -d

# Scale the data ingestion service
docker compose up -d --scale investor-ai-data-ingestion-service=2

# Cleanup
docker compose down -v
```

## 🤝 Contributing

1. Maintain message format compatibility for deduplication
2. Add comprehensive logging for debugging  
3. Include message metadata for all new data types
4. Update deduplication guides for new message patterns

## 📄 License

This project is licensed under the MIT License.