# Kafka Scripts

This directory contains utility scripts for managing Kafka topics and monitoring.

## Available Scripts

### Topic Management

- `create-topics.sh`: Create all required Kafka topics
- `list-topics.sh`: List all Kafka topics
- `delete-topics.sh`: Delete all application topics (use with caution!)

### Monitoring

- `consumer-groups.sh`: List and monitor consumer groups
- `topic-info.sh`: Get detailed information about topics

### Data Utilities

- `consume-messages.sh`: Consume messages from specific topics
- `produce-test-message.sh`: Send test messages to topics

## Usage

Make scripts executable:
```bash
chmod +x scripts/*.sh
```

Run scripts from the project root:
```bash
./scripts/create-topics.sh
./scripts/list-topics.sh
```