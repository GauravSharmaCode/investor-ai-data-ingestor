# Use Python 3.11 slim image
FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Set environment variables
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first for better Docker layer caching
COPY requirements.txt ./

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy application files
COPY src/ ./src/
COPY .env* ./
COPY mock_main.py ./

# Create necessary directories
RUN mkdir -p /app/logs

# For mock mode, we don't need the growwapi package
# Set environment for mock mode
ENV MOCK_MODE=true

# Health check (simplified since no FastAPI)
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD pgrep python || exit 1

# Run the mock application
CMD ["python", "mock_main.py"]