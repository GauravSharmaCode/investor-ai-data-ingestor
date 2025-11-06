@echo off
REM Consume messages from a Kafka topic

if "%1"=="" (
    echo Usage: consume-messages.bat [topic-name]
    echo.
    echo Available topics:
    echo - market-data-ingestion
    echo - groww-stocks-data  
    echo - groww-orders-data
    echo - groww-positions-data
    pause
    exit /b 1
)

set TOPIC_NAME=%1

echo Consuming messages from topic: %TOPIC_NAME%
echo Press Ctrl+C to stop...
echo.

REM Set Kafka installation path (adjust as needed)
set KAFKA_HOME=kafka_2.13-2.8.0
set KAFKA_BIN=%KAFKA_HOME%\bin\windows

REM Set broker address
set BOOTSTRAP_SERVERS=localhost:9092

%KAFKA_BIN%\kafka-console-consumer.bat --topic %TOPIC_NAME% --from-beginning --bootstrap-server %BOOTSTRAP_SERVERS% --property print.key=true --property key.separator=" => "