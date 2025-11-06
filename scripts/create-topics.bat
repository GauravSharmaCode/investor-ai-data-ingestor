@echo off
REM Create Kafka topics for the data ingestion service

echo Creating Kafka topics...

REM Set Kafka installation path (adjust as needed)
set KAFKA_HOME=kafka_2.13-2.8.0
set KAFKA_BIN=%KAFKA_HOME%\bin\windows

REM Set broker address
set BOOTSTRAP_SERVERS=localhost:9092

echo Creating topic: market-data-ingestion
%KAFKA_BIN%\kafka-topics.bat --create --topic market-data-ingestion --bootstrap-server %BOOTSTRAP_SERVERS% --partitions 3 --replication-factor 1

echo Creating topic: groww-stocks-data  
%KAFKA_BIN%\kafka-topics.bat --create --topic groww-stocks-data --bootstrap-server %BOOTSTRAP_SERVERS% --partitions 3 --replication-factor 1

echo Creating topic: groww-orders-data
%KAFKA_BIN%\kafka-topics.bat --create --topic groww-orders-data --bootstrap-server %BOOTSTRAP_SERVERS% --partitions 3 --replication-factor 1

echo Creating topic: groww-positions-data
%KAFKA_BIN%\kafka-topics.bat --create --topic groww-positions-data --bootstrap-server %BOOTSTRAP_SERVERS% --partitions 2 --replication-factor 1

echo.
echo Kafka topics created successfully!
echo.

echo Listing all topics:
%KAFKA_BIN%\kafka-topics.bat --list --bootstrap-server %BOOTSTRAP_SERVERS%

pause