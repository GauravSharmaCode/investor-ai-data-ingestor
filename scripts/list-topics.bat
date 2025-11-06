@echo off
REM List all Kafka topics

echo Listing Kafka topics...

REM Set Kafka installation path (adjust as needed)
set KAFKA_HOME=kafka_2.13-2.8.0
set KAFKA_BIN=%KAFKA_HOME%\bin\windows

REM Set broker address
set BOOTSTRAP_SERVERS=localhost:9092

echo.
echo Available topics:
echo ================
%KAFKA_BIN%\kafka-topics.bat --list --bootstrap-server %BOOTSTRAP_SERVERS%

echo.
echo Topic details:
echo ==============
for /f %%i in ('%KAFKA_BIN%\kafka-topics.bat --list --bootstrap-server %BOOTSTRAP_SERVERS%') do (
    echo.
    echo Topic: %%i
    %KAFKA_BIN%\kafka-topics.bat --describe --topic %%i --bootstrap-server %BOOTSTRAP_SERVERS%
)

pause