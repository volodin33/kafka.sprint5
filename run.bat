@echo off
setlocal

set "KAFKA_COMPOSE=%~dp0docker-compose.yml"
set "NET_COMPOSE=%~dp0csharp\docker-compose.app.yml"
set "JAVA_COMPOSE=%~dp0java\docker-compose.app.yml"

if /i "%~1"=="net" set "APP_COMPOSE=%NET_COMPOSE%"
if /i "%~1"=="java" set "APP_COMPOSE=%JAVA_COMPOSE%"
if not defined APP_COMPOSE (
    echo Usage: run.bat net ^| run.bat java
    exit /b 1
)

if exist "%NET_COMPOSE%" docker compose -f "%NET_COMPOSE%" down
if exist "%JAVA_COMPOSE%" docker compose -f "%JAVA_COMPOSE%" down

docker compose -f "%KAFKA_COMPOSE%" up -d kafka-0 kafka-1 kafka-2 || exit /b 1
ping -n 20 127.0.0.1 >nul

set ADMIN=docker compose -f "%KAFKA_COMPOSE%" run --rm -T admin
set "CONNECTION=--bootstrap-server kafka-0:9092,kafka-1:9092,kafka-2:9092 --command-config /admin/admin.properties"
set CREATE_TOPIC=%ADMIN% /opt/kafka/bin/kafka-topics.sh %CONNECTION% --create --if-not-exists --topic
set ACL=%ADMIN% /opt/kafka/bin/kafka-acls.sh %CONNECTION% --add --allow-principal

%CREATE_TOPIC% topic-1 || exit /b 1
%CREATE_TOPIC% topic-2 || exit /b 1

%ACL% User:CN=producer --topic topic-1 --topic topic-2 --operation Write --operation Describe || exit /b 1
%ACL% User:CN=consumer --topic topic-1 --operation Read --operation Describe || exit /b 1
%ACL% User:CN=consumer --topic topic-2 --operation Describe || exit /b 1
%ACL% User:CN=consumer --group spp5- --resource-pattern-type prefixed --operation Read || exit /b 1

docker compose -f "%APP_COMPOSE%" up --build
