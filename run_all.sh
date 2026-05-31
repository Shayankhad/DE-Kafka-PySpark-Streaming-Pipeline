#!/bin/bash

set -e

MYSQL="sudo mysql --local-infile=1"

echo "========================================"
echo "Starting Data Engineering Pipeline"
echo "========================================"

echo "[1/5] Creating database 'DS_CA2' (if it doesn't exist)..."
$MYSQL -e "CREATE DATABASE IF NOT EXISTS DS_CA2;"

echo "[2/5] Creating tables structure..."
$MYSQL < ./sql/create_tables.sql

echo "[3/5] Loading data from CSV..."
$MYSQL < ./sql/load_csv.sql

echo "[4/5] Running ETL processes (Inserting data)..."
$MYSQL < ./sql/insert_data.sql

echo "[5/5] Executing analytical queries..."
$MYSQL < ./sql/Business_Analytics_Queries.sql

echo "========================================"
echo "Pipeline execution completed successfully!"
echo "========================================"
