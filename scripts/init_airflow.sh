#!/usr/bin/env bash


set -e

echo "Waiting for data_warehouse to be ready..."
until pg_isready -h data_warehouse -U postgres > /dev/null 2>&1; do
  sleep 3
done
echo "Database is ready."

echo "Running Airflow DB migration..."
airflow db migrate

echo "👤 Creating admin user if not exists..."
airflow users create \
  --username admin \
  --password admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com || echo "User already exists, skipping."

echo "Airflow initialized successfully."
exit 0
