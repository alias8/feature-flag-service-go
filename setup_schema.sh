#!/bin/bash

  # Start the database
  docker-compose up -d db

  # Wait for postgres to be ready
  echo "Waiting for Postgres to be ready..."
  until docker-compose exec db pg_isready -U jameskirk -d featureflags > /dev/null 2>&1; do
    sleep 1
  done
  echo "Postgres is ready!"

  # Run the schema
  docker-compose exec -T db psql -U jameskirk -d featureflags < schema.sql

  echo "Schema created!"
