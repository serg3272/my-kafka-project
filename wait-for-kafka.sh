#!/bin/bash
# Ожидание готовности Kafka

echo "Ожидание Kafka на kafka:9092..."
while ! nc -z kafka 9092; do
  sleep 1
done

echo "Kafka готов!"
