#!/bin/bash

echo "Building Docker image..."
docker build -t my-kafka-app:latest .

echo "Deploying to Kubernetes..."
kubectl apply -f k8s/kafka-demo-deployment.yaml

echo "Waiting for pods to be ready..."
kubectl wait --for=condition=ready pod -l app=kafka-app -n kafka-demo --timeout=300s

echo "Deployment status:"
kubectl get all -n kafka-demo

echo ""
echo "To access Kafka UI, run:"
echo "kubectl port-forward -n kafka-demo service/kafka-ui 8080:8080"
echo "Then open: http://localhost:8080"
