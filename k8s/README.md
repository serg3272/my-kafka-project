# Kubernetes Deployment Instructions

## Prerequisites
- Kubernetes cluster (Docker Desktop, Minikube, or cloud provider)
- kubectl configured

## Deployment Steps

### 1. Build Docker image
```bash
docker build -t my-kafka-app:latest .
# Apply all manifests
kubectl apply -f k8s/kafka-demo-deployment.yaml

# Check deployment status
kubectl get all -n kafka-demo

# Check pods
kubectl get pods -n kafka-demo

# Check services
kubectl get services -n kafka-demo
# Get Kafka UI URL
kubectl port-forward -n kafka-demo service/kafka-ui 8080:8080
# Then open: http://localhost:8080

# Check application logs
kubectl logs -n kafka-demo deployment/kafka-app -f
# Run tests inside the cluster
kubectl exec -n kafka-demo deployment/kafka-app -- python -m pytest tests/unit/ -v
kubectl delete -f k8s/kafka-demo-deployment.yaml
