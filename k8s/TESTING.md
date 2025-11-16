# Testing Kubernetes Deployment

## 1. Enable Kubernetes in Docker Desktop
- Open Docker Desktop
- Go to Settings → Kubernetes
- Check "Enable Kubernetes"
- Click "Apply & Restart"

## 2. Build and deploy
```bash
# Build the image
docker build -t my-kafka-app:latest .

# Deploy to Kubernetes
kubectl apply -f k8s/kafka-demo-deployment.yaml

# Wait for all pods to be ready
kubectl wait --for=condition=ready pod -l app=kafka-app -n kafka-demo --timeout=300s
# Check all resources
kubectl get all -n kafka-demo

# Check pods status
kubectl get pods -n kafka-demo

# Check application logs
kubectl logs -n kafka-demo deployment/kafka-app -f
# Port forward Kafka UI
kubectl port-forward -n kafka-demo service/kafka-ui 8080:8080
# Open http://localhost:8080 in browser

### Обновление .gitlab-ci.yml:
```bash
cat >> .gitlab-ci.yml << 'EOF'

.deploy_k8s: &deploy_k8s
  stage: deploy
  image: 
    name: bitnami/kubectl:latest
    entrypoint: [""]
  script:
    - kubectl apply -f k8s/kafka-demo-deployment.yaml
    - kubectl rollout status deployment/kafka-app -n kafka-demo --timeout=300s
    - echo "Kubernetes deployment completed successfully"

deploy_to_kubernetes:
  <<: *deploy_k8s
  only:
    - main
  when: manual

deploy_staging:
  <<: *deploy_k8s
  only:
    - develop
  when: manual
