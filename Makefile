.PHONY: test unit integration build deploy clean

test: unit 

unit:
	@echo "Запуск unit тестов..."
	@python -m pytest tests/unit/ -v

integration:
	@echo "Запуск интеграционных тестов в Docker..."
	@./run_integration_docker.sh

integration-local:
	@echo "Запуск локальных интеграционных тестов..."
	@echo "Убедитесь, что Kafka запущен: docker-compose up -d"
	@sleep 10
	@python -m pytest tests/integration/ -v -s

all-tests:
	@echo "Запуск всех тестов..."
	@python run_all_tests.py

build:
	@echo "Сборка Docker образов..."
	@docker-compose build

deploy:
	@echo "Запуск приложения..."
	@docker-compose up -d

clean:
	@echo "Очистка..."
	@docker-compose down
	@docker system prune -f

logs:
	@docker-compose logs -f kafka-app

status:
	@docker-compose ps

test-app:
	@echo "Тестирование приложения..."
	@docker-compose up -d
	@sleep 30
	@docker logs kafka-app
