#!/bin/bash
echo "Запуск интеграционных тестов в Docker сети..."

# Проверяем что контейнеры запущены
if ! docker-compose ps | grep -q "Up"; then
    echo "Запускаем Docker контейнеры..."
    docker-compose up -d
    sleep 30
fi

# Запускаем тесты внутри контейнера приложения
docker exec kafka-app python -c "
import sys
sys.path.append('/app')
from tests.integration.test_integration import TestKafkaIntegration
import unittest

# Запускаем тесты
suite = unittest.TestLoader().loadTestsFromTestCase(TestKafkaIntegration)
runner = unittest.TextTestRunner(verbosity=2)
result = runner.run(suite)

# Выводим результат
print(f'\nРезультат: {result.testsRun} тестов, {len(result.failures)} провалено, {len(result.errors)} ошибок')
exit(0 if result.wasSuccessful() else 1)
"

echo "Интеграционные тесты завершены"
