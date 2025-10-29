#!/usr/bin/env python3
import sys
import os

# Тестируем разные пути импорта
paths_to_test = [
    '/app',
    '/app/app', 
    '.',
    os.path.dirname(__file__)
]

for path in paths_to_test:
    sys.path.insert(0, path)
    try:
        from kafka_client import KafkaClient
        print(f"✅ Успешный импорт из: {path}")
        break
    except ImportError as e:
        print(f"❌ Ошибка импорта из {path}: {e}")
    except Exception as e:
        print(f"⚠️  Другая ошибка из {path}: {e}")
