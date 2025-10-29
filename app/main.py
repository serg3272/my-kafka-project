import sys
import os
import time

# Простой импорт из той же директории
from kafka_client import KafkaClient

def wait_for_kafka():
    """Ожидает пока Kafka станет доступен"""
    kafka_client = KafkaClient()
    
    if not kafka_client.wait_for_kafka(timeout=90):
        print("ERROR: Kafka не доступен после 90 секунд ожидания")
        return False
    
    print("Kafka готов!")
    kafka_client.close()
    return True

def produce_message():
    try:
        kafka_client = KafkaClient()
        message = {'text': 'Hello, Kafka from Python!', 'timestamp': time.time()}
        
        success = kafka_client.send_message('test-topic', message, max_retries=5)
        
        if success:
            print('✅ Сообщение отправлено:', message)
        else:
            print('❌ Не удалось отправить сообщение')
        
        kafka_client.close()
        return success
        
    except Exception as e:
        print(f"❌ Ошибка отправки сообщения: {e}")
        return False

def consume_messages_simple():
    """Простая версия consumer используя kafka-python"""
    try:
        from kafka import KafkaConsumer
        import json
        
        print("🔍 Создаем consumer...")
        consumer = KafkaConsumer(
            'test-topic',
            bootstrap_servers='kafka:9092',
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            consumer_timeout_ms=10000
        )
        
        print("📨 Чтение сообщений...")
        message_count = 0
        
        for message in consumer:
            print(f'✅ Сообщение получено: {message.value}')
            message_count += 1
            # Читаем максимум 5 сообщений
            if message_count >= 5:
                break
        
        consumer.close()
        
        if message_count == 0:
            print("❌ Сообщения не найдены")
        else:
            print(f"✅ Получено сообщений: {message_count}")
            
        return message_count > 0
        
    except Exception as e:
        print(f"❌ Ошибка чтения сообщений: {e}")
        return False

def test_kafka_directly():
    """Прямой тест Kafka через командную строку"""
    print("\n🔍 Прямая проверка Kafka...")
    print("Проверка сообщений в test-topic:")
    os.system("docker exec kafka kafka-console-consumer --topic test-topic --bootstrap-server localhost:9092 --from-beginning --timeout-ms 3000 --max-messages 3")

if __name__ == '__main__':
    print("🚀 Запуск Kafka приложения...")
    
    if not wait_for_kafka():
        print("❌ FAILED: Не удалось подключиться к Kafka")
        sys.exit(1)
    
    # Отправляем сообщение
    if produce_message():
        print("⏳ Даем время для обработки сообщения...")
        time.sleep(3)
        
        # Читаем сообщения используя kafka-python (более надежный)
        if consume_messages_simple():
            print("🎉 SUCCESS: Тест завершен успешно!")
            sys.exit(0)
        else:
            print("⚠️  Проблема с чтением сообщений, проверяем Kafka напрямую...")
            test_kafka_directly()
            print("❌ FAILED: Ошибка при чтении сообщений")
            sys.exit(1)
    else:
        print("❌ FAILED: Ошибка при отправке сообщений")
        sys.exit(1)
