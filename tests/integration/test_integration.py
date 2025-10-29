import unittest
import time
import sys
import os

# Добавляем путь для импорта
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))

from app.kafka_client import KafkaClient

class TestKafkaIntegration(unittest.TestCase):
    """Интеграционные тесты с реальным Kafka"""
    
    @classmethod
    def setUpClass(cls):
        """Настройка перед всеми тестами"""
        # Используем localhost для тестов вне Docker сети
        cls.kafka_client = KafkaClient(bootstrap_servers='localhost:9092')
        cls.test_topic = 'integration-test-topic'
        # Даем время Kafka на запуск
        time.sleep(10)
    
    @classmethod
    def tearDownClass(cls):
        """Очистка после всех тестов"""
        if cls.kafka_client:
            cls.kafka_client.close()
    
    def test_producer_consumer_integration(self):
        """Интеграционный тест отправки и получения сообщения"""
        test_message = {
            'test_id': 'integration_test_1',
            'timestamp': time.time(),
            'data': 'Integration test message'
        }
        
        # Отправляем сообщение
        self.kafka_client.send_message(self.test_topic, test_message)
        print(f"Отправлено сообщение: {test_message}")
        
        # Создаем consumer и читаем сообщения
        self.kafka_client.create_consumer(self.test_topic)
        
        # Читаем сообщение с таймаутом
        message_received = False
        received_data = None
        
        start_time = time.time()
        while time.time() - start_time < 30:  # 30 секунд таймаут
            message = self.kafka_client.consume_message(timeout=5.0)
            if message:
                received_data = message
                print(f"Получено сообщение: {received_data}")
                message_received = True
                break
        
        self.assertTrue(message_received, "Сообщение не было получено в течение 30 секунд")
        
        # Проверяем содержимое сообщения
        if received_data:
            self.assertEqual(received_data['test_id'], test_message['test_id'])
            self.assertEqual(received_data['data'], test_message['data'])
    
    def test_multiple_messages(self):
        """Тест отправки нескольких сообщений"""
        messages = [
            {'id': 1, 'content': 'First message'},
            {'id': 2, 'content': 'Second message'}, 
            {'id': 3, 'content': 'Third message'}
        ]
        
        # Отправляем несколько сообщений
        for msg in messages:
            self.kafka_client.send_message(self.test_topic, msg)
            print(f"Отправлено: {msg}")
        
        # Читаем сообщения
        self.kafka_client.create_consumer(self.test_topic, group_id='test-group-2')
        received_messages = []
        
        start_time = time.time()
        while time.time() - start_time < 30 and len(received_messages) < len(messages):
            message = self.kafka_client.consume_message(timeout=5.0)
            if message:
                received_messages.append(message)
                print(f"Получено: {message}")
        
        # Проверяем, что все сообщения получены
        self.assertEqual(len(received_messages), len(messages))
        
        # Проверяем содержимое (может быть в другом порядке)
        received_ids = {msg['id'] for msg in received_messages}
        expected_ids = {msg['id'] for msg in messages}
        self.assertEqual(received_ids, expected_ids)
    
    def test_basic_connection(self):
        """Базовый тест подключения к Kafka"""
        try:
            # Просто проверяем что можем создать producer и consumer
            producer = self.kafka_client.create_producer()
            consumer = self.kafka_client.create_consumer(self.test_topic, group_id='connection-test')
            
            self.assertIsNotNone(producer)
            self.assertIsNotNone(consumer)
            
            print("Базовое подключение к Kafka успешно")
            
        except Exception as e:
            self.fail(f"Ошибка подключения к Kafka: {e}")

if __name__ == '__main__':
    unittest.main()
