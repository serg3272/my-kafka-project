import unittest
from unittest.mock import Mock, patch, MagicMock
import sys
import os
import json

# Добавляем путь для импорта
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))

from app.kafka_client import KafkaClient

class TestKafkaClient(unittest.TestCase):
    
    def setUp(self):
        self.kafka_client = KafkaClient(bootstrap_servers='localhost:9092')
    
    def tearDown(self):
        if self.kafka_client:
            self.kafka_client.close()
    
    @patch('app.kafka_client.Producer')
    def test_create_producer_success(self, mock_producer_class):
        """Тест успешного создания producer"""
        mock_producer = Mock()
        mock_producer_class.return_value = mock_producer
        
        result = self.kafka_client.create_producer()
        
        mock_producer_class.assert_called_once_with({
            'bootstrap.servers': 'localhost:9092',
            'message.timeout.ms': 30000,
            'retries': 3
        })
        self.assertEqual(result, mock_producer)
        self.assertEqual(self.kafka_client.producer, mock_producer)
    
    @patch('app.kafka_client.Consumer')
    def test_create_consumer_success(self, mock_consumer_class):
        """Тест успешного создания consumer"""
        mock_consumer = Mock()
        mock_consumer_class.return_value = mock_consumer
        
        topic = 'test-topic'
        result = self.kafka_client.create_consumer(topic)
        
        expected_config = {
            'bootstrap.servers': 'localhost:9092',
            'group.id': 'test-group',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'session.timeout.ms': 10000
        }
        mock_consumer_class.assert_called_once_with(expected_config)
        mock_consumer.subscribe.assert_called_once_with([topic])
        self.assertEqual(result, mock_consumer)
        self.assertEqual(self.kafka_client.consumer, mock_consumer)
    
    @patch('app.kafka_client.Producer')
    def test_send_message_success(self, mock_producer_class):
        """Тест успешной отправки сообщения"""
        # Создаем mock producer
        mock_producer = Mock()
        mock_producer_class.return_value = mock_producer
        
        # Устанавливаем producer напрямую
        self.kafka_client.producer = mock_producer
        
        topic = 'test-topic'
        message = {'key': 'value'}
        self.kafka_client.send_message(topic, message)
        
        # Проверяем что produce был вызван с правильными аргументами
        mock_producer.produce.assert_called_once()
        
        # Получаем аргументы вызова
        call_args = mock_producer.produce.call_args
        self.assertEqual(call_args[0][0], topic)  # Первый аргумент - topic
        
        # Проверяем что второй аргумент - закодированный JSON
        encoded_message = call_args[0][1]
        self.assertEqual(encoded_message, json.dumps(message).encode('utf-8'))
        
        # Проверяем что callback передан
        self.assertIn('callback', call_args[1])
        self.assertTrue(callable(call_args[1]['callback']))
        
        mock_producer.poll.assert_called_once_with(0)
    
    @patch('app.kafka_client.Producer') 
    def test_send_message_creates_producer_if_none(self, mock_producer_class):
        """Тест что send_message создает producer если его нет"""
        mock_producer = Mock()
        mock_producer_class.return_value = mock_producer
        
        # Убеждаемся что producer изначально None
        self.assertIsNone(self.kafka_client.producer)
        
        topic = 'test-topic'
        message = {'key': 'value'}
        self.kafka_client.send_message(topic, message)
        
        # Проверяем что producer был создан
        mock_producer_class.assert_called_once()
        self.assertEqual(self.kafka_client.producer, mock_producer)
        mock_producer.produce.assert_called_once()
    
    @patch('app.kafka_client.Consumer')
    def test_consume_message_success(self, mock_consumer_class):
        """Тест успешного чтения сообщения"""
        mock_consumer = Mock()
        mock_message = Mock()
        mock_message.error.return_value = None
        mock_message.value.return_value = b'{"test": "data"}'
        mock_consumer.poll.return_value = mock_message
        mock_consumer_class.return_value = mock_consumer
        
        self.kafka_client.create_consumer('test-topic')
        result = self.kafka_client.consume_message()
        
        self.assertEqual(result, {'test': 'data'})
        mock_consumer.poll.assert_called_once_with(10.0)
    
    @patch('app.kafka_client.Consumer')
    def test_consume_message_no_message(self, mock_consumer_class):
        """Тест чтения когда нет сообщений"""
        mock_consumer = Mock()
        mock_consumer.poll.return_value = None
        mock_consumer_class.return_value = mock_consumer
        
        self.kafka_client.create_consumer('test-topic')
        result = self.kafka_client.consume_message(timeout=1.0)
        
        self.assertIsNone(result)
        mock_consumer.poll.assert_called_once_with(1.0)
    
    def test_close_with_producer_and_consumer(self):
        """Тест закрытия соединений"""
        mock_producer = Mock()
        mock_consumer = Mock()
        
        self.kafka_client.producer = mock_producer
        self.kafka_client.consumer = mock_consumer
        
        self.kafka_client.close()
        
        mock_producer.flush.assert_called_once_with(10)
        mock_consumer.close.assert_called_once()
    
    def test_simple_assertion(self):
        """Простой тест для проверки работы"""
        self.assertEqual(1 + 1, 2)
        self.assertTrue(True)

if __name__ == '__main__':
    unittest.main()
