import sys
import os
import time

# Явно добавляем путь для импорта
sys.path.insert(0, '/app/app')

from confluent_kafka import Producer, Consumer, KafkaError, KafkaException
import json
import logging
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class KafkaClient:
    def __init__(self, bootstrap_servers=None):
        self.bootstrap_servers = bootstrap_servers or os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        self.producer = None
        self.consumer = None
    
    def wait_for_kafka(self, timeout=60):
        """Ожидает пока Kafka станет доступен"""
        logger.info(f"Ожидание Kafka на {self.bootstrap_servers}...")
        start_time = time.time()
        
        while time.time() - start_time < timeout:
            try:
                # Пробуем создать временный producer для проверки подключения
                temp_producer = Producer({
                    'bootstrap.servers': self.bootstrap_servers,
                    'message.timeout.ms': 5000
                })
                # Пробуем отправить тестовое сообщение
                temp_producer.produce('test-connection', b'test')
                temp_producer.poll(1)
                temp_producer.flush(2)
                temp_producer = None
                logger.info("Kafka готов!")
                return True
            except Exception as e:
                logger.debug(f"Kafka еще не готов: {e}")
                time.sleep(2)
        
        logger.error(f"Kafka не стал доступен в течение {timeout} секунд")
        return False
    
    def create_producer(self, max_retries=3):
        """Создает Kafka producer с повторными попытками"""
        for attempt in range(max_retries):
            try:
                self.producer = Producer({
                    'bootstrap.servers': self.bootstrap_servers,
                    'message.timeout.ms': 30000,
                    'retries': 3,
                    'socket.keepalive.enable': True
                })
                logger.info("Kafka producer создан успешно")
                return self.producer
            except Exception as e:
                logger.warning(f"Попытка {attempt + 1}/{max_retries} создания producer не удалась: {e}")
                if attempt < max_retries - 1:
                    time.sleep(5)
                else:
                    logger.error(f"Не удалось создать producer после {max_retries} попыток")
                    raise
    
    def create_consumer(self, topic, group_id='test-group', max_retries=3):
        """Создает Kafka consumer с повторными попытками"""
        for attempt in range(max_retries):
            try:
                self.consumer = Consumer({
                    'bootstrap.servers': self.bootstrap_servers,
                    'group.id': group_id,
                    'auto.offset.reset': 'earliest',
                    'enable.auto.commit': True,
                    'session.timeout.ms': 10000,
                    'socket.keepalive.enable': True
                })
                self.consumer.subscribe([topic])
                logger.info(f"Kafka consumer создан для топика: {topic}")
                return self.consumer
            except Exception as e:
                logger.warning(f"Попытка {attempt + 1}/{max_retries} создания consumer не удалась: {e}")
                if attempt < max_retries - 1:
                    time.sleep(5)
                else:
                    logger.error(f"Не удалось создать consumer после {max_retries} попыток")
                    raise
    
    def send_message(self, topic, message, max_retries=3):
        """Отправляет сообщение в топик с повторными попытками"""
        if not self.producer:
            self.create_producer()
        
        for attempt in range(max_retries):
            try:
                # Callback для обработки доставки
                delivery_success = [False]
                
                def delivery_callback(err, msg):
                    if err:
                        logger.error(f"Ошибка доставки: {err}")
                        delivery_success[0] = False
                    else:
                        logger.info(f"Сообщение доставлено в {msg.topic()} [{msg.partition()}]")
                        delivery_success[0] = True
                
                self.producer.produce(
                    topic, 
                    json.dumps(message).encode('utf-8'),
                    callback=delivery_callback
                )
                self.producer.poll(1)  # Обрабатываем события доставки
                
                # Ждем подтверждения доставки
                self.producer.flush(5)
                
                if delivery_success[0]:
                    logger.info(f"Сообщение отправлено в топик {topic}: {message}")
                    return True
                else:
                    raise Exception("Сообщение не было доставлено")
                    
            except Exception as e:
                logger.warning(f"Попытка {attempt + 1}/{max_retries} отправки сообщения не удалась: {e}")
                if attempt < max_retries - 1:
                    time.sleep(2)
                    # Пересоздаем producer при ошибке
                    if self.producer:
                        self.producer = None
                    self.create_producer()
                else:
                    logger.error(f"Не удалось отправить сообщение после {max_retries} попыток")
                    raise
        
        return False
    
    def consume_message(self, timeout=10.0, max_retries=3):
        """Читает одно сообщение с повторными попытками"""
        if not self.consumer:
            raise Exception("Consumer не создан")
        
        for attempt in range(max_retries):
            try:
                msg = self.consumer.poll(timeout)
                
                if msg is None:
                    return None
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug("Достигнут конец раздела")
                        return None
                    elif msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        logger.warning(f"Топик еще не создан: {msg.error()}")
                        if attempt < max_retries - 1:
                            time.sleep(2)
                            continue
                        else:
                            return None
                    else:
                        logger.error(f"Ошибка consumer: {msg.error()}")
                        if attempt < max_retries - 1:
                            time.sleep(2)
                            continue
                        else:
                            return None
                
                data = json.loads(msg.value().decode('utf-8'))
                logger.info(f"Сообщение получено: {data}")
                return data
                
            except Exception as e:
                logger.warning(f"Попытка {attempt + 1}/{max_retries} чтения сообщения не удалась: {e}")
                if attempt < max_retries - 1:
                    time.sleep(2)
                else:
                    logger.error(f"Не удалось прочитать сообщение после {max_retries} попыток")
                    return None
        
        return None
    
    def close(self):
        """Закрывает соединения"""
        if self.producer:
            try:
                self.producer.flush(10)  # Ждем до 10 секунд для отправки оставшихся сообщений
            except Exception as e:
                logger.warning(f"Ошибка при flush producer: {e}")
        if self.consumer:
            try:
                self.consumer.close()
            except Exception as e:
                logger.warning(f"Ошибка при закрытии consumer: {e}")
        logger.info("Kafka соединения закрыты")
