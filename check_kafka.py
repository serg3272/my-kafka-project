#!/usr/bin/env python3
import socket
import time
import sys

def check_kafka_ready(host='kafka', port=9092, timeout=60):
    print(f"Ожидание Kafka на {host}:{port}...")
    start_time = time.time()
    
    while time.time() - start_time < timeout:
        try:
            with socket.create_connection((host, port), timeout=5):
                print("Kafka готов!")
                return True
        except (socket.timeout, ConnectionRefusedError, OSError):
            print(".", end="", flush=True)
            time.sleep(2)
    
    print(f"\nОшибка: Kafka не доступен после {timeout} секунд")
    return False

if __name__ == "__main__":
    if check_kafka_ready():
        sys.exit(0)
    else:
        sys.exit(1)
