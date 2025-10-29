FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Копируем app в правильную структуру
COPY app/ /app/app/

# Просто запускаем с явным путем
CMD ["sh", "-c", "sleep 45 && cd /app/app && python main.py"]
