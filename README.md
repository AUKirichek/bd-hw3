

### Домашнее задание №3: подготовка данных и запросы на PySpark с запуском через Apache Airflow.

## Запуск

Собрать образ и выполнить инициализацию Airflow:

```bash
docker compose build airflow-worker
docker compose up airflow-init
```

После запуск контейнера:

```bash
docker compose up -d
```

Открыть http://localhost:8080.

- Логин: `airflow`
- Пароль: `airflow`
- Название DAG: `bookings_analytics`