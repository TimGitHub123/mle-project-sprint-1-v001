# Проект 1 спринта

Добро пожаловать в репозиторий-шаблон Практикума для проекта 1 спринта. Цель проекта — создать базовое решение для предсказания стоимости квартир Яндекс Недвижимости.

Полное описание проекта хранится в уроке «Проект. Разработка пайплайнов подготовки данных и обучения модели» на учебной платформе.

Здесь укажите имя вашего бакета:

## Этап 1. Сбор данных

DAG [`real_estate_dataset`](part1_airflow/dags/real_estate_dataset.py) объединяет
таблицы персональной базы данных `public.flats` (квартиры) и `public.buildings`
(дома) по связи `buildings.id = flats.building_id` и складывает результат в
таблицу `public.real_estate_dataset` той же базы.

| Шаг | Что делает |
| --- | --- |
| `create_table` | создаёт целевую таблицу через SQLAlchemy, если её ещё нет |
| `extract` | читает объединённые данные одним `JOIN`-запросом в `pandas.DataFrame` |
| `transform` | убирает дубли по `flat_id`, приводит типы колонок к схеме таблицы |
| `load` | пишет датасет в целевую таблицу: upsert по ключу `flat_id` |

Об успехе и неудаче DAG сообщает в Telegram — колбэками `on_success_callback` и
`on_failure_callback` из плагина
[`telegram_notifier`](part1_airflow/plugins/telegram_notifier.py), который
отправляет сообщения через `TelegramHook` провайдера
`apache-airflow-providers-telegram`.

Одна строка собранного датасета — одна квартира вместе с характеристиками её дома:

* ключи: `flat_id`, `building_id`;
* квартира: `floor`, `is_apartment`, `kitchen_area`, `living_area`, `rooms`,
  `studio`, `total_area`;
* дом: `build_year`, `building_type_int`, `latitude`, `longitude`,
  `ceiling_height`, `flats_count`, `floors_total`, `has_elevator`;
* целевая переменная: `price`.

Результат запуска: 141 362 строки, 18 колонок, первичный ключ `flat_id`.
Глубокая очистка данных (пропуски, выбросы, дубли объявлений) — задача
следующих этапов проекта, здесь датасет только собирается.

### Структура

```
part1_airflow/
  dags/
    real_estate_dataset.py   # DAG сбора датасета (TaskFlow API, декораторы)
    example_postgres.py      # примеры из шаблона локального окружения
    load_csv.py              # загрузка исходных CSV в базу
  plugins/
    telegram_notifier.py     # плагин оповещений в Telegram
  sql/                       # DDL исходных таблиц flats и buildings
  logs/, notebooks/
part2_dvc/                   # следующие этапы проекта
docker-compose.yaml          # локальное окружение: Airflow 2.7.3 + PostgreSQL
Dockerfile                   # образ Airflow с пакетами part1_airflow/requirements.txt
.env.example                 # шаблон локальных настроек
```

### Локальный запуск окружения

1. Поднять Airflow и базу данных:

   ```bash
   cp .env.example .env && docker compose up -d
   ```

   Веб-интерфейс Airflow: http://localhost:8080 (`admin` / `admin`).
   База с данными доступна с хоста на `localhost:5433`.

   DAG работает через подключение Airflow `data_pg` — оно задано переменной
   окружения `AIRFLOW_CONN_DATA_PG` в `docker-compose.yaml`, создавать его
   руками не нужно.

2. Настроить оповещения в Telegram. Токен бота и `chat_id` хранятся в Airflow
   (Admin → Variables), а не в репозитории: переменные `telegram_bot_token` и
   `telegram_chat_id`. Вместо переменных можно создать подключение
   `telegram_default` (Conn Type: HTTP, Password: токен бота, Host: `chat_id`).

3. Запустить DAG — включить `real_estate_dataset` в интерфейсе Airflow или из
   командной строки:

   ```bash
   docker compose exec airflow-scheduler airflow dags trigger real_estate_dataset
   ```
