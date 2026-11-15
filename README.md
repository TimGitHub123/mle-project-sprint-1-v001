# Проект 1 спринта

Добро пожаловать в репозиторий-шаблон Практикума для проекта 1 спринта. Цель проекта — создать базовое решение для предсказания стоимости квартир Яндекс Недвижимости.

Полное описание проекта хранится в уроке «Проект. Разработка пайплайнов подготовки данных и обучения модели» на учебной платформе.

Здесь укажите имя вашего бакета: `mle-20261115-6dce84b7fd3e`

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
На этом этапе датасет только собирается, очистка — следующий этап.

## Этап 2. Очистка данных

Анализ данных — в ноутбуке
[`eda_cleaning.ipynb`](part1_airflow/notebooks/eda_cleaning.ipynb): найденные
проблемы, функции-исправления и сравнение распределений до и после. Те же
функции лежат в
[`steps/clean_flats.py`](part1_airflow/plugins/steps/clean_flats.py) и
вызываются DAG-ом
[`clean_real_estate_dataset`](part1_airflow/dags/clean_real_estate_dataset.py):
он читает `public.real_estate_dataset`, чистит данные и перезаписывает
результат в `public.clean_real_estate_dataset`.

Что нашли в данных и что с этим сделали (количества — по собранному датасету):

| Проблема | Сколько | Решение |
| --- | --- | --- |
| дубли объявлений: одна квартира под разными `flat_id` | 9 116 | `remove_duplicates` — дедупликация по всем признакам, кроме ключа |
| нулевые `living_area` / `kitchen_area` — скрытые пропуски | 18 588 / 11 701 | `fill_missing_values` — медианная доля от общей площади в разрезе числа комнат |
| противоречивая разбивка: жилая + кухня больше общей площади | 152 | `fill_missing_values` — разбивка пересчитывается заново |
| высота потолков вне диапазона 2,2–5 м (встречается 27 м) | 41 | `fill_missing_values` — замена медианой |
| невозможные значения: цена от 11 ₽, площадь 11 м², цена метра до 264 млн ₽/м² | 587 | `remove_outliers` — доменные правила |
| длинные хвосты распределения цены и цены метра | 9 327 | `remove_outliers` — IQR (k = 1,5) по `log10` |
| константный признак `studio` (ни одной студии) | 1 колонка | удаляется в `clean_flats` |

Явных `NULL` в данных нет — пропуски закодированы нулями, поэтому их поиск
вынесен в отдельный шаг. Границы IQR считаются по логарифму: на исходной шкале
фильтр срезал бы 10% данных, включая нормальные дорогие квартиры.

Результат: 122 332 строки (86,5% исходных), 17 колонок — без дублей, пропусков
и невозможных значений.

## Этап 3. DVC-пайплайн обучения модели

Пайплайн лежит в [`part2_dvc/`](part2_dvc): параметры в
[`params.yaml`](part2_dvc/params.yaml), шаги в
[`dvc.yaml`](part2_dvc/dvc.yaml), запуск — `dvc repro` из этой папки.

| Шаг | Скрипт | Что делает |
| --- | --- | --- |
| `get_data` | [get_data.py](part2_dvc/scripts/get_data.py) | выгружает `public.clean_real_estate_dataset` в `data/initial_data.csv` |
| `fit_model` | [fit_model.py](part2_dvc/scripts/fit_model.py) | обучает модель, сохраняет `models/fitted_model.pkl` |
| `evaluate_model` | [evaluate_model.py](part2_dvc/scripts/evaluate_model.py) | считает метрики на кросс-валидации и отложенной выборке |

Предобработка и модель (`scripts/pipeline.py`): `StandardScaler` для числовых
признаков, `OneHotEncoder` для типа дома, бинарные признаки — как есть; базовая
модель MVP — линейная регрессия на `log(price)` через
`TransformedTargetRegressor`, предсказания возвращаются в рублях. `building_id`
в обучение не попадает: это идентификатор дома, а не характеристика квартиры.
Модель выбирается параметром `model.name` (`linear_regression` или
`random_forest`).

Зависимости пайплайна закреплены в корневом
[`requirements.txt`](requirements.txt) — там и `dvc==3.48.1`, и совместимый с
ним `pathspec==0.11.2` (со свежим `pathspec` DVC 3.48 не запускается):

```bash
pip install -r requirements.txt
```

### Метрики

Данные: 122 332 строки, 97 865 в обучении и 24 467 в отложенной выборке
(`test_size = 0.2`, `random_state = 42`), кросс-валидация — 5 фолдов.

| Метрика | Отложенная выборка | Кросс-валидация |
| --- | --- | --- |
| MAE | 2 819 161 ₽ | 2 837 885 ₽ ± 32 998 |
| RMSE | 4 369 964 ₽ | 4 558 497 ₽ ± 365 064 |
| MAPE | 21,3% | 21,2% ± 0,14 |
| R² | 0,546 | 0,515 ± 0,079 |

Основная метрика — **MAPE**: ошибка в 1 млн ₽ для студии и для пентхауса
означает совсем разное качество оценки, поэтому относительная ошибка понятнее
бизнесу («оценка расходится с ценой в среднем на 21%»). MAE и RMSE оставлены
как абсолютные ориентиры в рублях (RMSE заметно выше MAE — значит, крупные
промахи ещё есть), R² — как доля объяснённой дисперсии. Близкие значения на
кросс-валидации и тесте говорят, что модель не переобучена; это ожидаемое
качество базового MVP, улучшение модели — следующий шаг проекта.

### Модель в хранилище S3

Бакет: `mle-20261115-6dce84b7fd3e`, подключён как DVC-remote
(Yandex Object Storage, `endpointurl = https://storage.yandexcloud.net`).
Ключи доступа в репозиторий не попадают — они читаются из переменных окружения
`AWS_ACCESS_KEY_ID` и `AWS_SECRET_ACCESS_KEY` (локально удобно держать их в
`.env`) либо из `.dvc/config.local`.

```bash
dvc push
```

## Структура репозитория

```
part1_airflow/
  dags/
    real_estate_dataset.py        # этап 1: сбор датасета
    clean_real_estate_dataset.py  # этап 2: очистка датасета
    example_postgres.py           # примеры из шаблона локального окружения
    load_csv.py                   # загрузка исходных CSV в базу
  plugins/
    telegram_notifier.py          # плагин оповещений в Telegram
    steps/clean_flats.py          # функции очистки данных
  notebooks/
    eda_cleaning.ipynb            # этап 2: анализ данных и функции очистки
  sql/                            # DDL исходных таблиц flats и buildings
  logs/
part2_dvc/                        # следующий этап проекта
docker-compose.yaml               # локальное окружение: Airflow 2.7.3 + PostgreSQL
Dockerfile                        # образ Airflow с пакетами part1_airflow/requirements.txt
.env.example                      # шаблон локальных настроек
```

## Локальный запуск окружения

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

3. Запустить DAG-и — включить их в интерфейсе Airflow или из командной строки.
   Сначала сбор датасета:

   ```bash
   docker compose exec airflow-scheduler airflow dags trigger real_estate_dataset
   ```

   затем очистка собранного датасета:

   ```bash
   docker compose exec airflow-scheduler airflow dags trigger clean_real_estate_dataset
   ```

4. Ноутбук с анализом данных запускается на хосте и подключается к базе на
   `localhost:5433`; параметры подключения можно переопределить переменными
   окружения `DB_DESTINATION_HOST`, `DB_DESTINATION_PORT`, `DB_DESTINATION_NAME`,
   `DB_DESTINATION_USER`, `DB_DESTINATION_PASSWORD`.
