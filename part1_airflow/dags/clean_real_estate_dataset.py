"""DAG очистки датасета о квартирах (этап 2 проекта).

Берёт собранный на этапе 1 датасет ``public.real_estate_dataset``, чистит его
функциями из ``plugins/steps/clean_flats.py`` и сохраняет результат в
``public.clean_real_estate_dataset`` той же базы.

Шаги пайплайна:

1. ``create_table`` — создаёт целевую таблицу, если её ещё нет;
2. ``extract``      — читает собранный датасет;
3. ``transform``    — дубли → пропуски → выбросы → константные колонки;
4. ``load``         — перезаписывает целевую таблицу очищенными данными.

Об успехе и неудаче DAG сообщает в Telegram через плагин ``telegram_notifier``.
"""
from __future__ import annotations

import logging

import pandas as pd
import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Float,
    Integer,
    MetaData,
    Table,
    inspect,
)

from steps.clean_flats import clean_flats
from telegram_notifier import (
    send_telegram_failure_message,
    send_telegram_success_message,
)

#: Подключение к персональной базе данных (задано в docker-compose.yaml).
CONN_ID = "data_pg"
#: Датасет, собранный на этапе 1.
SOURCE_TABLE = "real_estate_dataset"
#: Таблица с очищенным датасетом.
TARGET_TABLE = "clean_real_estate_dataset"
SCHEMA = "public"

log = logging.getLogger(__name__)


def target_table(metadata: MetaData) -> Table:
    """Схема очищенного датасета: как на этапе 1, но без константного ``studio``."""
    return Table(
        TARGET_TABLE,
        metadata,
        Column("flat_id", BigInteger, primary_key=True, autoincrement=False),
        Column("building_id", BigInteger),
        Column("floor", Integer),
        Column("is_apartment", Boolean),
        Column("kitchen_area", Float),
        Column("living_area", Float),
        Column("rooms", Integer),
        Column("total_area", Float),
        Column("price", BigInteger),
        Column("build_year", Integer),
        Column("building_type_int", Integer),
        Column("latitude", Float),
        Column("longitude", Float),
        Column("ceiling_height", Float),
        Column("flats_count", Integer),
        Column("floors_total", Integer),
        Column("has_elevator", Boolean),
        schema=SCHEMA,
    )


@dag(
    dag_id="clean_real_estate_dataset",
    description="Очистка датасета о квартирах: дубли, пропуски, выбросы",
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Moscow"),
    schedule="@once",
    catchup=False,
    tags=["mle", "etl", "real_estate"],
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=1)},
    on_success_callback=send_telegram_success_message,
    on_failure_callback=send_telegram_failure_message,
)
def clean_real_estate_dataset() -> None:
    """Пайплайн очистки датасета о квартирах."""

    @task
    def create_table() -> None:
        """Создаёт таблицу для очищенного датасета, если её ещё нет."""
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        engine = hook.get_sqlalchemy_engine()

        metadata = MetaData()
        table = target_table(metadata)

        if inspect(engine).has_table(TARGET_TABLE, schema=SCHEMA):
            log.info("Таблица %s.%s уже существует", SCHEMA, TARGET_TABLE)
            return

        metadata.create_all(engine, tables=[table])
        log.info("Создана таблица %s.%s", SCHEMA, TARGET_TABLE)

    @task
    def extract() -> pd.DataFrame:
        """Читает датасет, собранный на этапе 1."""
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        with hook.get_conn() as conn:
            data = pd.read_sql(f"SELECT * FROM {SCHEMA}.{SOURCE_TABLE};", conn)

        log.info("Извлечено %s строк, %s колонок", len(data), data.shape[1])
        return data

    @task
    def transform(data: pd.DataFrame) -> pd.DataFrame:
        """Чистит данные функциями из ``steps.clean_flats``."""
        cleaned = clean_flats(data)
        log.info(
            "Очистка: %s строк -> %s строк (%.1f%% исходных), колонок %s",
            len(data),
            len(cleaned),
            len(cleaned) / len(data) * 100,
            cleaned.shape[1],
        )
        return cleaned

    @task
    def load(data: pd.DataFrame) -> None:
        """Полностью перезаписывает целевую таблицу очищенными данными.

        Именно перезапись, а не upsert: после ужесточения правил очистки в
        таблице не должно оставаться строк, которые теперь считаются выбросами.
        """
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        hook.run(f"TRUNCATE {SCHEMA}.{TARGET_TABLE};")

        # psycopg2 не умеет адаптировать numpy-типы, поэтому переводим значения
        # в обычные python-объекты, а пропуски — в None.
        prepared = data.astype(object).where(data.notna(), None)
        rows = list(prepared.itertuples(index=False, name=None))

        hook.insert_rows(
            table=f"{SCHEMA}.{TARGET_TABLE}",
            rows=rows,
            target_fields=list(data.columns),
            commit_every=10_000,
        )

        total = hook.get_first(f"SELECT count(*) FROM {SCHEMA}.{TARGET_TABLE};")[0]
        log.info("Загружено %s строк, всего в таблице: %s", len(rows), total)

    table_created = create_table()
    raw_data = extract()

    table_created >> raw_data
    load(transform(raw_data))


clean_real_estate_dataset()
