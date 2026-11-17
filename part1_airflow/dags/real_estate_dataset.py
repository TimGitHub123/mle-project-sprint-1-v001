from __future__ import annotations

import logging

import pandas as pd
import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import (
    BigInteger
    ,Boolean
    ,Column
    ,Float
    ,Integer
    ,MetaData
    ,Table
    ,inspect
)

from telegram_notifier import (
    send_telegram_failure_message
    ,send_telegram_success_message
)

#: Подключение к персональной базе данных
CONN_ID = "data_pg"
#: Целевая таблица с собранным датасетом
TARGET_TABLE = "real_estate_dataset"
TARGET_SCHEMA = "public"

EXTRACT_SQL = """
SELECT
    f.id              AS flat_id
    ,f.building_id     AS building_id
    ,f.floor           AS floor
    ,f.is_apartment    AS is_apartment
    ,f.kitchen_area    AS kitchen_area
    ,f.living_area     AS living_area
    ,f.rooms           AS rooms
    ,f.studio          AS studio
    ,f.total_area      AS total_area
    ,f.price           AS price
    ,b.build_year         AS build_year
    ,b.building_type_int  AS building_type_int
    ,b.latitude           AS latitude
    ,b.longitude          AS longitude
    ,b.ceiling_height     AS ceiling_height
    ,b.flats_count        AS flats_count
    ,b.floors_total       AS floors_total
    ,b.has_elevator       AS has_elevator
    ---
FROM public.flats AS f
JOIN public.buildings AS b
    ON b.id = f.building_id
;
"""

log = logging.getLogger(__name__)


def target_table(metadata: MetaData) -> Table:
    """
    Описание целевой таблицы: признаки квартиры + признаки её дома.
    """
    return Table(
        TARGET_TABLE
        ,metadata
        ,Column("flat_id", BigInteger, primary_key=True, autoincrement=False)
        ,Column("building_id", BigInteger)
        ,Column("floor", Integer)
        ,Column("is_apartment", Boolean)
        ,Column("kitchen_area", Float)
        ,Column("living_area", Float)
        ,Column("rooms", Integer)
        ,Column("studio", Boolean)
        ,Column("total_area", Float)
        ,Column("price", BigInteger)
        ,Column("build_year", Integer)
        ,Column("building_type_int", Integer)
        ,Column("latitude", Float)
        ,Column("longitude", Float)
        ,Column("ceiling_height", Float)
        ,Column("flats_count", Integer)
        ,Column("floors_total", Integer)
        ,Column("has_elevator", Boolean)
        ,schema=TARGET_SCHEMA
    )


@dag(
    dag_id="real_estate_dataset"
    ,description="Сбор единого датасета о квартирах из таблиц flats и buildings"
    ,start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Moscow")
    ,schedule="@once"
    ,catchup=False
    ,tags=["mle", "etl"]
    ,default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=1)}
    ,on_success_callback=send_telegram_success_message
    ,on_failure_callback=send_telegram_failure_message
)
def real_estate_dataset() -> None:
    """
    Пайплайн сбора датасета о квартирах
    """

    @task
    def create_table() -> None:
        """
        Создаёт целевую таблицу, если её ещё нет в базе
        """
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        engine = hook.get_sqlalchemy_engine()

        metadata = MetaData()
        table = target_table(metadata)

        if inspect(engine).has_table(TARGET_TABLE, schema=TARGET_SCHEMA):
            log.info("Таблица %s.%s уже существует", TARGET_SCHEMA, TARGET_TABLE)
            return

        metadata.create_all(engine, tables=[table])
        log.info("Создана таблица %s.%s", TARGET_SCHEMA, TARGET_TABLE)

    @task
    def extract() -> pd.DataFrame:
        """
        Забирает объединённые данные о квартирах и домах из базы
        """
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        with hook.get_conn() as conn:
            data = pd.read_sql(EXTRACT_SQL, conn)

        log.info("Извлечено %s строк, %s колонок", len(data), data.shape[1])
        return data

    @task
    def transform(data: pd.DataFrame) -> pd.DataFrame:
        """
        Убирает дубли квартир и приводит типы колонок к схеме таблицы
        """
        rows_before = len(data)

        data = data.drop_duplicates(subset=["flat_id"], keep="last")
        log.info("Удалено дублей по flat_id: %s", rows_before - len(data))

        for column in ("is_apartment", "studio", "has_elevator"):
            data[column] = data[column].astype(bool)
        for column in ("floor", "rooms", "build_year", "building_type_int",
                       "flats_count", "floors_total"):
            data[column] = data[column].astype("int64")
        data["price"] = data["price"].astype("int64")

        log.info("После преобразований: %s строк", len(data))
        return data.reset_index(drop=True)

    @task
    def load(data: pd.DataFrame) -> None:
        """
        Запись датасета в целевую таблицу
        """
        prepared = data.astype(object).where(data.notna(), None)
        rows = list(prepared.itertuples(index=False, name=None))
        columns = list(data.columns)

        hook = PostgresHook(postgres_conn_id=CONN_ID)
        hook.insert_rows(
            table=f"{TARGET_SCHEMA}.{TARGET_TABLE}"
            ,rows=rows
            ,target_fields=columns
            ,commit_every=10_000
            ,replace=True
            ,replace_index=["flat_id"]
        )

        total = hook.get_first(
            f"SELECT count(*) FROM {TARGET_SCHEMA}.{TARGET_TABLE};"
        )[0]
        log.info(
            "Загружено %s строк, всего в %s.%s: %s",
            len(rows), TARGET_SCHEMA, TARGET_TABLE, total,
        )

    table_created = create_table()
    raw_data = extract()

    table_created >> raw_data
    load(transform(raw_data))


real_estate_dataset()
