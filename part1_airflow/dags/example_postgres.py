"""Пример DAG: создаёт таблицу в базе warehouse и пишет туда строку."""
from datetime import datetime

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(
    dag_id="example_postgres",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # запуск вручную из UI
    catchup=False,
    tags=["example"],
)
def example_postgres():
    @task
    def create_table():
        hook = PostgresHook(postgres_conn_id="data_pg")
        hook.run(
            """
            CREATE TABLE IF NOT EXISTS public.events (
                id         SERIAL PRIMARY KEY,
                name       TEXT NOT NULL,
                created_at TIMESTAMPTZ DEFAULT now()
            );
            """
        )

    @task
    def insert_row():
        hook = PostgresHook(postgres_conn_id="data_pg")
        hook.run(
            "INSERT INTO public.events (name) VALUES (%s);",
            parameters=("hello from airflow",),
        )

    @task
    def count_rows():
        hook = PostgresHook(postgres_conn_id="data_pg")
        n = hook.get_first("SELECT count(*) FROM public.events;")[0]
        print(f"В таблице events {n} строк")

    create_table() >> insert_row() >> count_rows()


example_postgres()
