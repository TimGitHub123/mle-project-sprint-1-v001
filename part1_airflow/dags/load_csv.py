"""Загружает все CSV из папки data/ в базу warehouse.

Каждый файл становится таблицей с тем же именем (orders.csv -> public.orders).
Колонки берутся из первой строки файла, все типа TEXT.
При повторном запуске таблица очищается и загружается заново.
Понимает разделители , ; и табуляцию, кодировки UTF-8 и Windows-1251.
"""
import csv
import re
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

DATA_DIR = Path("/opt/airflow/data")
CONN_ID = "data_pg"


def _ident(name: str) -> str:
    """Делает из строки безопасное имя для таблицы или колонки."""
    name = re.sub(r"\W+", "_", name.strip().lower()).strip("_")
    if not name:
        name = "col"
    if name[0].isdigit():
        name = "_" + name
    return name[:63]


def _detect_encoding(path: Path) -> str:
    raw = path.read_bytes()[:65536]
    for enc in ("utf-8-sig", "cp1251"):
        try:
            raw.decode(enc)
            return enc
        except UnicodeDecodeError:
            continue
    return "latin-1"


def _detect_delimiter(sample: str) -> str:
    try:
        return csv.Sniffer().sniff(sample, delimiters=",;\t|").delimiter
    except csv.Error:
        return ","


@dag(
    dag_id="load_csv",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # запуск вручную из UI
    catchup=False,
    tags=["csv"],
)
def load_csv():
    @task
    def list_files() -> list[str]:
        files = sorted(str(p) for p in DATA_DIR.glob("*.csv"))
        if not files:
            raise FileNotFoundError(f"В {DATA_DIR} нет CSV-файлов")
        return files

    @task
    def load_file(path: str):
        p = Path(path)
        enc = _detect_encoding(p)
        with p.open(encoding=enc, newline="") as f:
            sample = f.read(65536)
            delim = _detect_delimiter(sample)
            f.seek(0)
            header = next(csv.reader(f, delimiter=delim))

        table = _ident(p.stem)
        cols, seen = [], set()
        for h in header:
            c = _ident(h)
            base, i = c, 1
            while c in seen:
                i += 1
                c = f"{base}_{i}"
            seen.add(c)
            cols.append(c)

        cols_sql = ", ".join(f'"{c}" TEXT' for c in cols)
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        conn = hook.get_conn()
        with conn, conn.cursor() as cur:
            cur.execute(f'CREATE TABLE IF NOT EXISTS public."{table}" ({cols_sql});')
            cur.execute(f'TRUNCATE public."{table}";')
            with p.open(encoding=enc, newline="") as f:
                cur.copy_expert(
                    f"COPY public.\"{table}\" FROM STDIN "
                    f"WITH (FORMAT csv, HEADER true, DELIMITER E'{delim if delim != chr(9) else chr(92) + 't'}')",
                    f,
                )
            cur.execute(f'SELECT count(*) FROM public."{table}";')
            n = cur.fetchone()[0]
        print(f"{p.name} -> public.{table}: {n} строк ({enc}, разделитель {delim!r})")

    load_file.expand(path=list_files())


load_csv()
