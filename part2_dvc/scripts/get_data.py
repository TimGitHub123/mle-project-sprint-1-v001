"""
Шаг 1 DVC-пайплайна: выгружает очищенный датасет из базы в CSV
"""
from __future__ import annotations

import pandas as pd
from sqlalchemy import create_engine

from pipeline import (
    db_url
    ,load_params
    ,path
)


def main() -> None:
    params = load_params()
    table = params["data"]["source_table"]

    engine = create_engine(db_url())
    data = pd.read_sql(f"SELECT * FROM {table}", engine)

    drop = [c for c in params["features"]["drop"] if c in data.columns]
    data = data.drop(columns=drop)

    target = path(params["data"]["raw_path"])
    target.parent.mkdir(parents=True, exist_ok=True)
    data.to_csv(target, index=False)

    print(f"{table}: {len(data)} строк, {data.shape[1]} колонок -> {target}")
    if drop:
        print("не выгружаем служебные колонки:", ", ".join(drop))


if __name__ == "__main__":
    main()
