"""Общий код шагов DVC-пайплайна: параметры, данные, разбиение, модель."""
from __future__ import annotations

import os
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from sklearn.compose import ColumnTransformer, TransformedTargetRegressor
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

#: Корень DVC-проекта — папка, в которой лежат params.yaml и dvc.yaml.
ROOT = Path(__file__).resolve().parent.parent

#: Модели, которые можно выбрать в params.yaml ключом ``model.name``.
MODELS = {
    "linear_regression": LinearRegression,
    "random_forest": RandomForestRegressor,
}


def load_params() -> dict:
    """Читает params.yaml из корня DVC-проекта."""
    with (ROOT / "params.yaml").open(encoding="utf-8") as f:
        return yaml.safe_load(f)


def db_url() -> str:
    """Строка подключения к персональной базе данных.

    Параметры берём из переменных окружения, значения по умолчанию
    соответствуют локальному docker-compose из этого репозитория.
    """
    host = os.getenv("DB_DESTINATION_HOST", "localhost")
    port = os.getenv("DB_DESTINATION_PORT", "5433")
    name = os.getenv("DB_DESTINATION_NAME", "warehouse")
    user = os.getenv("DB_DESTINATION_USER", "data")
    password = os.getenv("DB_DESTINATION_PASSWORD", "data")
    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{name}"


def path(relative: str) -> Path:
    """Путь внутри DVC-проекта (не зависит от текущей директории)."""
    return ROOT / relative


def feature_columns(params: dict) -> list[str]:
    """Признаки, которые получает модель."""
    features = params["features"]
    return features["numeric"] + features["categorical"] + features["binary"]


def read_dataset(params: dict) -> pd.DataFrame:
    """Читает датасет, выгруженный шагом ``get_data``."""
    data = pd.read_csv(path(params["data"]["raw_path"]))
    return data.set_index(params["data"]["index_col"])


def split_dataset(data: pd.DataFrame, params: dict):
    """Делит данные на обучающую и тестовую выборки.

    Разбиение детерминировано (``random_state`` из params.yaml), поэтому шаги
    обучения и оценки работают с одними и теми же выборками.
    """
    target = params["data"]["target_col"]
    X = data[feature_columns(params)]
    y = data[target]
    return train_test_split(
        X,
        y,
        test_size=params["split"]["test_size"],
        random_state=params["split"]["random_state"],
    )


def build_model(params: dict) -> Pipeline:
    """Собирает пайплайн: предобработка признаков + линейная регрессия."""
    features = params["features"]

    preprocessor = ColumnTransformer(
        transformers=[
            ("numeric", StandardScaler(), features["numeric"]),
            (
                "categorical",
                OneHotEncoder(handle_unknown="ignore", drop="first", sparse_output=False),
                features["categorical"],
            ),
            ("binary", "passthrough", features["binary"]),
        ],
        remainder="drop",
    )

    spec = params["model"]
    if spec["name"] not in MODELS:
        raise ValueError(
            f"Неизвестная модель {spec['name']!r}, доступны: {sorted(MODELS)}"
        )

    regressor = MODELS[spec["name"]](**(spec.get("kwargs") or {}))
    if spec["log_target"]:
        # учим на логарифме цены, предсказания возвращаем в рублях
        regressor = TransformedTargetRegressor(
            regressor=regressor, func=np.log, inverse_func=np.exp
        )

    return Pipeline([("preprocessor", preprocessor), ("model", regressor)])
