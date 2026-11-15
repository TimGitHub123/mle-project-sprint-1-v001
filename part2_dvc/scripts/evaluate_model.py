"""Шаг 3 DVC-пайплайна: оценивает модель кросс-валидацией и на тесте.

Метрики задачи регрессии по цене квартиры:

* ``mae``  — средняя абсолютная ошибка в рублях: сколько в среднем ошибаемся;
* ``rmse`` — корень из средней квадратичной ошибки, чувствителен к крупным
  промахам;
* ``mape`` — средняя абсолютная ошибка в процентах от цены: главная метрика,
  так как ошибка в 1 млн ₽ для студии и для пентхауса — это разные вещи;
* ``r2``   — доля объяснённой дисперсии.
"""
from __future__ import annotations

import json

import joblib
import numpy as np
from sklearn.metrics import (
    mean_absolute_error,
    mean_absolute_percentage_error,
    mean_squared_error,
    r2_score,
)
from sklearn.model_selection import KFold, cross_validate

from pipeline import build_model, load_params, path, read_dataset, split_dataset

#: Метрики для кросс-валидации (sklearn возвращает их со знаком минус).
SCORING = {
    "mae": "neg_mean_absolute_error",
    "rmse": "neg_root_mean_squared_error",
    "mape": "neg_mean_absolute_percentage_error",
    "r2": "r2",
}


def regression_metrics(y_true, y_pred) -> dict[str, float]:
    """Считает метрики качества предсказания цены."""
    return {
        "mae": float(mean_absolute_error(y_true, y_pred)),
        "rmse": float(np.sqrt(mean_squared_error(y_true, y_pred))),
        "mape": float(mean_absolute_percentage_error(y_true, y_pred) * 100),
        "r2": float(r2_score(y_true, y_pred)),
    }


def main() -> None:
    params = load_params()
    data = read_dataset(params)
    X_train, X_test, y_train, y_test = split_dataset(data, params)

    model = joblib.load(path(params["model"]["path"]))
    test_scores = regression_metrics(y_test, model.predict(X_test))

    # кросс-валидация обучает модель заново на фолдах обучающей выборки
    cv = KFold(
        n_splits=params["evaluate"]["n_splits"],
        shuffle=True,
        random_state=params["split"]["random_state"],
    )
    cv_raw = cross_validate(
        build_model(params), X_train, y_train, cv=cv, scoring=SCORING
    )

    cv_folds = {}
    for name in SCORING:
        values = cv_raw[f"test_{name}"]
        if name != "r2":  # neg_* метрики возвращаются со знаком минус
            values = -values
        if name == "mape":
            values = values * 100
        cv_folds[name] = [float(v) for v in values]

    metrics = {
        "model": params["model"]["name"],
        "log_target": bool(params["model"]["log_target"]),
        "rows_train": int(len(X_train)),
        "rows_test": int(len(X_test)),
        "test": {k: round(v, 4) for k, v in test_scores.items()},
        "cv_mean": {k: round(float(np.mean(v)), 4) for k, v in cv_folds.items()},
        "cv_std": {k: round(float(np.std(v)), 4) for k, v in cv_folds.items()},
    }

    metrics_path = path(params["evaluate"]["metrics_path"])
    cv_path = path(params["evaluate"]["cv_results_path"])
    for file in (metrics_path, cv_path):
        file.parent.mkdir(parents=True, exist_ok=True)

    with metrics_path.open("w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, ensure_ascii=False)
    with cv_path.open("w", encoding="utf-8") as f:
        json.dump({"cv": cv_folds, "n_splits": cv.get_n_splits()}, f, indent=2)

    print("метрики на отложенной выборке:")
    print(f"  MAE  {test_scores['mae']:,.0f} ₽".replace(",", " "))
    print(f"  RMSE {test_scores['rmse']:,.0f} ₽".replace(",", " "))
    print(f"  MAPE {test_scores['mape']:.1f}%")
    print(f"  R²   {test_scores['r2']:.3f}")
    print(f"кросс-валидация ({cv.get_n_splits()} фолдов): "
          f"MAPE {metrics['cv_mean']['mape']:.1f}% ± {metrics['cv_std']['mape']:.1f}")
    print(f"метрики сохранены: {metrics_path}")


if __name__ == "__main__":
    main()
