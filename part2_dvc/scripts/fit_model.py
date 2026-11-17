"""
Шаг 2 DVC-пайплайна: обучает базовую модель оценки стоимости квартиры
"""
from __future__ import annotations

import joblib
from sklearn.metrics import mean_absolute_error

from pipeline import (
    build_model
    ,load_params
    ,path
    ,read_dataset
    ,split_dataset
)


def main() -> None:
    params = load_params()
    data = read_dataset(params)
    X_train, _, y_train, _ = split_dataset(data, params)

    model = build_model(params)
    model.fit(X_train, y_train)

    target = path(params["model"]["path"])
    target.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, target)

    features_out = model.named_steps["preprocessor"].get_feature_names_out()
    train_mae = mean_absolute_error(y_train, model.predict(X_train))

    print(f"модель: {params['model']['name']}, log-таргет: {params['model']['log_target']}")
    print(f"обучающая выборка: {len(X_train)} строк, признаков после предобработки: {len(features_out)}")
    print(f"MAE на обучающей выборке: {train_mae:,.0f} ₽".replace(",", " "))
    print(f"модель сохранена: {target}")


if __name__ == "__main__":
    main()
