"""Функции очистки датасета о квартирах (этап 2 проекта).

Модуль — единый источник кода очистки: его использует DAG
``clean_real_estate_dataset``, те же функции разобраны и проверены в ноутбуке
``part1_airflow/notebooks/eda_cleaning.ipynb``.

Порядок очистки:

1. :func:`remove_duplicates` — дубли объявлений;
2. :func:`fill_missing_values` — пропуски, спрятанные в нулях и противоречиях;
3. :func:`remove_outliers` — выбросы по доменным правилам и по IQR;
4. удаление константных колонок (список :data:`DROPPED_COLUMNS`).

Готовый конвейер — :func:`clean_flats`.
"""
from __future__ import annotations

import logging

import numpy as np
import pandas as pd

#: Технический ключ: в поиске дублей не участвует.
ID_COLUMN = "flat_id"

#: Константные признаки, выявленные на этапе EDA (нет ни одной студии).
DROPPED_COLUMNS = ("studio",)

#: Допустимая высота потолков, м: ниже/выше — ошибка ввода.
CEILING_LIMITS = (2.2, 5.0)
#: Допустимая общая площадь квартиры, м².
AREA_LIMITS = (15.0, 500.0)
#: Минимальная осмысленная цена квартиры, ₽.
MIN_PRICE = 1_000_000
#: Допустимая цена квадратного метра, ₽/м².
PRICE_PER_METER_LIMITS = (50_000, 1_500_000)
#: Множитель межквартильного размаха для статистического фильтра выбросов.
IQR_MULTIPLIER = 1.5

log = logging.getLogger(__name__)


def find_constant_columns(data: pd.DataFrame) -> list[str]:
    """Возвращает колонки с единственным значением — они бесполезны для модели."""
    return [c for c in data.columns if data[c].nunique(dropna=False) <= 1]


def remove_duplicates(data: pd.DataFrame) -> pd.DataFrame:
    """Удаляет дубли объявлений.

    Одна и та же квартира встречается в данных несколько раз под разными
    ``flat_id``, поэтому дубли ищем по всем признакам, кроме ключа.
    """
    features = [c for c in data.columns if c != ID_COLUMN]
    cleaned = data.drop_duplicates(subset=features, keep="first")
    log.info("Удалено дублей объявлений: %s", len(data) - len(cleaned))
    return cleaned.reset_index(drop=True)


def fill_missing_values(data: pd.DataFrame) -> pd.DataFrame:
    """Восстанавливает пропуски, спрятанные в нулях и противоречиях.

    * ``living_area`` и ``kitchen_area`` равные нулю — это «площадь не указана»,
      а не площадь 0 м²; такие значения заполняем по медианной доле от общей
      площади в разрезе числа комнат.
    * если сумма жилой площади и кухни больше общей площади, разбивка
      недостоверна — пересчитываем её так же.
    * высота потолков вне диапазона :data:`CEILING_LIMITS` (например, 27 м) —
      ошибка ввода, заменяем медианой.
    """
    data = data.copy()

    inconsistent = (data["living_area"] + data["kitchen_area"]) > data["total_area"]
    log.info("Противоречивых разбивок площади: %s", int(inconsistent.sum()))

    for column in ("living_area", "kitchen_area"):
        zeros = data[column] <= 0
        log.info("Нулевых значений в %s: %s", column, int(zeros.sum()))
        data.loc[zeros | inconsistent, column] = np.nan

    outside = ~data["ceiling_height"].between(*CEILING_LIMITS)
    log.info("Высота потолков вне диапазона %s: %s", CEILING_LIMITS, int(outside.sum()))
    data.loc[outside, "ceiling_height"] = np.nan

    # доля площади от общей — устойчивее, чем абсолютная медиана по всем квартирам
    for column in ("living_area", "kitchen_area"):
        share = data[column] / data["total_area"]
        by_rooms = share.groupby(data["rooms"]).transform("median")
        data[column] = data[column].fillna(data["total_area"] * by_rooms)
        # на случай комнатности, где нет ни одного достоверного значения
        data[column] = data[column].fillna(data["total_area"] * share.median())

    data["ceiling_height"] = data["ceiling_height"].fillna(
        data["ceiling_height"].median()
    )

    # после заполнения сумма частей не должна превышать общую площадь
    parts = data["living_area"] + data["kitchen_area"]
    too_big = parts > data["total_area"]
    if too_big.any():
        factor = data.loc[too_big, "total_area"] / parts[too_big]
        data.loc[too_big, "living_area"] *= factor
        data.loc[too_big, "kitchen_area"] *= factor

    # площади и высоту потолков храним с двумя знаками после запятой
    for column in ("living_area", "kitchen_area", "ceiling_height"):
        data[column] = data[column].round(2)

    log.info("Пропусков после заполнения: %s", int(data.isna().sum().sum()))
    return data


def _iqr_mask(values: pd.Series, multiplier: float) -> pd.Series:
    """Маска значений внутри межквартильного размаха (в логарифмической шкале).

    Цена и цена метра распределены с длинным правым хвостом, поэтому границы
    считаем по ``log10``: иначе фильтр срезает почти все дорогие квартиры.
    """
    log_values = np.log10(values)
    q1, q3 = log_values.quantile([0.25, 0.75])
    iqr = q3 - q1
    return log_values.between(q1 - multiplier * iqr, q3 + multiplier * iqr)


def remove_outliers(
    data: pd.DataFrame, multiplier: float = IQR_MULTIPLIER
) -> pd.DataFrame:
    """Убирает выбросы: сначала доменные правила, потом статистический фильтр.

    Доменные правила отсекают заведомо невозможные значения (цена 11 ₽,
    площадь 11 м², цена метра 264 млн ₽), а фильтр по IQR — остаточные хвосты
    распределения цены и цены квадратного метра.
    """
    rows_before = len(data)

    price_per_meter = data["price"] / data["total_area"]
    valid = (
        data["total_area"].between(*AREA_LIMITS)
        & (data["price"] >= MIN_PRICE)
        & price_per_meter.between(*PRICE_PER_METER_LIMITS)
    )
    data = data[valid]
    log.info("Доменные правила убрали строк: %s", rows_before - len(data))

    data = data[_iqr_mask(data["price"], multiplier)]
    data = data[_iqr_mask(data["price"] / data["total_area"], multiplier)]
    log.info(
        "Всего удалено выбросов: %s, осталось строк: %s",
        rows_before - len(data),
        len(data),
    )
    return data.reset_index(drop=True)


def clean_flats(
    data: pd.DataFrame, multiplier: float = IQR_MULTIPLIER
) -> pd.DataFrame:
    """Полный конвейер очистки: дубли → пропуски → выбросы → лишние колонки."""
    data = remove_duplicates(data)
    data = fill_missing_values(data)
    data = remove_outliers(data, multiplier)

    dropped = [c for c in DROPPED_COLUMNS if c in data.columns]
    if dropped:
        log.info("Удалены константные колонки: %s", dropped)
        data = data.drop(columns=dropped)

    return data.reset_index(drop=True)
