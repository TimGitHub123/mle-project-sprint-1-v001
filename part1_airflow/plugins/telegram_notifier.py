"""Плагин Airflow: оповещения о статусе DAG в Telegram.

Плагин регистрируется в Airflow (Admin -> Plugins) под именем
``telegram_notifier`` и отдаёт два колбэка, которые DAG подключает как
``on_success_callback`` и ``on_failure_callback``:

* :func:`send_telegram_success_message` — DAG отработал успешно;
* :func:`send_telegram_failure_message` — DAG или его задача упали.

Сообщения уходят через ``TelegramHook`` из провайдера
``apache-airflow-providers-telegram``.

Токен бота и chat_id в репозитории не хранятся — они берутся из Airflow,
в таком порядке:

1. переменные Airflow ``telegram_bot_token`` и ``telegram_chat_id``;
2. подключение ``telegram_default`` (Conn Type: HTTP, Password: токен бота,
   Host: chat_id).

Если ни переменные, ни подключение не настроены, колбэк пишет предупреждение
в лог и не роняет DAG.
"""
from __future__ import annotations

import html
import logging

from airflow.exceptions import AirflowNotFoundException
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.plugins_manager import AirflowPlugin
from airflow.providers.telegram.hooks.telegram import TelegramHook

#: Подключение, из которого берутся токен и chat_id, если нет переменных.
TELEGRAM_CONN_ID = "telegram_default"

log = logging.getLogger(__name__)


def _build_hook() -> TelegramHook | None:
    """Собирает ``TelegramHook`` из переменных или подключения Airflow.

    :return: готовый хук либо ``None``, если оповещения не настроены.
    """
    token = Variable.get("telegram_bot_token", default_var=None)
    chat_id = Variable.get("telegram_chat_id", default_var=None)

    if token:
        return TelegramHook(token=token, chat_id=chat_id)

    try:
        BaseHook.get_connection(TELEGRAM_CONN_ID)
    except AirflowNotFoundException:
        return None

    return TelegramHook(telegram_conn_id=TELEGRAM_CONN_ID, chat_id=chat_id)


def _send(text: str) -> None:
    """Отправляет готовое сообщение в Telegram, не прерывая работу DAG."""
    hook = _build_hook()
    if hook is None:
        log.warning(
            "Оповещения в Telegram не настроены: задайте переменные Airflow "
            "telegram_bot_token и telegram_chat_id либо подключение %s. "
            "Сообщение не отправлено: %s",
            TELEGRAM_CONN_ID,
            text,
        )
        return

    try:
        hook.send_message({"text": text})
    except Exception:  # noqa: BLE001 — падение оповещения не должно ронять пайплайн
        log.exception("Не удалось отправить сообщение в Telegram")
    else:
        log.info("Оповещение отправлено в Telegram")


def _header(context: dict) -> str:
    """Собирает общую часть сообщения: DAG, run_id и дату запуска."""
    dag_id = context["dag"].dag_id if context.get("dag") else "unknown"
    run_id = context.get("run_id", "unknown")
    dag_run = context.get("dag_run")
    logical_date = getattr(dag_run, "logical_date", None) or context.get("logical_date")

    lines = [
        f"DAG: <b>{html.escape(str(dag_id))}</b>",
        f"run_id: <code>{html.escape(str(run_id))}</code>",
    ]
    if logical_date is not None:
        lines.append(f"Дата запуска: {html.escape(str(logical_date))}")
    return "\n".join(lines)


def send_telegram_success_message(context: dict) -> None:
    """Колбэк успеха: сообщает, что DAG отработал без ошибок."""
    _send("\n".join(["✅ <b>Успешно</b>", _header(context)]))


def send_telegram_failure_message(context: dict) -> None:
    """Колбэк неудачи: сообщает, какая задача упала и с какой ошибкой."""
    lines = ["❌ <b>Ошибка</b>", _header(context)]

    task_instance = context.get("task_instance")
    if task_instance is not None:
        lines.append(f"Задача: <code>{html.escape(str(task_instance.task_id))}</code>")

    exception = context.get("exception") or context.get("reason")
    if exception:
        lines.append(f"Причина: {html.escape(str(exception))[:500]}")

    _send("\n".join(lines))


class TelegramNotifierPlugin(AirflowPlugin):
    """Регистрация плагина в Airflow."""

    name = "telegram_notifier"
    # Колбэки доступны и как макросы Jinja: {{ macros.telegram_notifier... }}
    macros = [send_telegram_success_message, send_telegram_failure_message]
