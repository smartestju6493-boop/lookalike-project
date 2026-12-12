"""
DAG 태스크 실패 알림.
- 파이프라인이 수동 트리거로 실행되므로, 실패를 Airflow UI에서 직접 확인하기 전에 Slack으로 즉시 인지하기 위함.
- 웹 백엔드의 slack_notifier와 동일한 SLACK_WEBHOOK_URL(.env) 재사용. 미설정 시 아무 동작 안 함.
"""
import logging
import os
from typing import Any

import requests

logger = logging.getLogger(__name__)


def notify_slack_on_failure(context: dict[str, Any]) -> None:
    """
    태스크 최종 실패(재시도 소진) 시 Slack 웹훅으로 요약 전송.
    - 알림 실패가 태스크 상태 처리에 영향을 주지 않도록 모든 예외를 삼킴.

    Args:
        context (dict[str, Any]): Airflow가 콜백에 전달하는 실행 컨텍스트.
    """
    webhook_url = os.getenv("SLACK_WEBHOOK_URL", "").strip()
    if not webhook_url:
        return

    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "unknown")
    task_id = getattr(ti, "task_id", "unknown")
    try_number = getattr(ti, "try_number", "?")
    log_url = getattr(ti, "log_url", "")
    run_id = context.get("run_id", "")
    exception = context.get("exception")

    text = (
        f":rotating_light: *Airflow 태스크 실패*\n"
        f"• DAG: `{dag_id}`\n"
        f"• Task: `{task_id}` (시도 {try_number})\n"
        f"• Run: `{run_id}`\n"
        f"• 오류: {str(exception)[:300] if exception else '-'}"
    )
    if log_url:
        text += f"\n• 로그: {log_url}"

    try:
        requests.post(webhook_url, json={"text": text}, timeout=5)
    except Exception as e:
        logger.warning(f"Slack 실패 알림 전송 실패: {e}")
