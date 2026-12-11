# Run failure alert
#
# python -m dagster_hello_world.defs.alerts

import json
import urllib.request

import dagster as dg

from dagster_hello_world import config


def post_alert(url: str, payload: dict) -> str | None:
    """POST the payload as JSON. Return None when it was sent, otherwise why it failed."""
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=10):
            return None
    # Any error: a broken webhook must never break the sensor. Network errors, a bad URL and a
    # server that does not speak HTTP are different exception types.
    except Exception as error:
        # Only the type of the error: some messages contain the URL, and it can hold a secret
        return type(error).__name__


# Watches every job of the code location, also the one behind Materialize in the UI.
# It only logs, and posts when ALERT_WEBHOOK_URL is set, so it is safe to start on.
@dg.run_failure_sensor(default_status=dg.DefaultSensorStatus.RUNNING)
def run_failure_alert(context: dg.RunFailureSensorContext) -> None:
    """Log every failed run, and send it to the webhook when there is one."""
    run = context.dagster_run
    error = context.failure_event.message or "no error message"
    context.log.error(f"Run {run.run_id} of job {run.job_name} failed: {error}")
    if not config.ALERT_WEBHOOK_URL:
        return
    reason = post_alert(
        config.ALERT_WEBHOOK_URL,
        {
            "text": f"Dagster run failed: {run.job_name} ({run.run_id}): {error}",
            "job_name": run.job_name,
            "run_id": run.run_id,
            "error": error,
        },
    )
    # A broken webhook must not break the sensor, so it is only logged
    if reason:
        context.log.warning(f"Could not send the alert: {reason}")


if __name__ == "__main__":
    print(f"{run_failure_alert.name = }")
    print(f"ALERT_WEBHOOK_URL is set = {bool(config.ALERT_WEBHOOK_URL)}")
