"""Tests of the run failure alert: it always logs, and only posts when a webhook URL is set."""

import http.client
import io
import json
import runpy
import urllib.error
import urllib.request

import dagster as dg
import pytest

from dagster_hello_world import config
from dagster_hello_world.defs.alerts import post_alert, run_failure_alert

URL = "https://hooks.example.com/secret-token"


@dg.op
def broken_step() -> None:
    raise ValueError("the API is down")


@dg.job
def broken_job() -> None:
    broken_step()


def failure_context(instance: dg.DagsterInstance) -> dg.RunFailureSensorContext:
    """The context Dagster gives to the sensor after a run of broken_job failed."""
    result = broken_job.execute_in_process(instance=instance, raise_on_error=False)
    assert not result.success
    context = dg.build_run_status_sensor_context(
        sensor_name="run_failure_alert",
        dagster_event=result.get_run_failure_event(),
        dagster_instance=instance,
        dagster_run=result.dagster_run,
    )
    return context.for_run_failure()


def fake_urlopen(requests: list[urllib.request.Request], error: Exception | None = None):
    """A urlopen replacement that remembers the request, or raises the error."""

    def urlopen(request: urllib.request.Request, timeout: float):
        requests.append(request)
        if error:
            raise error
        return io.BytesIO(b"ok")

    return urlopen


def test_post_alert_sends_the_payload_as_json(monkeypatch: pytest.MonkeyPatch) -> None:
    requests: list[urllib.request.Request] = []
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen(requests))

    assert post_alert(URL, {"text": "hello"}) is None

    request = requests[0]
    assert request.full_url == URL
    assert request.get_method() == "POST"
    assert request.get_header("Content-type") == "application/json"
    assert json.loads(request.data) == {"text": "hello"}  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (urllib.error.URLError("no route"), "URLError"),
        (TimeoutError("too slow"), "TimeoutError"),
        (ValueError(f"unknown url type: {URL}"), "ValueError"),
        # Not an OSError: what http.client raises when the server sends something that is not HTTP
        (http.client.BadStatusLine("garbage"), "BadStatusLine"),
    ],
)
def test_post_alert_returns_the_reason_instead_of_raising(
    monkeypatch: pytest.MonkeyPatch, error: Exception, reason: str
) -> None:
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen([], error))
    assert post_alert(URL, {}) == reason


def test_failure_is_logged_and_nothing_is_posted_without_a_webhook(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(config, "ALERT_WEBHOOK_URL", "")
    requests: list[urllib.request.Request] = []
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen(requests))
    instance = dg.DagsterInstance.ephemeral()

    run_failure_alert(failure_context(instance))
    logs = capfd.readouterr().err

    run = instance.get_runs()[0]
    assert f"Run {run.run_id} of job broken_job failed" in logs
    assert "broken_step" in logs
    assert requests == []


def test_failure_is_posted_to_the_webhook(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(config, "ALERT_WEBHOOK_URL", URL)
    requests: list[urllib.request.Request] = []
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen(requests))
    instance = dg.DagsterInstance.ephemeral()

    run_failure_alert(failure_context(instance))
    logs = capfd.readouterr().err

    payload = json.loads(requests[0].data)  # type: ignore[arg-type]
    run = instance.get_runs()[0]
    assert payload["job_name"] == "broken_job"
    assert payload["run_id"] == run.run_id
    assert "broken_step" in payload["error"]
    # Slack and Mattermost webhooks show the "text" field
    assert payload["text"].startswith("Dagster run failed: broken_job")
    assert "secret-token" not in logs


def test_a_failing_webhook_is_logged_and_does_not_crash_the_sensor(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(config, "ALERT_WEBHOOK_URL", URL)
    monkeypatch.setattr(
        urllib.request, "urlopen", fake_urlopen([], urllib.error.URLError("no route"))
    )

    run_failure_alert(failure_context(dg.DagsterInstance.ephemeral()))
    logs = capfd.readouterr().err

    assert "Could not send the alert: URLError" in logs
    # The URL has a secret token, so it must never end up in the logs
    assert "secret-token" not in logs


def test_the_sensor_is_on_by_default() -> None:
    """It only logs, and posts when the webhook is set, so it is safe to start on."""
    assert run_failure_alert.default_status == dg.DefaultSensorStatus.RUNNING


def test_python_dash_m_prints_whether_the_webhook_is_set(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(config, "ALERT_WEBHOOK_URL", URL)
    runpy.run_module("dagster_hello_world.defs.alerts", run_name="__main__")
    output = capsys.readouterr().out.splitlines()
    assert output == [
        "run_failure_alert.name = 'run_failure_alert'",
        "ALERT_WEBHOOK_URL is set = True",
    ]
