# Copyright (c) 2026, IRIS-HEP
# All rights reserved.
#
# Redistribution and use in source and binary forms, with or without
# modification, are permitted provided that the following conditions are met:
#
# * Redistributions of source code must retain the above copyright notice, this
#   list of conditions and the following disclaimer.
#
# * Redistributions in binary form must reproduce the above copyright notice,
#   this list of conditions and the following disclaimer in the documentation
#   and/or other materials provided with the distribution.
#
# * Neither the name of the copyright holder nor the names of its
#   contributors may be used to endorse or promote products derived from
#   this software without specific prior written permission.
#
# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
# AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
# IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
# DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
# FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
# DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
# SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
# CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
# OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
# OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
import datetime
import json
from unittest.mock import Mock, patch

import pytest

from servicex.models import LogLevel, LogRecord, Status
from servicex.servicex_adapter import LogsNotSupportedError

REQUEST_ID = "test-request-123"


def record(i, message=None, body=None, level="ERROR"):
    return LogRecord(
        timestamp=datetime.datetime(
            2026, 12, 4, 12, 0, i, tzinfo=datetime.timezone.utc
        ),
        level=level,
        level_no=40,
        component="science",
        message=message or f"error number {i}",
        extra={"log_body": body} if body else {},
    )


@pytest.fixture
def sx():
    with patch("servicex.app.transforms.ServiceXClient") as client:
        yield client.return_value


@pytest.fixture
def sx_datasets():
    with patch("servicex.app.datasets.ServiceXClient") as client:
        yield client.return_value


def run(script_runner, *args):
    return script_runner.run(["servicex", *args, "-c", "tests/example_config.yaml"])


def test_transform_logs_table(script_runner, sx):
    sx.iter_transform_logs.return_value = [
        record(1, body="Traceback (most recent call last):\nValueError: bad branch"),
        record(2, message="[bold]not markup[/bold]"),
    ]
    result = run(script_runner, "transforms", "logs", REQUEST_ID)

    assert result.returncode == 0, result.stderr
    assert "2026-12-04 12:00:01  ERROR  science  error number 1" in result.stdout
    assert "Traceback (most recent call last):" in result.stdout
    assert "ValueError: bad branch" in result.stdout
    assert "[bold]not markup[/bold]" in result.stdout
    sx.iter_transform_logs.assert_called_once_with(
        REQUEST_ID,
        level=LogLevel.error,
        component=None,
        since=None,
        per_page=100,
        limit=None,
    )


def test_transform_logs_filters(script_runner, sx):
    sx.iter_transform_logs.return_value = []
    result = run(
        script_runner,
        "transforms",
        "logs",
        REQUEST_ID,
        "--level",
        "warning",
        "--component",
        "transformer_sidecar",
        "--since",
        "2026-12-04T12:00:00Z",
        "-n",
        "7",
        "--per-page",
        "500",
    )
    assert result.returncode == 0, result.stderr
    assert (
        "No log records found at WARNING level or above from component "
        "'transformer_sidecar' since 2026-12-04T12:00:00Z "
        "(use -l debug to see records of every level)"
    ) in " ".join(result.stderr.split())
    sx.iter_transform_logs.assert_called_once_with(
        REQUEST_ID,
        level=LogLevel.warning,
        component="transformer_sidecar",
        since="2026-12-04T12:00:00Z",
        per_page=500,
        limit=7,
    )


def test_transform_logs_json(script_runner, sx):
    sx.iter_transform_logs.return_value = [record(1, body="trace"), record(2)]
    result = run(script_runner, "transforms", "logs", REQUEST_ID, "--json")

    assert result.returncode == 0, result.stderr
    output = json.loads(result.stdout)
    assert output["request_id"] == REQUEST_ID
    assert [r["message"] for r in output["logs"]] == [
        "error number 1",
        "error number 2",
    ]
    assert output["logs"][0]["extra"]["log_body"] == "trace"
    assert output["logs"][0]["timestamp"].startswith("2026-12-04T12:00:01")


def test_transform_logs_bad_level(script_runner, sx):
    result = run(script_runner, "transforms", "logs", REQUEST_ID, "--level", "BOGUS")
    assert result.returncode != 0
    sx.iter_transform_logs.assert_not_called()


def test_transform_logs_follow(script_runner, sx):
    sx.get_transform_status.side_effect = [
        Mock(status=Status.running),
        Mock(status=Status.running),
        Mock(status=Status.complete),
    ]
    sx.iter_transform_logs.side_effect = [
        [record(1), record(2)],
        [],
        [record(3)],
    ]
    result = run(
        script_runner,
        "transforms",
        "logs",
        REQUEST_ID,
        "--follow",
        "--poll-interval",
        "0.1",
        "--json",
    )

    assert result.returncode == 0, result.stderr
    lines = [json.loads(line) for line in result.stdout.splitlines()]
    assert [r["message"] for r in lines] == [
        "error number 1",
        "error number 2",
        "error number 3",
    ]
    sinces = [c.kwargs["since"] for c in sx.iter_transform_logs.call_args_list]
    # Each poll asks only for records newer than the last one shown
    assert sinces == [
        None,
        "2026-12-04T12:00:02+00:00",
        "2026-12-04T12:00:02+00:00",
    ]
    assert sx.get_transform_status.call_count == 3


def test_transform_logs_follow_respects_limit(script_runner, sx):
    sx.get_transform_status.return_value = Mock(status=Status.running)
    sx.iter_transform_logs.side_effect = [[record(1), record(2)], [record(3)]]
    result = run(
        script_runner,
        "transforms",
        "logs",
        REQUEST_ID,
        "-f",
        "--poll-interval",
        "0.1",
        "-n",
        "3",
    )
    assert result.returncode == 0, result.stderr
    limits = [c.kwargs["limit"] for c in sx.iter_transform_logs.call_args_list]
    assert limits == [3, 1]


def test_transform_logs_not_supported(script_runner, sx):
    sx.iter_transform_logs.side_effect = LogsNotSupportedError(
        "This ServiceX server (http://x) does not provide logs"
    )
    result = run(script_runner, "transforms", "logs", REQUEST_ID)
    assert result.returncode == 1
    assert "does not provide logs" in result.stderr


def test_transform_logs_not_found(script_runner, sx):
    sx.iter_transform_logs.side_effect = ValueError(f"Transform {REQUEST_ID} not found")
    result = run(script_runner, "transforms", "logs", REQUEST_ID)
    assert result.returncode == 1
    assert "not found" in result.stderr


def test_transform_logs_kibana(script_runner, sx):
    sx.get_transform_status.return_value = Mock(log_url="https://kibana.example.com")
    with patch("servicex.app.transforms.webbrowser.open") as browser:
        result = run(script_runner, "transforms", "logs", REQUEST_ID, "--kibana")
    assert result.returncode == 0, result.stderr
    assert "https://kibana.example.com" in result.stdout
    browser.assert_called_once()
    sx.iter_transform_logs.assert_not_called()


def test_transform_logs_kibana_without_log_url(script_runner, sx):
    sx.get_transform_status.return_value = Mock(log_url=None)
    with patch("servicex.app.transforms.webbrowser.open") as browser:
        result = run(script_runner, "transforms", "logs", REQUEST_ID, "--kibana")
    assert result.returncode == 1
    browser.assert_not_called()


def test_dataset_logs(script_runner, sx_datasets):
    sx_datasets.iter_dataset_logs.return_value = [
        record(1, message="Rucio: DID user.nobody:nothing not found")
    ]
    result = run(script_runner, "datasets", "logs", "42", "--level", "warning")
    assert result.returncode == 0, result.stderr
    assert "Rucio: DID user.nobody:nothing not found" in result.stdout
    sx_datasets.iter_dataset_logs.assert_called_once_with(
        42,
        level=LogLevel.warning,
        component=None,
        since=None,
        per_page=100,
        limit=None,
    )


def test_dataset_logs_empty_names_default_level(script_runner, sx_datasets):
    sx_datasets.iter_dataset_logs.return_value = []
    result = run(script_runner, "datasets", "logs", "42")
    assert result.returncode == 0, result.stderr
    message = " ".join(result.stderr.split())
    assert "No log records found at ERROR level or above" in message
    assert "use -l debug" in message


def test_dataset_logs_empty_at_debug(script_runner, sx_datasets):
    sx_datasets.iter_dataset_logs.return_value = []
    result = run(script_runner, "datasets", "logs", "42", "-l", "debug")
    assert result.returncode == 0, result.stderr
    assert result.stderr.strip() == "No log records found"


def test_dataset_logs_json(script_runner, sx_datasets):
    sx_datasets.iter_dataset_logs.return_value = [record(1)]
    result = run(script_runner, "datasets", "logs", "42", "--json")
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["dataset_id"] == 42


def test_dataset_logs_not_supported(script_runner, sx_datasets):
    sx_datasets.iter_dataset_logs.side_effect = LogsNotSupportedError("no logs here")
    result = run(script_runner, "datasets", "logs", "42")
    assert result.returncode == 1
    assert "no logs here" in result.stderr
