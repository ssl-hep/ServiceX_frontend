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
import logging
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from rich.progress import Progress

from servicex.models import CachedDataset, LogLevel, LogPage, LogRecord, Status
from servicex.query_core import (
    LOG_ARRIVAL_RETRIES,
    ServiceXException,
    failed_files_url,
)
from servicex.servicex_adapter import ServiceXAdapter

REQUEST_ID = "b8c508d0-ccf2-4deb-a1f7-65c839eebabf"


def record(i, message=None, body=None):
    return LogRecord(
        timestamp=datetime.datetime(
            2026, 12, 4, 12, 0, i, tzinfo=datetime.timezone.utc
        ),
        level="ERROR",
        level_no=40,
        component="science",
        message=message or f"error {i}",
        extra={"log_body": body} if body else {},
    )


def one_page(records):
    return LogPage(
        logs=records, page=1, per_page=5, pages=1, total=len(records), has_next=False
    )


@pytest.fixture(autouse=True)
def no_log_arrival_wait(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("servicex.query_core.asyncio.sleep", sleep)
    return sleep


@pytest.fixture
def adapter():
    sx = MagicMock(spec=ServiceXAdapter)
    sx.url = "https://servicex.org"
    sx.supports_log_api = AsyncMock(return_value=True)
    sx.get_transform_logs = AsyncMock(
        return_value=one_page([record(1, body="Traceback: boom")])
    )
    sx.get_dataset_logs = AsyncMock(
        return_value=one_page([record(2, message="Rucio: DID not found")])
    )
    sx.get_dataset = AsyncMock(
        return_value=CachedDataset(
            id=42,
            name="ds",
            did_finder="rucio",
            n_files=0,
            size=0,
            events=0,
            last_used=datetime.datetime.now(),
            last_updated=datetime.datetime.now(),
            lookup_status="does_not_exist",
            is_stale=False,
        )
    )
    return sx


@pytest.fixture
def query(python_dataset, adapter):
    python_dataset.servicex = adapter
    python_dataset.request_id = REQUEST_ID
    return python_dataset


def set_status(query, status, files=10, files_completed=5, files_failed=0):
    s = Mock(
        files=files,
        files_completed=files_completed,
        files_failed=files_failed,
        status=status,
        did_id=42,
        did="rucio://user.nobody:nothing",
        title="Test",
        request_id=REQUEST_ID,
    )
    query.current_status = s
    query.retrieve_current_transform_status = AsyncMock(return_value=s)


async def listen(query):
    await query.transform_status_listener(Mock(spec=Progress), Mock(), "t", Mock(), "d")


def logged_text(mock_logger, level="error"):
    return "\n".join(str(c.args[0]) for c in getattr(mock_logger, level).call_args_list)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status, match",
    [
        (Status.canceled, r'^Request "Test" was canceled$'),
        (Status.fatal, r'^Fatal issue in ServiceX server for request "Test" $'),
    ],
)
async def test_failed_transform_shows_recent_errors(query, adapter, status, match):
    set_status(query, status)
    with patch("servicex.query_core.logger") as mock_logger:
        with pytest.raises(ServiceXException, match=match):
            await listen(query)

    adapter.get_transform_logs.assert_awaited_once_with(
        REQUEST_ID, level=LogLevel.error, page=1, per_page=5
    )
    adapter.get_dataset_logs.assert_not_called()
    text = logged_text(mock_logger)
    assert "error 1" in text
    assert "Traceback: boom" in text
    assert f"servicex transforms logs {REQUEST_ID} --level ERROR" in text


@pytest.mark.asyncio
async def test_bad_dataset_shows_did_finder_logs(query, adapter):
    set_status(query, Status.bad_dataset, files=0, files_completed=0)
    with patch("servicex.query_core.logger") as mock_logger:
        with pytest.raises(
            ServiceXException, match="dataset problem: Dataset does not exist"
        ):
            await listen(query)

    adapter.get_dataset_logs.assert_awaited_once_with(
        42, level=LogLevel.warning, page=1, per_page=5
    )
    adapter.get_transform_logs.assert_not_called()
    text = logged_text(mock_logger)
    assert "Rucio: DID not found" in text
    assert "servicex datasets logs 42 --level WARNING" in text


@pytest.mark.asyncio
async def test_bad_dataset_unknown_lookup_status(query, adapter):
    adapter.get_dataset.return_value.lookup_status = "something_new"
    set_status(query, Status.bad_dataset, files=0, files_completed=0)
    with pytest.raises(ServiceXException, match="dataset problem: something_new"):
        await listen(query)


@pytest.mark.asyncio
async def test_zero_files_shows_did_finder_logs(query, adapter):
    set_status(query, Status.complete, files=0, files_completed=0)
    with patch("servicex.query_core.logger") as mock_logger:
        await listen(query)
    adapter.get_dataset_logs.assert_awaited_once()
    assert "Rucio: DID not found" in logged_text(mock_logger, "warning")


@pytest.mark.asyncio
async def test_failed_files_logs_are_kept_for_the_report(query, adapter):
    set_status(query, Status.complete, files_failed=2)
    await listen(query)
    assert [r.message for r in query._failed_files_logs] == ["error 1"]


@pytest.mark.asyncio
async def test_successful_transform_fetches_no_logs(query, adapter):
    set_status(query, Status.complete)
    await listen(query)
    adapter.get_transform_logs.assert_not_called()
    assert query._failed_files_logs is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        RuntimeError("Failed to get logs: 500"),
        ValueError("Transform not found"),
        ConnectionError("network down"),
    ],
)
async def test_log_fetch_failure_never_hides_the_error(query, adapter, failure, caplog):
    adapter.get_transform_logs.side_effect = failure
    set_status(query, Status.canceled)
    with caplog.at_level(logging.DEBUG, logger="servicex.query_core"):
        with pytest.raises(ServiceXException, match="was canceled"):
            await listen(query)
    assert "Unable to retrieve logs" in caplog.text


@pytest.mark.asyncio
async def test_capability_check_failure_never_hides_the_error(query, adapter):
    adapter.supports_log_api.side_effect = RuntimeError("no /servicex")
    set_status(query, Status.fatal)
    with pytest.raises(ServiceXException, match="Fatal issue"):
        await listen(query)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [Status.canceled, Status.fatal, Status.bad_dataset])
async def test_server_without_log_api(query, adapter, status):
    adapter.supports_log_api.return_value = False
    set_status(query, status)
    with patch("servicex.query_core.logger") as mock_logger:
        with pytest.raises(ServiceXException):
            await listen(query)
    adapter.get_transform_logs.assert_not_called()
    adapter.get_dataset_logs.assert_not_called()
    assert "servicex transforms logs" not in logged_text(mock_logger)
    assert "servicex datasets logs" not in logged_text(mock_logger)


@pytest.mark.asyncio
async def test_fetches_most_recent_records(query, adapter):
    # 12 records over 3 pages of 5: the last page only holds 2, so the most recent
    # 5 are the last 3 of page 2 and both of page 3
    all_records = [record(i) for i in range(12)]

    def page(request_id, level, page, per_page):
        start = (page - 1) * per_page
        chunk = all_records[start:][:per_page]
        return LogPage(
            logs=chunk,
            page=page,
            per_page=per_page,
            pages=3,
            total=12,
            has_next=page < 3,
        )

    adapter.get_transform_logs = AsyncMock(side_effect=page)
    records = await query._fetch_recent_logs()
    assert [r.message for r in records] == [f"error {i}" for i in range(7, 12)]


@pytest.mark.asyncio
async def test_report_escapes_markup(query, adapter):
    adapter.get_transform_logs.return_value = one_page(
        [record(1, message="bad [bold]markup[/bold] and [/] here")]
    )
    set_status(query, Status.fatal)
    with patch("servicex.query_core.logger") as mock_logger:
        with pytest.raises(ServiceXException):
            await listen(query)
    assert r"\[bold]markup\[/bold] and \[/] here" in logged_text(mock_logger)


@pytest.mark.asyncio
async def test_report_shows_whole_message_and_log_body(query, adapter):
    body = "Traceback (most recent call last):\n" + "  frame\n" * 3000 + "KeyError: 'x'"
    adapter.get_transform_logs.return_value = one_page(
        [record(1, message="m" * 5000, body=body)]
    )
    set_status(query, Status.fatal)
    with patch("servicex.query_core.logger") as mock_logger:
        with pytest.raises(ServiceXException):
            await listen(query)
    text = logged_text(mock_logger)
    assert "m" * 5000 in text
    assert text.count("    frame") == 3000
    assert "KeyError: 'x'" in text


@pytest.mark.parametrize("url", ["https://servicex.org", "https://servicex.org/"])
def test_failed_files_url_has_no_double_slash(url):
    link = failed_files_url(url, REQUEST_ID)
    assert link == (
        f"https://servicex.org/transformation-request/{REQUEST_ID}/results?status=failure"
    )
    assert "//" not in link.split("://", 1)[1]


@pytest.mark.asyncio
async def test_waits_for_late_log_records(query, adapter, no_log_arrival_wait):
    # The status says Fatal before the error records reach the log store
    adapter.get_transform_logs = AsyncMock(
        side_effect=[one_page([]), one_page([]), one_page([record(1)])]
    )
    records = await query._fetch_recent_logs()
    assert [r.message for r in records] == ["error 1"]
    assert adapter.get_transform_logs.await_count == 3
    assert no_log_arrival_wait.await_count == 2


@pytest.mark.asyncio
async def test_gives_up_waiting_for_log_records(query, adapter, no_log_arrival_wait):
    adapter.get_transform_logs = AsyncMock(return_value=one_page([]))
    set_status(query, Status.fatal)
    with patch("servicex.query_core.logger") as mock_logger:
        with pytest.raises(ServiceXException, match="Fatal issue"):
            await listen(query)
    assert adapter.get_transform_logs.await_count == 1 + LOG_ARRIVAL_RETRIES
    # The CLI command is still offered
    assert "servicex transforms logs" in logged_text(mock_logger)
    assert "Most recent log messages" not in logged_text(mock_logger)


@pytest.mark.asyncio
async def test_zero_files_does_not_wait(query, adapter, no_log_arrival_wait):
    adapter.get_dataset_logs = AsyncMock(return_value=one_page([]))
    set_status(query, Status.complete, files=0, files_completed=0)
    await listen(query)
    adapter.get_dataset_logs.assert_awaited_once()


@pytest.mark.asyncio
async def test_canceled_does_not_wait(query, adapter, no_log_arrival_wait):
    adapter.get_transform_logs = AsyncMock(return_value=one_page([]))
    set_status(query, Status.canceled)
    with pytest.raises(ServiceXException, match="was canceled"):
        await listen(query)
    adapter.get_transform_logs.assert_awaited_once()
    no_log_arrival_wait.assert_not_awaited()


def test_log_messages_do_not_color_transform_ids():
    from rich.text import Text

    from servicex.query_core import shell_handler

    text = shell_handler.highlighter(
        Text(f"servicex transforms logs {REQUEST_ID}: 3/8 files")
    )
    styles = {text.plain[slice(s.start, s.end)]: str(s.style) for s in text.spans}
    assert REQUEST_ID not in styles
    assert styles["3"] == "repr.number"
