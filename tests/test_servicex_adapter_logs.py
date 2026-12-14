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
from json import JSONDecodeError
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from servicex.models import LogLevel, LogPage
from servicex.servicex_adapter import (
    AuthorizationError,
    LogsNotSupportedError,
    ServiceXAdapter,
)

CAPS = ["log_messages_api"]


def log_page_json(n=2, page=1, pages=1, total=2, key="request_id", key_value="abc"):
    return {
        key: key_value,
        "logs": [
            {
                "timestamp": f"2026-12-04T12:00:0{i}+00:00",
                "level": "ERROR",
                "level_no": 40,
                "logger": "science",
                "component": "science",
                "message": f"message {i}",
                "extra": {"log_body": "Traceback..."} if i == 0 else {},
            }
            for i in range(n)
        ],
        "page": page,
        "per_page": 50,
        "pages": pages,
        "total": total,
        "has_next": page < pages,
    }


@pytest.fixture
def servicex():
    sx = ServiceXAdapter("https://servicex.org")
    sx.get_servicex_capabilities = AsyncMock(return_value=CAPS)
    return sx


def ok(get, body):
    get.return_value = MagicMock()
    get.return_value.status_code = 200
    get.return_value.json.return_value = body


@pytest.mark.asyncio
async def test_supports_log_api(servicex):
    assert await servicex.supports_log_api()
    servicex.get_servicex_capabilities = AsyncMock(return_value=["other"])
    assert not await servicex.supports_log_api()


@pytest.mark.asyncio
@patch("servicex.servicex_adapter.AsyncClient.get")
async def test_get_transform_logs(get, servicex):
    ok(get, log_page_json())
    page = await servicex.get_transform_logs("abc")

    assert isinstance(page, LogPage)
    assert page.request_id == "abc"
    assert [r.message for r in page.logs] == ["message 0", "message 1"]
    assert page.logs[0].log_body == "Traceback..."
    assert page.logs[1].log_body is None
    assert page.logs[0].timestamp.tzinfo is not None
    get.assert_called_once()
    assert get.call_args.kwargs["url"] == (
        "https://servicex.org/servicex/transformation/abc/logs"
    )
    # Filters left out are not sent
    assert get.call_args.kwargs["params"] == {"page": 1, "per_page": 50}


@pytest.mark.asyncio
@patch("servicex.servicex_adapter.AsyncClient.get")
async def test_get_transform_logs_filters(get, servicex):
    ok(get, log_page_json())
    await servicex.get_transform_logs(
        "abc",
        level=LogLevel.warning,
        component="science",
        since=datetime.datetime(2026, 12, 4, 12, 0, 1),
        page=3,
        per_page=500,
    )
    assert get.call_args.kwargs["params"] == {
        "level": "WARNING",
        "component": "science",
        "since": "2026-12-04T12:00:01+00:00",  # naive times are taken as UTC
        "page": 3,
        "per_page": 500,
    }


@pytest.mark.asyncio
@patch("servicex.servicex_adapter.AsyncClient.get")
async def test_get_logs_level_and_since_strings(get, servicex):
    ok(get, log_page_json())
    await servicex.get_transform_logs("abc", level="error", since="2026-12-04T12:00Z")
    params = get.call_args.kwargs["params"]
    assert params["level"] == "ERROR"
    assert params["since"] == "2026-12-04T12:00Z"


@pytest.mark.asyncio
@patch("servicex.servicex_adapter.AsyncClient.get")
async def test_get_dataset_logs(get, servicex):
    ok(get, log_page_json(key="dataset_id", key_value=42))
    page = await servicex.get_dataset_logs(42, level="ERROR")
    assert page.dataset_id == 42
    assert get.call_args.kwargs["url"] == (
        "https://servicex.org/servicex/datasets/42/logs"
    )
    assert get.call_args.kwargs["params"]["level"] == "ERROR"


@pytest.mark.asyncio
@patch("servicex.servicex_adapter.AsyncClient.get")
async def test_get_logs_not_supported(get, servicex):
    servicex.get_servicex_capabilities = AsyncMock(return_value=[])
    with pytest.raises(LogsNotSupportedError, match="does not provide logs"):
        await servicex.get_transform_logs("abc")
    with pytest.raises(LogsNotSupportedError):
        await servicex.get_dataset_logs(42)
    get.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("per_page", [0, 501])
@patch("servicex.servicex_adapter.AsyncClient.get")
async def test_get_logs_per_page_bounds(get, servicex, per_page):
    with pytest.raises(ValueError, match="per_page"):
        await servicex.get_transform_logs("abc", per_page=per_page)
    get.assert_not_called()


@pytest.mark.asyncio
@patch("servicex.servicex_adapter.AsyncClient.get")
async def test_get_logs_errors(get, servicex):
    get.return_value = MagicMock()
    for code in (401, 403):
        get.return_value.status_code = code
        with pytest.raises(AuthorizationError):
            await servicex.get_transform_logs("abc")

    get.return_value.status_code = 404
    with pytest.raises(ValueError, match="Transform abc not found"):
        await servicex.get_transform_logs("abc")
    with pytest.raises(ValueError, match="Dataset 42 not found"):
        await servicex.get_dataset_logs(42)

    get.return_value.status_code = 400
    get.return_value.json.return_value = {"message": "Unknown log level BOGUS"}
    with pytest.raises(ValueError, match="Unknown log level BOGUS"):
        await servicex.get_transform_logs("abc", level="BOGUS")

    get.return_value.status_code = 500
    get.return_value.json.side_effect = JSONDecodeError("", "", 0)
    get.return_value.text = "boom"
    with pytest.raises(RuntimeError, match="500 - boom"):
        await servicex.get_transform_logs("abc")
