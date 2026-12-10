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
from unittest.mock import AsyncMock, MagicMock

import pytest
from pytest_asyncio import fixture

from servicex.models import LogPage, LogRecord
from servicex.query_cache import QueryCache
from servicex.servicex_adapter import ServiceXAdapter
from servicex.servicex_client import ServiceXClient


def make_page(page, pages, per_page=2, has_next=None):
    start = (page - 1) * per_page
    return LogPage(
        logs=[
            LogRecord(
                timestamp=datetime.datetime(2026, 12, 4, tzinfo=datetime.timezone.utc)
                + datetime.timedelta(seconds=start + i),
                level="ERROR",
                message=f"m{start + i}",
            )
            for i in range(per_page)
        ],
        page=page,
        per_page=per_page,
        pages=pages,
        total=pages * per_page,
        has_next=page < pages if has_next is None else has_next,
    )


def paged(pages, has_next=None):
    return AsyncMock(
        side_effect=lambda *a, page=1, **kw: make_page(page, pages, has_next=has_next)
    )


@fixture
def adapter(mocker):
    mocker.patch("servicex.servicex_client.QueryCache").return_value = MagicMock(
        spec=QueryCache
    )
    mock_adapter = MagicMock(spec=ServiceXAdapter)
    mocker.patch("servicex.servicex_client.ServiceXAdapter").return_value = mock_adapter
    return mock_adapter


@fixture
def sx(adapter):
    return ServiceXClient(config_path="tests/example_config.yaml")


def test_get_transform_logs_sync(sx, adapter):
    adapter.get_transform_logs = paged(1)
    page = sx.get_transform_logs(
        "abc", level="ERROR", component="science", since="t", page=2, per_page=10
    )
    assert isinstance(page, LogPage)
    adapter.get_transform_logs.assert_awaited_once_with(
        "abc", level="ERROR", component="science", since="t", page=2, per_page=10
    )


@pytest.mark.asyncio
async def test_get_dataset_logs_async(sx, adapter):
    adapter.get_dataset_logs = paged(1)
    await sx.get_dataset_logs_async(42, level="WARNING")
    adapter.get_dataset_logs.assert_awaited_once_with(
        42, level="WARNING", component=None, since=None, page=1, per_page=50
    )


def test_supports_log_api(sx, adapter):
    adapter.supports_log_api = AsyncMock(return_value=True)
    assert sx.supports_log_api()


def test_iter_transform_logs_walks_every_page(sx, adapter):
    adapter.get_transform_logs = paged(3)
    records = list(sx.iter_transform_logs("abc", level="ERROR", per_page=2))
    assert [r.message for r in records] == [f"m{i}" for i in range(6)]
    assert [c.kwargs["page"] for c in adapter.get_transform_logs.await_args_list] == [
        1,
        2,
        3,
    ]
    assert all(
        c.kwargs["level"] == "ERROR" for c in adapter.get_transform_logs.await_args_list
    )


def test_iter_dataset_logs_limit(sx, adapter):
    adapter.get_dataset_logs = paged(3)
    records = list(sx.iter_dataset_logs(42, limit=3, per_page=2))
    assert [r.message for r in records] == ["m0", "m1", "m2"]
    # Does not fetch the third page once the limit is reached
    assert adapter.get_dataset_logs.await_count == 2


def test_iter_stops_on_inconsistent_has_next(sx, adapter):
    # A server that always says there is more must not loop forever
    adapter.get_transform_logs = paged(2, has_next=True)
    records = list(sx.iter_transform_logs("abc"))
    assert len(records) == 4
    assert adapter.get_transform_logs.await_count == 2


@pytest.mark.asyncio
async def test_iter_transform_logs_async(sx, adapter):
    adapter.get_transform_logs = paged(3)
    messages = [r.message async for r in sx.iter_transform_logs_async("abc")]
    assert messages == [f"m{i}" for i in range(6)]
    limited = [r async for r in sx.iter_transform_logs_async("abc", limit=1)]
    assert len(limited) == 1


@pytest.mark.asyncio
async def test_iter_dataset_logs_async(sx, adapter):
    adapter.get_dataset_logs = paged(2)
    messages = [r.message async for r in sx.iter_dataset_logs_async(42)]
    assert messages == ["m0", "m1", "m2", "m3"]
