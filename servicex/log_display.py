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
"""
Helpers to show log records from the ServiceX log API to a user, shared by the
command line interface and the error reporting of ``deliver()``.
"""

from __future__ import annotations

from typing import Iterable, List

from rich.markup import escape

from servicex.models import LogRecord

# How many of the most recent error records ``deliver()`` shows with an error
ERROR_RECORDS_SHOWN = 5


def format_timestamp(record: LogRecord) -> str:
    return record.timestamp.strftime("%Y-%m-%d %H:%M:%S")


def format_record(record: LogRecord, markup: bool = True) -> str:
    """
    One record as text: ``time LEVEL [component] message`` followed by the whole
    indented ``log_body`` if there is one. With ``markup`` the server provided text
    is escaped so it can be passed to a rich markup aware logger or console.
    """
    esc = escape if markup else (lambda s: s)
    component = f"[{record.component}] " if record.component else ""
    line = f"{format_timestamp(record)} {record.level} {component}{record.message}"
    lines = [esc(line)]
    body = record.log_body
    if body:
        for body_line in body.rstrip().splitlines():
            lines.append("    " + esc(body_line))
    return "\n".join(lines)


def format_records_for_error(records: Iterable[LogRecord]) -> str:
    """All records as rich-markup-safe text, one after another"""
    return "\n".join(format_record(r) for r in records)


def transform_logs_cli_hint(request_id: str, level: str = "ERROR") -> str:
    return f"servicex transforms logs {request_id} --level {level}"


def dataset_logs_cli_hint(dataset_id: int, level: str = "ERROR") -> str:
    return f"servicex datasets logs {dataset_id} --level {level}"


def records_to_json(records: List[LogRecord]) -> List[dict]:
    return [r.model_dump(mode="json") for r in records]
