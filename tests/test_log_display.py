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

from servicex.log_display import format_record
from servicex.models import LogRecord


def test_format_record():
    r = LogRecord(
        timestamp=datetime.datetime(2026, 12, 4, 12, 0, 1),
        level="ERROR",
        component="science",
        message="failed [red]",
        extra={"log_body": "line 1\nline 2\n"},
    )
    assert format_record(r) == (
        "2026-12-04 12:00:01 ERROR \\[science] failed \\[red]\n    line 1\n    line 2"
    )
    assert format_record(r, markup=False).splitlines()[0].endswith("failed [red]")


def test_format_record_without_component_or_body():
    r = LogRecord(timestamp=datetime.datetime(2026, 12, 4), level="INFO", message="hi")
    assert format_record(r) == "2026-12-04 00:00:00 INFO hi"


def test_format_record_prints_everything():
    body = "\n".join(f"line {i} " + "x" * 300 for i in range(2000))
    r = LogRecord(
        timestamp=datetime.datetime(2026, 12, 4),
        level="ERROR",
        message="m" * 5000,
        extra={"log_body": body},
    )
    lines = format_record(r).splitlines()
    assert lines[0].endswith("m" * 5000)
    assert len(lines) == 2001
    assert lines[-1] == "    line 1999 " + "x" * 300
