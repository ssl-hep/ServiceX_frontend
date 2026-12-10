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
Output of log records for the ``servicex transforms logs`` and
``servicex datasets logs`` commands.
"""

from __future__ import annotations

import json
import sys
import time
from typing import Callable, Iterable, List, Optional

import rich
import typer
from rich.markup import escape
from rich.text import Text

from servicex.app import pipeable_table
from servicex.log_display import format_timestamp, records_to_json
from servicex.models import LogLevel, LogRecord
from servicex.servicex_adapter import AuthorizationError, LogsNotSupportedError

LEVEL_STYLES = {
    "DEBUG": "dim",
    "INFO": "",
    "WARNING": "yellow",
    "ERROR": "bold red",
    "CRITICAL": "bold white on red",
}

level_opt = typer.Option(
    LogLevel.error,
    "-l",
    "--level",
    "--log-level",
    help="Only show records of this severity and above",
    case_sensitive=False,
)
component_opt = typer.Option(
    None,
    "--component",
    help="Only show records from this component (e.g. science, transformer_sidecar, "
    "servicex_app)",
)
since_opt = typer.Option(
    None,
    "--since",
    help="Only show records newer than this ISO 8601 time, e.g. 2026-12-04T12:00:00Z",
)
limit_opt = typer.Option(
    None, "-n", "--limit", help="Show at most this many records", min=1
)
json_opt = typer.Option(
    False, "--json", help="Print the records as JSON, for scripts and agents"
)
per_page_opt = typer.Option(
    100, "--per-page", help="Records fetched per request (maximum 500)", min=1, max=500
)


def records_table(records: Iterable[LogRecord], title: str):
    """
    A table of records: time, level, component and message. Long messages wrap, and
    ``log_body`` is shown under its record. Server text is never read as markup.
    """
    table = pipeable_table(title=title)
    table.add_column("Time", no_wrap=True)
    table.add_column("Level", no_wrap=True)
    table.add_column("Component", no_wrap=True)
    table.add_column("Message", overflow="fold")
    for r in records:
        message = Text(r.message or "")
        if r.log_body:
            message.append("\n")
            message.append(r.log_body.rstrip(), style="dim")
        table.add_row(
            format_timestamp(r),
            Text(r.level, style=LEVEL_STYLES.get(r.level, "")),
            Text(r.component or ""),
            message,
        )
    return table


def empty_result_message(
    level: Optional[LogLevel] = None,
    component: Optional[str] = None,
    since: Optional[str] = None,
) -> str:
    """
    The message shown when no record matches. It names the filters that were
    applied, so that the default (records of ERROR and above) is not read as
    "this has no logs".
    """
    narrowed = level is not None and level != LogLevel.debug
    message = "No log records found"
    if narrowed:
        message += f" at {level.value} level or above"
    if component:
        message += f" from component '{component}'"
    if since:
        message += f" since {since}"
    if narrowed:
        message += " (use -l debug to see records of every level)"
    return message


def run_log_command(
    fetch: Callable[[Optional[str], Optional[int]], Iterable[LogRecord]],
    title: str,
    id_key: str,
    id_value,
    as_json: bool,
    since: Optional[str],
    limit: Optional[int],
    is_done: Optional[Callable[[], bool]] = None,
    poll_interval: float = 5.0,
    level: Optional[LogLevel] = None,
    component: Optional[str] = None,
):
    """
    Fetch and print log records, turning API errors into a message and exit code 1.

    ``fetch(since, limit)`` returns the records newer than ``since``. With
    ``is_done`` set, keep polling for newer records until it returns True.
    ``level`` and ``component`` are the filters ``fetch`` applies; they only word
    the message shown when no record matches.
    """
    try:
        if is_done is None:
            records = list(fetch(since, limit))
            if as_json:
                print(json.dumps({id_key: id_value, "logs": records_to_json(records)}))
            elif records:
                rich.print(records_table(records, title))
            else:
                print(empty_result_message(level, component, since), file=sys.stderr)
            return

        shown = 0
        while True:
            # Check the status before fetching, so the fetch after the transform
            # finished picks up its last records
            done = is_done()
            remaining = None if limit is None else limit - shown
            records: List[LogRecord] = list(fetch(since, remaining))
            if records:
                shown += len(records)
                since = records[-1].timestamp.isoformat()
                if as_json:
                    for r in records_to_json(records):
                        print(json.dumps(r), flush=True)
                else:
                    rich.print(records_table(records, title))
            if done or (limit is not None and shown >= limit):
                return
            time.sleep(poll_interval)
    except LogsNotSupportedError as e:
        rich.print(f"[red]{e}[/red]", file=sys.stderr)
        raise typer.Exit(1)
    except (ValueError, AuthorizationError, RuntimeError) as e:
        rich.print(f"[red]Error: {escape(str(e))}[/red]", file=sys.stderr)
        raise typer.Exit(1)
