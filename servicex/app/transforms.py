# Copyright (c) 2022, IRIS-HEP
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
import asyncio
import urllib.parse
from urllib.parse import urlunparse
from pathlib import Path
from typing import Optional, List
import webbrowser
import re
from enum import Enum

import rich
import rich.box
import typer
from rich.progress import Progress

from servicex.app import pipeable_table
from servicex.app.cli_options import (
    backend_cli_option,
    config_file_option,
    cache_dir_option,
)
from servicex.download_adapter import get_download_adapter
from servicex.app.log_output import (
    component_opt,
    json_opt,
    level_opt,
    limit_opt,
    per_page_opt,
    run_log_command,
    since_opt,
)
from servicex.models import Status, ResultFile, LogLevel
from servicex.query_core import DONE_STATUS
from servicex.servicex_client import ServiceXClient

transforms_app = typer.Typer(name="transforms", no_args_is_help=True)
complete_opt = typer.Option(
    None, "--complete", help="Only show successfully completed transforms"
)
running_opt = typer.Option(
    None, "--running", help="Only show transforms that are currently running"
)
transform_id_arg = typer.Argument(help="Transform ID")
local_dir_opt = typer.Option(".", "-d", help="Local dir to download to")
concurrency_opt = typer.Option(
    20, "--concurrency", help="Number of concurrent downloads"
)
time_frame_opt = typer.Option(
    "month", "-f", "--time-frame", help="Time Frame", case_sensitive=False
)


@transforms_app.callback()
def transforms():
    """
    Sub-commands for interacting with transforms.
    """
    pass


@transforms_app.command(no_args_is_help=False)
def list(
    backend: Optional[str] = backend_cli_option,
    config_path: Optional[str] = config_file_option,
    complete: Optional[bool] = complete_opt,
    running: Optional[bool] = running_opt,
    cache_dir: Optional[str] = cache_dir_option,
):
    """
    List the transforms that have been run.
    """

    def transform_filter(status: Status) -> bool:
        if complete and status == Status.complete:
            return True
        if running and status == Status.running:
            return True
        if not complete and not running:
            return True
        return False

    sx = ServiceXClient(backend=backend, config_path=config_path, cache_dir=cache_dir)

    table = pipeable_table(title="ServiceX Transforms")
    table.add_column("Transform ID")
    table.add_column("Title")
    table.add_column("Status")
    table.add_column("Files")
    transforms = sx.get_transforms()
    for t in transforms:
        if transform_filter(t.status):
            table.add_row(t.request_id, t.title, t.status, str(t.files_completed))

    rich.print(table)


@transforms_app.command(no_args_is_help=True)
def files(
    backend: Optional[str] = backend_cli_option,
    config_path: Optional[str] = config_file_option,
    transform_id: str = transform_id_arg,
    cache_dir: Optional[str] = cache_dir_option,
):
    """
    List the files that were produced by a transform.
    """

    sx = ServiceXClient(backend=backend, config_path=config_path, cache_dir=cache_dir)

    async def list_files(sx: ServiceXClient, transform_id: str) -> List[ResultFile]:
        transform = await sx.get_transform_status_async(transform_id)
        minio = await get_download_adapter(transform, sx.servicex)
        return await minio.list_bucket()

    result_files = asyncio.run(list_files(sx, transform_id))
    table = pipeable_table(title=f"Files from {transform_id}")
    table.add_column("filename")
    table.add_column("Size(Mb)")
    table.add_column("Filetype")
    for f in result_files:
        table.add_row(f.filename, "%.2f" % (f.size / 1e6), f.extension)
    rich.print(table)


@transforms_app.command(no_args_is_help=True)
def download(
    backend: Optional[str] = backend_cli_option,
    config_path: Optional[str] = config_file_option,
    transform_id: str = transform_id_arg,
    local_dir: str = local_dir_opt,
    concurrency: int = concurrency_opt,
    cache_dir: Optional[str] = cache_dir_option,
):
    """
    Download the files that were produced by a transform.
    """

    async def download_files(sx: ServiceXClient, transform_id: str, local_dir):
        s3_semaphore = asyncio.Semaphore(concurrency)

        async def download_with_progress(filename) -> Path:
            async with s3_semaphore:
                p = await minio.download_file(
                    filename,
                    local_dir,
                    shorten_filename=sx.config.shortened_downloaded_filename,
                )
            progress.advance(download_progress)
            return p

        transform = await sx.get_transform_status_async(transform_id)
        minio = await get_download_adapter(transform, sx.servicex)
        file_list = await minio.list_bucket()
        progress.update(download_progress, total=len(file_list))
        progress.start_task(download_progress)

        tasks = [download_with_progress(f.filename) for f in file_list]
        return await asyncio.gather(*tasks)

    with Progress() as progress:
        download_progress = progress.add_task("Downloading", start=False, total=None)
        sx = ServiceXClient(
            backend=backend, config_path=config_path, cache_dir=cache_dir
        )
        result_files = asyncio.run(download_files(sx, transform_id, local_dir))

    for path in result_files:
        print(path.as_posix())


@transforms_app.command(no_args_is_help=True)
def delete(
    backend: Optional[str] = backend_cli_option,
    config_path: Optional[str] = config_file_option,
    transform_id_list: List[str] = transform_id_arg,
    cache_dir: Optional[str] = cache_dir_option,
):
    """
    Delete a completed transform along with the result files.
    """
    sx = ServiceXClient(backend=backend, config_path=config_path, cache_dir=cache_dir)
    for transform_id in transform_id_list:
        sx.delete_transform(transform_id)
        sx.delete_transform_from_cache(transform_id)

        print(f"Transform {transform_id} deleted")


@transforms_app.command(no_args_is_help=True)
def cancel(
    backend: Optional[str] = backend_cli_option,
    config_path: Optional[str] = config_file_option,
    transform_id_list: List[str] = transform_id_arg,
    cache_dir: Optional[str] = cache_dir_option,
):
    """
    Cancel a running transform request.
    """
    sx = ServiceXClient(backend=backend, config_path=config_path, cache_dir=cache_dir)
    for transform_id in transform_id_list:
        sx.cancel_transform(transform_id)
        print(f"Transform {transform_id} cancelled")


class TimeFrame(str, Enum):
    r"""
    Time Frame levels: 'day', 'week' & 'month'
    """

    day = ("day",)
    week = ("week",)
    month = ("month",)


def create_kibana_link_parameters(
    log_url, transform_id=None, log_level: LogLevel = LogLevel.error
):
    """
    Add a filter to a Kibana dashboard URL to show only results for a given request ID
    with an ERROR level or higher.
    """
    decoded_url = urllib.parse.urlparse(log_url)

    view_match = re.search(r"/view/([^?]+)", decoded_url.fragment)
    instance_match = re.search(r"instance:([^)]+)", decoded_url.fragment)
    index_match = re.search(r"index:'([^']+)'", decoded_url.fragment)

    view = view_match.group(1) if view_match else None
    instance = instance_match.group(1) if instance_match else None
    index = index_match.group(1) if index_match else None

    # If we are unable to parse the fragment, return the original URL
    if view is None or instance is None or index is None:
        return log_url

    _a = f"(filters:!((query:(match_phrase:(instance:{instance}))),(query:(match_phrase:(request_id:'{transform_id}'))),(query:(match_phrase:(level:{log_level.value})))),index:'{index}')"  # NOQA  E502

    new_fragment = f"/view/{view}?embed=true&_g=(filters:!(),refreshInterval:(pause:!t,value:1000),time:(from:now-24h/h,to:now))"  # NOQA  E502
    new_fragment += f"&_a={urllib.parse.quote(_a)}"
    decoded_url = decoded_url._replace(fragment=new_fragment)
    return urlunparse(decoded_url)


@transforms_app.command(no_args_is_help=True)
def logs(
    backend: Optional[str] = backend_cli_option,
    config_path: Optional[str] = config_file_option,
    transform_id: str = transform_id_arg,
    level: LogLevel = level_opt,
    component: Optional[str] = component_opt,
    since: Optional[str] = since_opt,
    limit: Optional[int] = limit_opt,
    follow: bool = typer.Option(
        False,
        "-f",
        "--follow",
        help="Keep printing new records until the transform is done",
    ),
    poll_interval: float = typer.Option(
        5.0, "--poll-interval", help="Seconds between polls with --follow", min=0.1
    ),
    as_json: bool = json_opt,
    per_page: int = per_page_opt,
    kibana: bool = typer.Option(
        False,
        "--kibana",
        help="Instead, print and open the link to the server's Kibana dashboard",
    ),
):
    """
    Show the log records of a transform: the app, transformer and science container logs.
    """
    sx = ServiceXClient(backend=backend, config_path=config_path)

    if kibana:
        transform = sx.get_transform_status(transform_id)
        if not transform.log_url:
            rich.print("This ServiceX server does not provide a Kibana dashboard")
            raise typer.Exit(1)
        kibana_link = create_kibana_link_parameters(
            transform.log_url, transform_id=transform_id, log_level=level
        )
        print(kibana_link)
        webbrowser.open(kibana_link)
        return

    def fetch(since, limit):
        return sx.iter_transform_logs(
            transform_id,
            level=level,
            component=component,
            since=since,
            per_page=per_page,
            limit=limit,
        )

    def is_done() -> bool:
        return sx.get_transform_status(transform_id).status in DONE_STATUS

    run_log_command(
        fetch,
        title=f"Logs of transform {transform_id}",
        id_key="request_id",
        id_value=transform_id,
        as_json=as_json,
        since=since,
        limit=limit,
        is_done=is_done if follow else None,
        poll_interval=poll_interval,
        level=level,
        component=component,
    )
