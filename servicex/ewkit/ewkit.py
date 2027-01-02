# Copyright (c) 2027, IRIS-HEP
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

import json
from pathlib import Path
from typing import Annotated, Any, Optional

import pydantic
import ruamel.yaml
from ruamel.yaml.nodes import MappingNode

from ..query_core import QueryStringGenerator


@pydantic.dataclasses.dataclass
class EWKitQuery(QueryStringGenerator):
    """Make ntuples from DAODs with EWKit. Each input file gives one ROOT file."""

    yaml_tag = "!EWKit"
    default_codegen = "ewkit"

    analysis: Annotated[str, pydantic.Field(pattern=r"^[A-Za-z0-9_]+$")]
    """Name of the analysis in EWKit's data directory. EWKit changes the selections of some
    analyses by name, so it is required even though the config is sent too"""
    config: pydantic.FilePath
    """Path to the analysis's YAML config. If it has an Extend line, the config that the line
    names is sent too"""
    max_events: int = -1
    """Number of events to process in each input file. -1 for all"""
    systematics: Optional[bool] = None
    """Turns systematics on or off. None for what the config says"""
    no_filter: bool = False
    """Save all events regardless of the analysis's filters"""
    no_thinning: bool = False
    """Save all objects regardless of the config's thinning"""
    image: Optional[str] = None
    """Science image to use. None for the deployment's default"""

    @pydantic.field_validator("max_events")
    @classmethod
    def positive_or_all(cls, value: int) -> int:
        if value != -1 and value < 1:
            raise ValueError("max_events has to be positive, or -1 for all")
        return value

    def generate_selection_string(self) -> str:
        config = self.config.read_text(encoding="utf-8")
        query: dict[str, Any] = {
            "analysis": self.analysis,
            "config": config,
            "max_events": self.max_events,
            "systematics": self.systematics,
            "no_filter": self.no_filter,
            "no_thinning": self.no_thinning,
        }

        blocks = _config_blocks(self.config, config)
        if "Extend" in blocks:
            # As in EWKit, the path is relative to the config that has the Extend line
            base_path = self.config.parent / str(blocks["Extend"])
            if not base_path.is_file():
                raise FileNotFoundError(
                    f"{self.config} extends {base_path}, which doesn't exist"
                )
            base_config = base_path.read_text(encoding="utf-8")
            if "Extend" in _config_blocks(base_path, base_config):
                raise ValueError(
                    f"{self.config} extends {base_path}, which has an Extend line too. "
                    "EWKit follows only one"
                )
            query["base_config"] = base_config

        if self.image is not None:
            query["image"] = self.image

        return json.dumps(query)

    @classmethod
    def from_yaml(cls, constructor, node):
        if not isinstance(node, MappingNode):
            raise ValueError(
                f"{cls.yaml_tag} takes a mapping of options, such as 'analysis: DiTaus'"
            )
        return cls(**constructor.construct_mapping(node))


def _config_blocks(path: Path, text: str) -> dict:
    yaml = ruamel.yaml.YAML(typ="safe", pure=True)
    yaml.allow_duplicate_keys = True  # as in EWKit, where the last one counts
    blocks = yaml.load(text)
    if not isinstance(blocks, dict):
        raise ValueError(f"{path} has to be a YAML mapping of config blocks")
    return blocks
