from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, TypeAlias

if TYPE_CHECKING:
    from dsctl.models.common import YamlObject

ResidueValue: TypeAlias = (
    str
    | int
    | float
    | bool
    | None
    | Sequence["ResidueValue"]
    | Mapping[str, "ResidueValue"]
)

DS3_WEB_UI_RESIDUE_VERSIONS = frozenset(
    {
        "3.0.0",
        "3.0.1",
        "3.0.2",
        "3.0.3",
        "3.0.4",
        "3.0.5",
        "3.0.6",
        "3.1.0",
        "3.1.1",
        "3.1.2",
        "3.1.3",
        "3.1.4",
        "3.1.5",
        "3.1.6",
        "3.1.7",
        "3.1.8",
        "3.1.9",
        "3.2.0",
        "3.2.1",
        "3.2.2",
        "3.3.1",
        "3.3.2",
        "3.4.0",
        "3.4.1",
        "3.4.2",
        "3.4.3",
    }
)
SQL_WEB_UI_RESIDUE_KEYS = ("resourceList", "segmentSeparator")
SCRIPT_WEB_UI_STUB_KEYS = (
    "conditionResult",
    "dependence",
    "switchResult",
    "waitStartTimeout",
)


def is_inert_sql_ui_field(key: str, value: ResidueValue) -> bool:
    """Return whether one SQL native Web UI field is an inert empty default."""
    if key == "resourceList":
        return isinstance(value, list) and len(value) == 0
    if key == "segmentSeparator":
        return isinstance(value, str) and value == ""
    return False


def is_inert_http_ui_field(key: str, value: ResidueValue) -> bool:
    """Return whether one HTTP native Web UI field is an inert empty default."""
    return key == "resourceList" and isinstance(value, list) and len(value) == 0


def is_inert_script_ui_field(key: str, value: ResidueValue) -> bool:
    """Return whether one SHELL/PYTHON Web UI outer stub is empty and inert."""
    if key not in SCRIPT_WEB_UI_STUB_KEYS or not isinstance(value, Mapping):
        return False
    if not value:
        return True
    if key == "conditionResult":
        return set(value) <= {"successNode", "failedNode"} and all(
            isinstance(item, list) and len(item) == 0 for item in value.values()
        )
    if key == "dependence":
        depend_tasks = value.get("dependTaskList", [])
        return (
            set(value) <= {"dependTaskList", "relation"}
            and isinstance(depend_tasks, list)
            and len(depend_tasks) == 0
        )
    if key == "switchResult":
        depend_tasks = value.get("dependTaskList", [])
        next_node = value.get("nextNode")
        return (
            set(value) <= {"dependTaskList", "nextNode"}
            and isinstance(depend_tasks, list)
            and len(depend_tasks) == 0
            and next_node in (None, "")
        )
    return False


def strip_inert_web_ui_task_params(
    task_type: str,
    task_params: YamlObject,
    *,
    version: str,
) -> YamlObject:
    """Strip exact empty DS 3.x Web UI residue fields while failing closed on data."""
    if version not in DS3_WEB_UI_RESIDUE_VERSIONS:
        return task_params
    if (
        task_type == "SQL"
        and "sqlSource" not in task_params
        and "sqlResource" not in task_params
    ):
        return {
            key: value
            for key, value in task_params.items()
            if not is_inert_sql_ui_field(key, value)
        }
    if task_type == "HTTP":
        return {
            key: value
            for key, value in task_params.items()
            if not is_inert_http_ui_field(key, value)
        }
    if task_type in {"SHELL", "PYTHON"}:
        return {
            key: value
            for key, value in task_params.items()
            if not is_inert_script_ui_field(key, value)
        }
    return task_params
