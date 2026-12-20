from dataclasses import dataclass
from enum import IntEnum
import pyarrow as pa
from pathlib import Path
import typing as t
from ray.raylet import ObjectRef


class ReturnCode(IntEnum):
    SUCCESS = 0
    FAIL = -1


@dataclass
class Segment(object):
    record_name: str
    module_names: t.Union[t.Tuple[str, ...], str]
    start_time: int
    end_time: int
    case_id: int = -1
    case_time_ns: int = -1
    case: t.Any = None
    path: Path = None

    def __post_init__(self):
        if isinstance(self.module_names, str):
            self.module_names = (self.module_names,)


@dataclass
class Result(object):
    buffer: t.List
    file_name: str
    schema: pa.Schema
    batch_out: t.Union[t.Dict, t.List] = None


@dataclass
class FailureExecuteInfo:
    case_id: int
    record_name: str
    trunc_start_time: str
    trunc_end_time: str
    extract_duration_s: int
    error_type: str
    attempt: int


@dataclass
class TaskResult:
    return_code: ReturnCode
    segment: Segment
    error: t.Optional[Exception]
    duration: float


@dataclass
class Future:
    segment: Segment
    obj_ref: ObjectRef