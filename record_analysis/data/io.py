from os import path
import pyarrow as pa
import pyarrow.parquet as pq
import pandas as pd
from pathlib import Path
import typing as t
import uuid

from record_analysis.app_logger import get_logger
from record_analysis import exceptions


logger = get_logger(__name__)


def save(
        buffer: t.List,
        file_name: str,
        target_path: Path,
        schema: t.Optional[pa.Schema] = None
) -> None:
    target_parquet = target_path / file_name
    block_name = f"{str(uuid.uuid4()).replace('-', '')}-0.parquet"
    try:
        if not buffer:
            logger.info(f"Skipping empty buffer")
            return
        if not path.exists(target_parquet):
            target_parquet.mkdir(parents=False, exist_ok=False)

        if schema:
            logger.info(f"Saving data using PyArrow with the specified schema to {target_parquet / block_name}")
            table = pa.Table.from_pylist(buffer, schema=schema)
            pq.write_table(table, target_parquet / block_name)
            logger.info(f"Data successfully written to {target_parquet / block_name}")
        else:
            # TODO(zhaoyang79) Deprecated
            df = pd.DataFrame(buffer)
            logger.info(f"Saving data using Pandas to {target_parquet / block_name}")
            df.to_parquet(
                path=target_parquet / block_name,
                engine="pyarrow",
                compression="snappy",
            )
    except Exception as e:
        logger.exception(f"Saving data to {target_parquet / block_name}: {e}")
        raise exceptions.ExportError(e) from e


def chunk_save(
        buffer: t.List,
        data: t.Union[t.Dict, t.List],
        file_name: str,
        target_path: Path,
        chunk_size: int,
        schema: pa.Schema = None
) -> None:
    if isinstance(data, (list, tuple)):
        buffer.extend(data)
        data.clear()
    elif isinstance(data, dict):
        buffer.append(data)
    else:
        logger.error(f"chunk save meeting unsupported type: {type(data)}")
        raise exceptions.ExportError()

    if len(buffer) >= chunk_size:
        save(buffer, file_name, target_path, schema)
        buffer.clear()