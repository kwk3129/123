"""
columnar_conversion RA2 task
将 .rec 文件中的 OnboardMessage 按 topic 展平，输出 19 张 Parquet 列存表。

依赖：
  - av-proto: avproto.common.proto.onboard_message.onboard_message_pb2
  - record_analysis (RA2 framework)
  - pyarrow
"""

import argparse
from typing import Iterator

from record_analysis import data, ra2


def execute(seg: data.Segment, args: argparse.Namespace) -> Iterator[data.Result]:
    from avproto.common.proto.onboard_message.onboard_message_pb2 import OnboardMessage
    from record_analysis_task.columnar_conversion import schemas, extractors

    record_loader = data.RecordLoader(
        segment=seg,
        message_class=OnboardMessage,
        queue_size=50,
        timeout=300,
    )

    # 持久 buffer：跨多次 yield 保持引用，由 RA2 chunk_save 管理清空
    buffers = {name: [] for name in schemas.ALL_TABLES}

    for msg in record_loader:
        for table_name, row in extractors.route_message(msg, seg.record_name):
            yield data.Result(
                buffer=buffers[table_name],
                batch_out=row,
                file_name=f"{table_name}.parquet",
                schema=schemas.ALL_TABLES[table_name],
            )

    # flush 残留数据
    for table_name, buffer in buffers.items():
        if buffer:
            yield data.Result(
                buffer=buffer,
                file_name=f"{table_name}.parquet",
                schema=schemas.ALL_TABLES[table_name],
            )


def run_merge(args: argparse.Namespace):
    """Stage 2: merge segment parquet chunks into date-partitioned files."""
    import json
    import os
    import time
    import ray

    from record_analysis_task.columnar_conversion.scripts.merge_parquet import (
        build_manifest,
        merge_partition,
    )
    from record_analysis.app_logger import get_logger

    logger = get_logger(__name__)

    segment_base = os.path.join(args.output_dir, "segment")
    merged_base = os.path.join(args.output_dir, "merged")

    manifest = build_manifest(segment_base)

    # Save manifest summary
    manifest_path = os.path.join(args.output_dir, "merge_manifest.json")
    serializable = {
        table: {dt: len(files) for dt, files in by_dt.items()}
        for table, by_dt in manifest.items()
    }
    with open(manifest_path, "w") as f:
        json.dump(serializable, f, indent=2, sort_keys=True)

    total_tasks = sum(len(by_dt) for by_dt in manifest.values())
    logger.info(f"Submitting {total_tasks} merge tasks ...")

    futures = []
    for table_name, by_dt in manifest.items():
        for dt, file_paths in by_dt.items():
            ref = merge_partition.remote(
                table_name, dt, file_paths, merged_base
            )
            futures.append(ref)

    results = []
    start = time.time()

    while futures:
        done, futures = ray.wait(
            futures,
            num_returns=1,
            timeout=300
        )

        for ref in done:
            try:
                result = ray.get(ref)
                results.append(result)
                logger.info(
                    f"[{len(results)}/{total_tasks}] "
                    f"{result['table']}/dt={result['dt']}: "
                    f"{result['total_rows']} rows, {result['parts_written']} parts, "
                    f"{result['elapsed_s']}s"
                )
            except Exception as e:
                logger.error(f"merge task failed: {e}")

    elapsed = time.time() - start
    total_rows = sum(r["total_rows"] for r in results)
    total_parts = sum(r["parts_written"] for r in results)

    logger.info(
        f"Merge complete: {len(results)}/{total_tasks} tasks, "
        f"{total_rows} total rows, {total_parts} parts, {elapsed:.0f}s"
    )


if __name__ == "__main__":
    modules = {
        "Localization",
        "Canbus",
        "Perception",
        "Planning",
        "Control",
        "ControlArbitration",
        "Prediction",
        "TrafficLight",
        "Routing",
        "MapCompilerV2",
        "Odometry",
        "ArbitrationMonitorMadcMaster10H2",
        "ArbitrationMonitorSafety10H2",
        "Alert",
        "Maeb",
        "DataMining",
        "InterventionReport",
        "CustomTag",
        "PerceptionEvent",
        "PredictionEvent",
        "TrafficLightEvent",
    }

    args = ra2.parse_argument()
    args.chunk_size = 10000

    # Stage 1: Extract
    ra2.main(args, modules, execute)

    # Stage 2: Merge
    import ray

    if not ray.is_initialized():
        ray.init()

    run_merge(args)