#!/usr/bin/env python3.14
"""
Distributed merge of segment-level parquet chunks into date-partitioned files.

Uses Ray + PyArrow to merge columnar_conversion output:
    segment/**/t_xxx.parquet -> merged/t_xxx/dt=YYYYMMDD/part-NNN.parquet

Design:
  - Work unit: (table_name, dt) pair -> one Ray task
  - File discovery: two-level listdir (record/case), not recursive walk
  - Streaming merge: PyArrow read -> sort -> write in target_part_size chunks
  - Output: ZSTD compressed, row_group_size=128K, sorted by frame_timestamp_ns

Usage (via RA2 framework for Ray cluster):
    python3.14 merge_parquet.py --user zhaoyang79 --output_dir <dolphinfs_path>

Required: --output_dir must point to the columnar_conversion output root,
which contains segment/ and will have merged/ created alongside it.
"""

import argparse
import json
import logging
import os
import time
from collections import defaultdict
from pathlib import Path
from typing import Dict, List, Tuple

import pyarrow as pa
import pyarrow.parquet as pq
import ray

from record_analysis import ra2
from record_analysis.app_logger import get_logger

logger = get_logger(__name__)


# ── Config ────────────────────────────────────────────────────────────────

TARGET_PART_SIZE_BYTES = 256 * 1024 * 1024  # 256 MB per output part
ROW_GROUP_SIZE = 128 * 1024                 # 128K rows per row-group
COMPRESSION = "zstd"


# ── Phase 1: Build manifest ──────────────────────────────────────────────

def build_manifest(segment_base: str) -> Dict[str, Dict[str, List[str]]]:
    """Scan segment directory and build {table: {dt: [file_paths]}} manifest.

    Uses two-level listdir (record/case) instead of os.walk for speed.
    Only includes segments with job.done marker.
    """
    logger.info(f"Scanning segments under {segment_base} ...")
    start = time.time()

    # table_name -> dt -> [chunk file paths]
    manifest: Dict[str, Dict[str, List[str]]] = defaultdict(
        lambda: defaultdict(list)
    )
    segment_count = 0

    for record_dir in os.listdir(segment_base):
        rp = os.path.join(segment_base, record_dir)
        if not os.path.isdir(rp):
            continue

        dt = record_dir[:8]  # extract date from record_name, e.g. 20260226

        for case_dir in os.listdir(rp):
            cp = os.path.join(rp, case_dir)
            if not os.path.isdir(cp):
                continue

            if not os.path.isfile(os.path.join(cp, "job.done")):
                continue

            segment_count += 1

            for item in os.listdir(cp):
                if not item.endswith(".parquet"):
                    continue

                tp = os.path.join(cp, item)
                if not os.path.isdir(tp):
                    continue

                for f in os.listdir(tp):
                    if f.endswith(".parquet"):
                        manifest[item][dt].append(os.path.join(tp, f))

    elapsed = time.time() - start

    total_files = sum(
        len(files)
        for by_dt in manifest.values()
        for files in by_dt.values()
    )

    logger.info(
        f"Manifest built: {segment_count} segments, {len(manifest)} tables, "
        f"{total_files} files, {elapsed:.1f}s"
    )

    return manifest


# ── Phase 2: Merge one (table, dt) partition ─────────────────────────────

@ray.remote
def merge_partition(
    table_name: str,
    dt: str,
    file_paths: List[str],
    output_dir: str,
) -> Dict:
    """Merge all chunk files for one (table, dt) into part files."""

    import pyarrow as pa
    import pyarrow.parquet as pq

    merge_logger = get_logger(f"merge.{table_name}.{dt}")
    start = time.time()

    out_base = os.path.join(output_dir, table_name, f"dt={dt}")
    os.makedirs(out_base, exist_ok=True)

    # Read all chunks, accumulate into batches, flush when hitting target size
    part_index = 0
    accumulated = []
    accumulated_rows = 0
    accumulated_bytes = 0  # estimated
    schema = None
    total_rows = 0
    files_read = 0

    def flush():
        nonlocal part_index, accumulated, accumulated_rows, accumulated_bytes

        if not accumulated:
            return

        merged_table = pa.concat_tables(accumulated)

        # Sort by frame_timestamp_ns if column exists
        if "frame_timestamp_ns" in merged_table.column_names:
            indices = pa.compute.sort_indices(
                merged_table,
                sort_keys=[("frame_timestamp_ns", "ascending")],
            )
            merged_table = merged_table.take(indices)

        out_path = os.path.join(
            out_base,
            f"part-{part_index:04d}.parquet",
        )

        pq.write_table(
            merged_table,
            out_path,
            compression=COMPRESSION,
            row_group_size=ROW_GROUP_SIZE,
        )

        merge_logger.info(
            f"wrote {out_path}: {merged_table.num_rows} rows, "
            f"{os.path.getsize(out_path) / 1048576:.1f}MB"
        )

        part_index += 1
        accumulated = []
        accumulated_rows = 0
        accumulated_bytes = 0

    for fp in file_paths:
        try:
            t = pq.read_table(fp)
        except Exception as e:
            merge_logger.warning(f"skip unreadable file {fp}: {e}")
            continue

        if schema is None:
            schema = t.schema

        files_read += 1
        total_rows += t.num_rows

        accumulated.append(t)
        accumulated_rows += t.num_rows
        accumulated_bytes += t.nbytes

        if accumulated_bytes >= TARGET_PART_SIZE_BYTES:
            flush()

    flush()  # remaining data

    elapsed = time.time() - start

    return {
        "table": table_name,
        "dt": dt,
        "files_read": files_read,
        "total_rows": total_rows,
        "parts_written": part_index,
        "elapsed_s": round(elapsed, 1),
    }


# ── Main ─────────────────────────────────────────────────────────────────

def main():
    args = ra2.parse_argument()

    ray.init(address="auto")

    segment_base = os.path.join(args.output_dir, "segment")
    merged_base = os.path.join(args.output_dir, "merged_v2")

    # Phase 1: build manifest on driver
    manifest = build_manifest(segment_base)

    # Save manifest for debugging / resumability
    manifest_path = os.path.join(
        args.output_dir,
        "merge_manifest.json",
    )

    serializable = {
        table: {
            dt: len(files)
            for dt, files in by_dt.items()
        }
        for table, by_dt in manifest.items()
    }

    with open(manifest_path, "w") as f:
        json.dump(
            serializable,
            f,
            indent=2,
            sort_keys=True,
        )

    logger.info(f"Manifest summary saved to {manifest_path}")

    # Phase 2: submit merge tasks
    total_tasks = sum(
        len(by_dt)
        for by_dt in manifest.values()
    )

    logger.info(f"Submitting {total_tasks} merge tasks ...")

    futures = []
    task_keys = []

    for table_name, by_dt in manifest.items():
        for dt, file_paths in by_dt.items():
            ref = merge_partition.remote(
                table_name,
                dt,
                file_paths,
                merged_base,
            )
            futures.append(ref)
            task_keys.append(f"{table_name}/{dt}")

    # Gather results with progress
    results = []
    start = time.time()

    while futures:
        done, futures = ray.wait(
            futures,
            num_returns=1,
            timeout=300,
        )

        for ref in done:
            try:
                result = ray.get(ref)
                results.append(result)

                logger.info(
                    f"[{len(results)}/{total_tasks}] "
                    f"{result['table']}/dt={result['dt']}: "
                    f"{result['total_rows']} rows, "
                    f"{result['parts_written']} parts, "
                    f"{result['elapsed_s']}s"
                )

            except Exception as e:
                logger.error(f"merge task failed: {e}")

    elapsed = time.time() - start

    total_rows = sum(
        r["total_rows"]
        for r in results
    )

    total_parts = sum(
        r["parts_written"]
        for r in results
    )

    logger.info(
        f"Merge complete: {len(results)}/{total_tasks} tasks, "
        f"{total_rows} total rows, {total_parts} parts, "
        f"elapsed: {elapsed:.0f}s"
    )


if __name__ == "__main__":
    main()
