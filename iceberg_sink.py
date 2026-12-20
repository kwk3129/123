"""

Iceberg sink for columnar_conversion (design doc §3 存储架构 / §4.2 增量摄入).



将 merge 阶段产出的分区 parquet 文件注册到 Iceberg 表:

  merged/t_xxx/dt=YYYYMMDD/part-NNN.parquet  →  Iceberg table t_xxx (dt identity 分区)



设计要点:

  - catalog: pyiceberg SqlCatalog (SQLite catalog, per design doc)

  - 零拷贝注册: table.add_files() 引用已有 parquet 文件, 不重写数据

  - 前提: merge 阶段已把 dt 作为物理列写入文件 (identity 分区要求)

  - 幂等: 以 (table, dt) 为粒度, inspect.partitions() 中已存在的 dt 直接跳过,

    重复运行 run.py 不会产生重复数据

  - 回填: ICEBERG_REBUILD=1 时 drop 重建该表, 适用于迟到数据重刷某天全量

  - 配置全部走环境变量 (RA2 的 parse_argument 不方便扩展自定义参数):

      ICEBERG_CATALOG_URI  e.g. sqlite:////path/to/catalog.db

      ICEBERG_WAREHOUSE    e.g. file:///path/to/warehouse 或 s3://bucket/...

      ICEBERG_NAMESPACE    默认 columnar

      ICEBERG_REBUILD      "1" 表示 drop 后重建表（回填模式）



Usage (run.py Stage 2 末尾自动调用):

  iceberg_sink.register_merge_results(merged_base, results)

"""



import os

from typing import Dict, List, Optional



from record_analysis.app_logger import get_logger



logger = get_logger(__name__)



ENV_CATALOG_URI = "ICEBERG_CATALOG_URI"

ENV_WAREHOUSE = "ICEBERG_WAREHOUSE"

ENV_NAMESPACE = "ICEBERG_NAMESPACE"

ENV_REBUILD = "ICEBERG_REBUILD"



DEFAULT_NAMESPACE = "columnar"



# Iceberg 表属性: 与 merge 侧文件规格保持一致 (doc §3)

TABLE_PROPERTIES = {

"write.parquet.compression-codec": "zstd",

"write.target-file-size-bytes": str(256 * 1024 * 1024),

}



def sink_enabled() -> bool:

"""Iceberg 注册是否开启（由环境变量控制）."""

return bool(os.environ.get(ENV_CATALOG_URI)) and bool(os.environ.get(ENV_WAREHOUSE))



def get_catalog():

"""按环境变量构建 SqlCatalog（SQLite catalog）."""

from pyiceberg.catalog.sql import SqlCatalog



    uri = os.environ[ENV_CATALOG_URI]

    warehouse = os.environ[ENV_WAREHOUSE]

    catalog = SqlCatalog(

"columnar",

        uri=uri,

        warehouse=warehouse,

    )

    catalog.create_tables()

return catalog



def _namespace() -> str:

return os.environ.get(ENV_NAMESPACE, DEFAULT_NAMESPACE)



def _to_iceberg_schema(pa_schema):

"""pa.Schema → 带 field-id 的 pyiceberg Schema, 并补上 dt 分区列.



    背景: 直接把 pa.Schema 传给 create_table 时, pyiceberg 内部走

    _ConvertToIcebergWithoutIDs, 中间 Schema 没有 field-id, 之后

    assign_fresh_partition_spec_ids 用 source_id 反查列名必然失败

    ("Could not find in old schema: 1000: dt: identity(n)").

    因此这里先显式转换出带 id 的 Schema (assign_fresh_schema_ids 按

    声明顺序分配 1..n), 再用 dt 的真实 field_id 构建 PartitionSpec.

    """

import pyarrow as pa

from pyiceberg.io.pyarrow import _ConvertToIcebergWithoutIDs, visit_pyarrow

from pyiceberg.schema import assign_fresh_schema_ids



if "dt" not in pa_schema.names:

        pa_schema = pa.schema(list(pa_schema) + [pa.field("dt", pa.string())])



return assign_fresh_schema_ids(

        visit_pyarrow(pa_schema, _ConvertToIcebergWithoutIDs())

    )



def _ensure_table(catalog, table_name: str, pa_schema):

"""建表（幂等）: identity(dt) 分区 + ZSTD 属性.



    重建（drop）不在这里做: 由 _drop_tables_for_rebuild 在批次入口统一处理,

    避免同一批次内多个 dt 重复 drop 把已注册的数据抹掉.

    """

import pyiceberg.exceptions

from pyiceberg.partitioning import PartitionField, PartitionSpec

from pyiceberg.transforms import IdentityTransform



    namespace = _namespace()

    catalog.create_namespace_if_not_exists(namespace)



    identifier = (namespace, table_name)

try:

return catalog.load_table(identifier)

except pyiceberg.exceptions.NoSuchTableError:

pass



    ice_schema = _to_iceberg_schema(pa_schema)

    dt_field = ice_schema.find_field("dt")

    spec = PartitionSpec(

        PartitionField(

            source_id=dt_field.field_id,

            field_id=1000,

            transform=IdentityTransform(),

            name="dt",

        )

    )

    table = catalog.create_table_if_not_exists(

        identifier,

        schema=ice_schema,

        partition_spec=spec,

        properties=TABLE_PROPERTIES,

    )

    logger.info(f"created Iceberg table {identifier}, partition={spec}")

return table



def registered_dts(table) -> set:

"""表里已注册的 dt 分区值集合（幂等判断依据）.



    注意: 刚建好、还没任何 snapshot 的表, inspect.partitions() 会抛

    ValueError("Cannot get a snapshot ..."), 视为空集合.

    """

try:

        rows = table.inspect.partitions().to_pylist()

except ValueError:

return set()

    dts = set()

for row in rows:

        part = row["partition"]

if part:

            dts.add(str(part["dt"]))

return dts



def _drop_tables_for_rebuild(catalog, table_names):

"""ICEBERG_REBUILD=1 时在批次入口一次性 drop 涉及的表（回填模式）.



    必须整批只 drop 一次: 若每个 (table, dt) 都 drop+重建,

    同一批次后面的 dt 会把前面刚注册的数据抹掉.

    """

import pyiceberg.exceptions



if os.environ.get(ENV_REBUILD, "") != "1":

return

for table_name in table_names:

        identifier = (_namespace(), table_name)

try:

            catalog.drop_table(identifier)

            logger.warning(f"ICEBERG_REBUILD=1: dropped table {identifier}")

except pyiceberg.exceptions.NoSuchTableError:

pass



def register_partition(

    catalog,

    table_name: str,

    dt: str,

    file_paths: List[str],

    pa_schema,

) -> bool:

"""把一个 (table, dt) 的 merged part 文件注册进 Iceberg.



    返回 True 表示本次实际注册, False 表示该 dt 已存在（幂等跳过）.

    """

    table = _ensure_table(catalog, table_name, pa_schema)



if dt in registered_dts(table):

        logger.info(f"skip {table_name}/dt={dt}: partition already registered")

return False



    table.add_files(file_paths)

    logger.info(

        f"registered {table_name}/dt={dt}: {len(file_paths)} files "

        f"({sum(os.path.getsize(f) for f in file_paths) / 1048576:.1f} MB)"

    )

return True



def register_merge_results(

    merged_base: str,

    results: List[Dict],

    schemas: Optional[Dict] = None,

) -> Dict[str, int]:

"""Stage 2 入口: 按 merge 结果批量注册 Iceberg.



    在 run_merge 驱动进程里串行提交（SQLite catalog 单写者安全），

    单表失败不阻塞其它表。



    results: merge_partition Ray task 返回的 dict 列表

      {table, dt, files_read, total_rows, parts_written, elapsed_s}

    schemas: {table_name: pa.Schema}, 默认取 columnar_conversion.schemas.ALL_TABLES

    """

if schemas is None:

from record_analysis_task.columnar_conversion.schemas import ALL_TABLES



        schemas = ALL_TABLES



    catalog = get_catalog()

    stats = {"registered": 0, "skipped": 0, "failed": 0}



# 回填模式: 整批一次性 drop 重建, 保证表内数据与本批全量一致

    _drop_tables_for_rebuild(

        catalog, {r["table"] for r in results if r.get("parts_written", 0) > 0}

    )



for result in results:

        table_name, dt = result["table"], result["dt"]

if result.get("parts_written", 0) == 0:

continue

        part_dir = os.path.join(merged_base, table_name, f"dt={dt}")

try:

            file_paths = sorted(

                os.path.join(part_dir, f)

for f in os.listdir(part_dir)

if f.endswith(".parquet")

            )

except FileNotFoundError:

            logger.error(f"missing merged dir {part_dir}, skip {table_name}/dt={dt}")

            stats["failed"] += 1

continue



if not file_paths:

            logger.warning(f"no part files in {part_dir}, skip {table_name}/dt={dt}")

continue



try:

if register_partition(catalog, table_name, dt, file_paths, schemas[table_name]):

                stats["registered"] += 1

else:

                stats["skipped"] += 1

except Exception as e:

            logger.error(f"iceberg register failed for {table_name}/dt={dt}: {e}")

            stats["failed"] += 1



    logger.info(f"Iceberg registration done: {stats}")

return stats
