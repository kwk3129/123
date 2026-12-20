import argparse
import json
import logging
import os
from os import path
from pathlib import Path
import ray
import socket
import shutil
import time
from typing import Dict, Any, List, Tuple, Callable, Iterator

from dataset_toolkit import Client, AVDataset
from dataset_toolkit.tool.task_metric import TaskMetricReporter
from dataset_toolkit.utils import process_dataset

# ra
from record_analysis import data
from record_analysis import utils
from record_analysis import exceptions
from record_analysis import ucdm
from record_analysis import app_logger
from record_analysis.config_client import ConfigClient
from record_analysis.metrics import TaskMetricsActor
from common.proto.data.server_data_pb2 import WorkflowJob
from record_analysis.utils.log_utils import log_failure_report, log_params


@ray.remote(num_cpus=0)
class ProgressActor:
    def run(self, metrics_actor, port: int = 8416, interval: int = 60) -> None:
        import json
        import socket as _socket
        import threading
        from http.server import BaseHTTPRequestHandler, HTTPServer

        _logger = app_logger.get_logger(__name__)

        def get_summary():
            try:
                return ray.get(metrics_actor.summary.remote())
            except Exception as e:
                return {"error": str(e)}

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/api/progress":
                    data = json.dumps(get_summary()).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.end_headers()
                    self.wfile.write(data)
                else:
                    self.send_response(404)
                    self.end_headers()

            def log_message(self, fmt, *args):
                pass

        host = _socket.gethostname()
        server = HTTPServer(("0.0.0.0", port), Handler)
        _logger.info("[Progress] HTTP API started: http://%s:%d/api/progress", host, port)

        def log_loop():
            while True:
                time.sleep(interval)
                try:
                    ray.get(metrics_actor.log_progress.remote())
                except Exception:
                    pass

        threading.Thread(target=log_loop, daemon=True).start()
        server.serve_forever()


RETRY_TIMES_LIMIT = 2
RETRY_BACKOFF_BASE_SECONDS = 3
RETRY_BACKOFF_MAX_SECONDS = 32
TIMEOUT_SECONDS_PER_TASK = 3600
PARQUET_FILE_PART_SIZE_MB = 300
RAY_DASHBOARD_PORT = 8417
DEFAULT_MERGE_CPU_PER_GROUP = 1
DEFAULT_MERGE_MEMORY_PER_GROUP = "3GB"
CONFIG_DEFAULT_CLIENT_ID = "ra2_admin"
CONFIG_DEFAULT_APPKEY = "com.example.avdata.ra2"
CONFIG_DEFAULT_ENV = "prod"
CONFIG_ALERT_CONFIG_KEY = "ra2.alert.config"


def is_cluster_job():
    return os.getenv("CLUSTER_SPEC") is not None


def is_master():
    fqdn = socket.getfqdn()
    if fqdn.endswith('.'):
        fqdn = fqdn[:-1]
    return "worker-0" in fqdn


def comma_separated_list(value):
    return value.split(',')


def parse_argument() -> argparse.Namespace:
    def parse_extra_args(args: argparse.Namespace, unknown_args):
        key = None
        for arg in unknown_args:
            if arg.startswith("--"):
                key = arg.lstrip("--")
                setattr(args, key, True)
            elif key:
                try:
                    value = int(arg)
                except ValueError:
                    value = arg
                setattr(args, key, value)
                key = None
        return args

    parser = argparse.ArgumentParser(description="Process some parameters")
    parser.add_argument("--user", type=str, required=True, help="用户mis id，必填")  # TODO(zhaoyang79) 想办法获取，不用用户传
    parser.add_argument("--output_dir", type=str, required=True,
                        help="结果输出路径，如果在云端跑则需要输入Dolphinfs地址")
    parser.add_argument("--commit_id", type=str, required=False, help="输入数据集CommitId，与名称二选一")
    parser.add_argument("--dataset_name", type=str, required=False, help="输入数据集名称，与CommitId二选一")
    parser.add_argument("--chunk_size", type=int, required=False, default=20000,
                        help="每个Case内多少条结果落一次盘，用来规避大量内存占用，但开始后会IO交替进行")
    parser.add_argument("--overwrite", action="store_true", help="是否覆盖原有结果")
    parser.add_argument("--segment_limit_num", type=int, default=-1, required=False,
                        help="开启后只处理前N个segment，适用于测试和小规模数据")
    parser.add_argument("--num_cpus_task", type=float, required=False, default=None, help="每个ray task需要的CPU数量")
    parser.add_argument("--num_gpus_task", type=float, required=False, default=None, help="每个ray task需要的内存数量")
    parser.add_argument("--memory_task", type=str, required=False, default=None, help="Memory bytes for function")
    parser.add_argument("--timeout_task", type=int, required=False, default=TIMEOUT_SECONDS_PER_TASK,
                        help="每个ray task的超时时间")
    parser.add_argument("--disable_ray_worker_reuse", action="store_true", required=False,
                        help="开启后每次执行都会新建一个ray worker，默认不开启，开启后可以规避worker内存泄漏问题，但会增加一定的资源消耗和调度时间")

    parser.add_argument("--job_name", type=str, required=False, default="test",
                        help="Workflow job name")
    parser.add_argument("--job_build_num", type=int, required=False, default=0,
                        help="Workflow build number")
    parser.add_argument("--task_name", type=str, required=False, default='',
                        help="Task name")
    parser.add_argument("--notify_env", type=str, required=False, default='prod',
                        help="Daxiang env: prod or test")
    parser.add_argument("--workflow_build_url", type=str, required=False, default='',
                        help="Workflow build url for alert message")
    parser.add_argument("--task_run_id", type=int, required=False, default=None,
                        help="task run id from workflow_task_metric, for lineage tracking")


    # merge dataset TODO(zhaoyang79) 删掉这部分参数
    parser.add_argument("--make_dataset", type=comma_separated_list, required=False, default=[],
                        help="A list of parquet filenames used to create the dataset")
    args, extra = parser.parse_known_args()
    args = parse_extra_args(args, extra)
    return args


def load_alert_config_from_config_center(logger: logging.Logger) -> Dict[str, Any]:
    config = {
        "pre_check_elapsed_minutes": 10,
        "pre_check_max_expected_total_minutes": 1380,
        "post_checks": [
            {
                "check_elapsed_minutes": 30,
                "max_estimated_total_growth_ratio": 0.5,
            }
        ],
        "quiet_start_hour": 22,
        "quiet_end_hour": 9,
        "notify_timezone": "Asia/Shanghai",
        "extra_notify_users": [],
    }

    config_env = os.getenv("RA2_CONFIG_ENV", os.getenv("env", CONFIG_DEFAULT_ENV))
    config_client_id = os.getenv("RA2_CONFIG_CLIENT_ID", CONFIG_DEFAULT_CLIENT_ID)
    config_appkey = os.getenv("RA2_CONFIG_APPKEY", CONFIG_DEFAULT_APPKEY)

    try:
        config_center = ConfigClient.init(
            client_id=config_client_id,
            env=config_env,
            appkey=config_appkey,
            cache_ttl=30,
        )
    except Exception as exc:
        logger.warning("Failed to initialize config center client, fallback defaults: %s", exc)
        return config

    try:
        remote_config = config_center.get_type_value(CONFIG_ALERT_CONFIG_KEY, "json")
        if not isinstance(remote_config, dict):
            return config

        if remote_config.get("pre_check_elapsed_minutes") is not None:
            config["pre_check_elapsed_minutes"] = int(remote_config["pre_check_elapsed_minutes"])

        if remote_config.get("pre_check_max_expected_total_minutes") is not None:
            config["pre_check_max_expected_total_minutes"] = int(
                remote_config["pre_check_max_expected_total_minutes"]
            )

        if isinstance(remote_config.get("post_checks"), list):
            config["post_checks"] = remote_config["post_checks"]

        if remote_config.get("quiet_start_hour") is not None:
            config["quiet_start_hour"] = int(remote_config["quiet_start_hour"])

        if remote_config.get("quiet_end_hour") is not None:
            config["quiet_end_hour"] = int(remote_config["quiet_end_hour"])

        if isinstance(remote_config.get("notify_timezone"), str) and remote_config["notify_timezone"]:
            config["notify_timezone"] = remote_config["notify_timezone"]

        if isinstance(remote_config.get("extra_notify_users"), list):
            config["extra_notify_users"] = [
                user.strip()
                for user in remote_config["extra_notify_users"]
                if isinstance(user, str) and user.strip()
            ]
    except Exception as exc:
        logger.warning("Failed to read config center alert config, fallback defaults: %s", exc)

    return config


def main(
        args: argparse.Namespace,
        modules: Tuple,
        extract_func: Callable[[data.Segment, argparse.Namespace], Iterator[data.Result]],
        **kwargs
) -> None:
    # TODO(weizijun): 治理日志
    try:
        ray_logger = app_logger.get_logger(name='ray_logger', log_file='/log/ray.log', log_level=logging.INFO)
    except FileNotFoundError as e:
        ray_logger = app_logger.get_logger()
    logger = app_logger.get_logger()
    logger.setLevel(logging.INFO)
    logger.info(f"args: {args}")
    # TODO: 改为从框架层面显式传参
    os.environ["user"] = args.user

    if is_cluster_job():
        logger.info("Running in mini-cluster mode based on MLP...")
        if is_master():
            logger.info("Driver node init ray and ready to submit jobs...")
            ray.init(address="auto")
        else:
            logger.info("Worker node, skip submitting...")
            return
    else:
        logger.info("Running in standalone mode or connect to existing cluster...")
        ray.init()

    alert_config = load_alert_config_from_config_center(logger)
    logger.info("RA2 alert config: %s", json.dumps(alert_config, ensure_ascii=False))
    metrics_actor = TaskMetricsActor.options(
        name="TaskMetricsActor", namespace="ra2", lifetime="detached"
    ).remote(
        notify_user=args.user,
        extra_notify_users=alert_config["extra_notify_users"],
        notify_enabled=True,
        notify_env=args.notify_env,
        pre_check_elapsed_minutes=alert_config["pre_check_elapsed_minutes"],
        pre_check_max_expected_total_minutes=alert_config["pre_check_max_expected_total_minutes"],
        post_checks=alert_config["post_checks"],
        quiet_start_hour=alert_config["quiet_start_hour"],
        quiet_end_hour=alert_config["quiet_end_hour"],
        notify_timezone=alert_config["notify_timezone"],
    )

    try:
        progress_actor = ProgressActor.remote()
        progress_actor.run.remote(metrics_actor, port=8416, interval=60)
    except Exception as e:
        logger.warning("[Progress] Failed to start progress actor: %s", e)

    # workflow apis  TODO(zhaoyang79) 这段埋点考虑替换成其他方案
    def create_workflow_job(name: str, commit_id: str) -> WorkflowJob:
        workflow = WorkflowJob()
        workflow.task_name = args.job_name
        workflow.build_id = args.job_build_num
        workflow.creator = args.user
        workflow.job_start_time = utils.now_timestamp()
        job_config = {
            "taskflow_name": args.job_name,
            "result_save_dir": args.output_dir,
            "dataset_name": dataset.name(),
            "dataset_version": dataset.commit_id()
        }
        workflow.job_config = json.dumps(job_config)
        return workflow

    def register_workflow(workflow: WorkflowJob):
        job_id = ucdm.insert_workflow_job(
            workflow_job=workflow,
            insert_columns=["task_name", "build_id", "job_start_time", "creator", "job_config"]
        )
        if job_id is None:
            raise Exception("Failed to insert workflow job")
        workflow.id = job_id
        logger.info(f"Register job to ucdm workflow, workflow_job_id={job_id}")

    def update_workflow(workflow: WorkflowJob, dataset: AVDataset, failure_case_count: int):
        workflow.job_finish_time = utils.now_timestamp()
        upload_attributes = {
            "failed_case_num": failure_case_count,
            "run_status": {
                "total_case_num": len(dataset),
                "failed_case_num": failure_case_count,
                "failed_case_detail": [],
            },
        }
        workflow.upload_attributes = json.dumps(upload_attributes)
        ucdm.update_workflow_job(
            workflow_job=workflow,
            update_columns=["job_finish_time", "upload_attributes"]
        )

    # job functions  # TODO(zhaoyang) review一次目前任务的机制，看是否有更优雅的方法，减少参数依赖
    def need_extract(target_path: Path) -> bool:
        flag = True
        if (target_path / "job.done").is_file():
            logger.info("Case already done.")
            flag = False  # already finish
        else:
            logger.info("New job for case.")
            if not path.exists(target_path):
                logger.info(f"Create new dir: {target_path}")
                target_path.mkdir(parents=True, exist_ok=True)
            flag = True  # new job
        if args.overwrite:
            logger.info("Forced refresh switch is on.")
            flag = True  # force refresh

        if flag:
            for item in target_path.glob("*.parquet"):
                if item.is_dir():
                    shutil.rmtree(target_path / item)
                else:
                    os.remove(target_path / item)
        return flag

    def update_finish_status(target_path: Path):
        logger.info(f"Update finish status for {target_path}")
        (target_path / "job.done").touch(exist_ok=True)

    def build_segment(case: Dict[str, Any], case_id: Any) -> data.Segment:
        start_timestamp_s = utils.strptime_dataset(case["trunc_start_time"])
        end_timestamp_s = utils.strptime_dataset(case["trunc_end_time"])
        seg = data.Segment(
            record_name=case["record_name"],
            module_names=modules,
            start_time=start_timestamp_s,
            end_time=end_timestamp_s,
            case_id=case_id,
            case=case,
            path=(
                    args.segment_path /  # base_dir
                    case['record_name'].split(':')[0] /  # record_dir
                    f"{case['record_name']}_{float(start_timestamp_s)}_{float(end_timestamp_s)}_{case_id}"
            # case_dir
            )
        )
        return seg

    @ray.remote(num_cpus=args.num_cpus_task, num_gpus=args.num_gpus_task,
                memory=utils.convert_to_bytes(args.memory_task))
    def execute(segment: data.Segment) -> data.TaskResult:
        attempt_start = time.time()
        case_info = {
            "id": segment.case_id,
            "record_name": segment.record_name,
            "trunc_start_time": segment.start_time,
            "trunc_end_time": segment.end_time
        }
        logger.info(f"Start to extract case: {case_info}")
        target_path = segment.path

        # Check if the segment has already completed the extraction task.
        # If the completion marker exists and the force refresh flag is false, skip this segment and return directly.
        if not need_extract(target_path):
            duration = max(int(time.time() - attempt_start), 0)
            return data.TaskResult(
                return_code=data.ReturnCode.SUCCESS,
                segment=segment,
                error=None,
                duration=duration
            )

        try:
            for output in extract_func(segment, args):
                if isinstance(output, data.Result):
                    # TODO(zhaoyang79) 接口优化，去掉tuple传参，去掉回调交给用户处理; 
                    if output.batch_out:
                        data.chunk_save(buffer=output.buffer, data=output.batch_out,
                                        file_name=output.file_name, target_path=target_path,
                                        chunk_size=args.chunk_size, schema=output.schema)
                    else:
                        data.save(buffer=output.buffer, file_name=output.file_name,
                                  target_path=target_path, schema=output.schema)
                else:
                    if len(output) == 3:
                        buffer, batch_out, file_name = output
                        data.chunk_save(buffer=buffer, data=batch_out, file_name=file_name,
                                        target_path=target_path, chunk_size=args.chunk_size)
                    elif len(output) == 2:
                        buffer, file_name = output
                        data.save(buffer=buffer, file_name=file_name, target_path=target_path)
        except Exception as e:
            import traceback
            logger.error(f"Failed to extract case {case_info['id']}, error: {traceback.format_exc()}")
            duration = max(int(time.time() - attempt_start), 0)
            return data.TaskResult(
                return_code=data.ReturnCode.FAIL,
                segment=segment,
                error=e,
                duration=duration
            )

        # case finish flag
        update_finish_status(target_path)
        logger.info(f"Finish to extract case: {case_info}")
        duration = max(int(time.time() - attempt_start), 0)
        return data.TaskResult(
            return_code=data.ReturnCode.SUCCESS,
            segment=segment,
            error=None,
            duration=duration
        )

    def submit_job(segment: data.Segment, futures: List[data.Future]):
        if args.disable_ray_worker_reuse:
            unique_id = f"{segment.case_id}_{int(time.time())}"
            obj_ref = execute.options(runtime_env={"env_vars": {"UNIQUE_ID": unique_id}}).remote(segment)
        else:
            obj_ref = execute.remote(segment)
        futures.append(data.Future(segment=segment, obj_ref=obj_ref))
        metrics_actor.case_submitted.remote(str(segment.case_id))

    def do_execute(segment_list: List[data.Segment]) -> None:
        futures: List[data.Future] = []
        retry_attempts: Dict[str, int] = {}

        # ----submitting----
        # The number of concurrent tasks executed depends on the amount of resources
        # passed through command-line arguments
        # it can be checked in the ray.remote() decorator from execute() function
        for segment in segment_list:
            submit_job(segment, futures)
        logger.info(f"Submitted {len(segment_list)} jobs!")

        # continually check job[SYNC]
        for future in futures:
            segment = future.segment
            ready, _ = ray.wait([future.obj_ref], timeout=args.timeout_task)

            # check result
            attempt_duration = 0
            if ready:
                result: data.TaskResult = ray.get(future.obj_ref)
                error = result.error
                attempt_duration = result.duration
                if result.return_code == data.ReturnCode.SUCCESS:  # success
                    logger.info(f"Success to extract case: {segment.case_id}")
                    metrics_actor.record_case_completed.remote(
                        str(segment.case_id),
                        success=True,
                        duration=result.duration,
                    )
                    continue
                logger.error(f"Failed to extract case: {segment.case_id}, error: {error}")
            else:  # timeout
                error = exceptions.TimeoutError
                logger.error(f"Case {segment.case_id} didn't finished within {args.timeout_task}s")
                ray.cancel(future.obj_ref)
                attempt_duration = args.timeout_task
                metrics_actor.case_timeout.remote(str(segment.case_id))

            if isinstance(error, type):
                error_type = error.__name__
            else:
                error_type = type(error).__name__

            # retry
            case_uniq_id = utils.content_hash(segment)
            if case_uniq_id not in retry_attempts:
                logger.info("Register retrying case to retry info...")
                retry_attempts[case_uniq_id] = 1
            retry_case_attempts = retry_attempts[case_uniq_id]
            do_retry = True

            failure_record = data.FailureExecuteInfo(
                case_id=segment.case_id,
                record_name=segment.record_name,
                trunc_start_time=utils.format_timestamp(segment.start_time),
                trunc_end_time=utils.format_timestamp(segment.end_time),
                extract_duration_s=attempt_duration,
                error_type=error_type,
                attempt=retry_case_attempts,
            )
            metrics_actor.record_failure_attempt.remote(failure_record)

            if isinstance(error, exceptions.RetryableException):  # retryable exception
                logger.error(f"Facing Retryable Exception, error: {error}")
                if retry_case_attempts > RETRY_TIMES_LIMIT:
                    logger.error(f"Case failed after {retry_case_attempts} attempts, case: {segment}")
                    do_retry = False
                else:
                    retry_attempts[case_uniq_id] += 1
            else:
                logger.error(f"Facing Non-Retryable Exception, error: {error}")
                logger.error(f"Case failed after {retry_case_attempts} attempts, case: {segment}")
                do_retry = False

            # submit the job until the end of the futures
            if do_retry:
                logger.info(f"Retrying case {segment} (attempt {retry_attempts[case_uniq_id]})")
                metrics_actor.case_retried.remote(str(segment.case_id))
                submit_job(segment, futures)
            else:
                metrics_actor.record_final_failure.remote(str(segment.case_id))
                metrics_actor.record_case_completed.remote(
                    str(segment.case_id),
                    success=False,
                    duration=attempt_duration,
                )
                logger.info(f"gather failed case: {segment.case_id}")

    def load_dataset(args: argparse.Namespace) -> AVDataset:
        if args.commit_id:
            Client.init("job", args.user)
            dataset = Client.load_dataset(commit_id=args.commit_id)
        elif args.dataset_name:
            Client.init("job", args.user)
            dataset = Client.load_dataset(name=args.dataset_name)
        elif hasattr(args, "dataset_list"):
            dataset_list = args.dataset_list
            if isinstance(dataset_list, AVDataset):
                dataset = dataset_list
            elif dataset_list is not None:
                dataset = AVDataset.from_list(dataset_list)
            else:
                raise NotImplementedError("Not supported dataset loading method.")
        else:
            raise NotImplementedError("Not supported dataset loading method.")
        return dataset

    def is_empty_dataset(dataset: AVDataset) -> bool:
        return len(dataset) == 0

    @ray.remote(
        num_cpus=DEFAULT_MERGE_CPU_PER_GROUP,
        memory=utils.convert_to_bytes(DEFAULT_MERGE_MEMORY_PER_GROUP)
    )
    def merge(output_file: Path, file_group: List[str]):
        utils.merge_parquet_task(file_group, output_file)

    def do_merge_parquet(file_name: str, segment_list: List[data.Segment]) -> None:
        # TODO(zhaoyang79) 用ray.data分布式进行
        # stap 0 获取当前时间戳 13位，作为dataset的版本号: dataset_version
        dataset_version = str(int(time.time() * 1000))
        merged_dir = Path(args.merged_path) / file_name
        if merged_dir.exists():
            shutil.rmtree(merged_dir)
        merged_dir.mkdir(parents=True, exist_ok=True)
        # step 1 遍历segment_list，拼接 segment.path / file_name 目录，并判断该目录下是否有job.done文件，找到segment.path / file_name / *.parquet，并记录尺寸
        file_size_list = []
        for segment in segment_list:
            if not (segment.path / "job.done").exists():
                continue
            parquet_files = list((segment.path / file_name).glob("**/*.parquet"))
            file_size_list.extend((parquet, os.path.getsize(parquet)) for parquet in parquet_files)
        # step 2 根据阈值进行分组，生成分组列表和index
        file_group_list = utils.group_files_by_size(file_size_list, PARQUET_FILE_PART_SIZE_MB)
        logger.info(
            f"start merging parquet files... file_name={file_name}, total_file_num={len(file_size_list)}, from {len(file_size_list)} files to {len(file_group_list)} files")
        # step 3 每个分组提交一个ray进行merge 结果输出到 args.merged_path / file_name / {dataset_version}-part-{index}.parquet
        obj_refs = []
        for i, file_group in enumerate(file_group_list):
            output_file = args.merged_path / file_name / f"{dataset_version}-part-{i}.parquet"
            obj_refs.append(merge.remote(output_file, file_group))
        ray.get(obj_refs)
        try:
            # TODO(zhaoyang79) 区分测试和生产
            if args.task_name:
                # -------Auto Register-------- #
                process_dataset(merged_dir)
                tag_values = [
                    value.strip()
                    for value in [getattr(args, "model", None), getattr(args, "purpose", None)]
                    if isinstance(value, str) and value.strip()
                ]
                Client.register_dataset(
                    name=f"RA2_{args.task_name}_{file_name.split('.')[0]}",
                    path=str(merged_dir),
                    data_type="frame",
                    source_commit_id=args.commit_id if args.commit_id else None,
                    tag_values=tag_values or None,
                    produced_by_task_run_id=args.task_run_id,
                )
                logger.info(f"Registered dataset to DolphinDB, path: {merged_dir}")
            else:
                logger.info("Skip registering dataset due to missing task_name.")
        except Exception as e:
            logger.error(f"Failed to register dataset, error: {e}")

    try:
        # -------Pre-process------- #
        logger.info("# -------Pre-process------- #")
        ray_logger.info(f"Dashboard: http://{utils.get_ip()}:{RAY_DASHBOARD_PORT}")
        # Get dataset from remote
        dataset = load_dataset(args)
        # Log task parameters and dataset info to /log/parameter.log
        log_params(dataset, args, logger=logger)
        if is_empty_dataset(dataset):
            logger.warning("Input dataset is empty. Skip RA2 execution and exit normally.")
            return
        # 若通过 dataset_name 加载（commit_id 未直接传入），用 inputOnly 补充上报实际使用的 commit_id
        if args.task_run_id and not args.commit_id and getattr(args, 'dataset_name', None) and dataset.commit_id():
            try:
                _reporter = TaskMetricReporter()
                _reporter._report(
                    {
                        "inputOnly": True,
                        "taskRunId": args.task_run_id,
                        "taskId": str(args.job_build_num),
                        "taskStatus": "RUNNING",
                        "triggerUser": args.user,
                        "inputDatasetCommitIds": [dataset.commit_id()],
                    },
                    trigger_user=args.user,
                )
                logger.info(f"[lineage] input-only reported: task_run_id={args.task_run_id} commit_id={dataset.commit_id()}")
            except Exception as _e:
                logger.warning(f"[lineage] input-only report failed (ignored): {_e}")
        # event tracking
        workflow = create_workflow_job(name=dataset.name(), commit_id=dataset.commit_id())
        register_workflow(workflow)

        # -------Main process------- #
        logger.info("# -------Main process------- #")
        if args.segment_limit_num > 0:
            ds = dataset[:args.segment_limit_num]
            if hasattr(args, "reverse_limit"):
                ds = dataset[-args.segment_limit_num:]
        else:
            ds = dataset
        metrics_actor.set_job_context.remote(
            job_name=args.job_name,
            dataset_name=dataset.name(),
            dataset_commit_id=dataset.commit_id(),
            output_dir=args.output_dir,
            workflow_build_url=args.workflow_build_url,
            total_case_num=len(ds),
        )

        # plan storage path
        args.segment_path = Path(args.output_dir) / "segment"
        args.merged_path = Path(args.output_dir) / "merged"
        segment_list = []
        for idx, case in enumerate(ds):
            case_id = idx
            segment_list.append(build_segment(case, case_id))
        logger.info("Collected %s case paths before task execution.", len(segment_list))
        metrics_actor.job_started.remote()
        do_execute(segment_list)
        failure_report_inputs = ray.get(metrics_actor.export_failure_report_inputs.remote())
        failure_attempts = failure_report_inputs["failure_attempts"]
        failure_case_count = failure_report_inputs["failure_case_count"]

        # Log failed case info to /log/report.log
        log_failure_report(ds, failure_attempts, failure_case_count, logger=logger)

        # -------Merge Parquet------- #
        logger.info("# -------Merge Parquet------- #")
        # TODO(zhaoyang79): 改成探查+自动merge，不再需要用户传入文件名
        for file_name in args.make_dataset:
            do_merge_parquet(file_name, segment_list)

        # Update workflow status
        update_workflow(workflow, ds, failure_case_count)
        metrics_actor.job_finished.remote()
        ray.get(metrics_actor.summary.remote())
    except Exception as exc:
        logger.exception("RA2 job failed: %s", exc)
        metrics_actor.job_failed.remote(str(exc))
        raise
    finally:
        # -------Clear------- #
        logger.info("# -------Clear------- #")
        ray.shutdown()
