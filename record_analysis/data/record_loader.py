import asyncio
import logging
import multiprocessing
import os
import queue
import sys
import time
from typing import Type, Iterator, Generic, TypeVar, AsyncIterator, Tuple, Optional, Callable

from google.protobuf.message import DecodeError
from google.protobuf.message import Message

from recordstore.client import async_merge_sorted_readers, async_read_msgs
from recordstore.common.errors import DataCorruptionError, DataListOpsLimitException
from recordstore.utils import get_record_tokens

from record_analysis import RA2_CLIENT_ID
from record_analysis.data.entity import Segment
from record_analysis import exceptions
from record_analysis.app_logger import get_logger

T = TypeVar('T')
EOF_FLAG = "__EOF__"
DEFAULT_QUEUE_SIZE = 100  # consider compute rate and memory usage
PROGRESS_INTERVAL_DIVIDER = 6  # divide time span into 6 parts for progress tracking
LOWER_BOUND_SECONDS = 20
UPPER_BOUND_SECONDS = 360
QUEUE_GET_TIMEOUT = 60
PROCESS_JOIN_TIMEOUT = 10


class Watchdog:
    def __init__(self):
        self.parent_pid = os.getppid()
        self.parent_alive = True

    def is_alive(self):
        if self.parent_alive:
            self.parent_alive = os.getppid() == self.parent_pid
        return self.parent_alive


class RecordLoader(Generic[T]):

    def __init__(
        self,
        segment: Segment,
        message_class: Type[Message],
        queue_size: int = DEFAULT_QUEUE_SIZE,
        timeout: int = QUEUE_GET_TIMEOUT,
        process_timeout: int = PROCESS_JOIN_TIMEOUT,
        client_id: str = RA2_CLIENT_ID,
        logger: logging.Logger = None,
        ordered: bool = True,
    ):
        self.process_timeout = process_timeout
        self.timeout = timeout
        self.segment = segment
        self.msg_queue: multiprocessing.Queue = None
        self.message_class = message_class
        self.queue_size = queue_size
        self.logger = logger if logger else get_logger(__name__)
        self.client_id = client_id
        self.ordered = ordered

    async def _async_read_msgs(
        self,
        token: str,
        app_key: str
    ) -> AsyncIterator[Tuple[bytes, str]]:
        start_time = time.time()
        download_duration = 0
        download_bytes_mb = 0

        async for msg_bytes, info in async_read_msgs(token, app_key):
            download_duration += time.time() - start_time
            yield msg_bytes, info
            start_time = time.time()
            download_bytes_mb += len(msg_bytes)

        download_bytes_mb /= 1024 * 1024
        download_bandwidth = (
            download_bytes_mb / download_duration
        ) if download_duration else 0

        self.logger.info(
            f"Download worker done, total_size: {download_bytes_mb:.2f} MB, "
            f"download time: {download_duration:.2f} s, bandwidth: {download_bandwidth:.2f} MB/s. "
        )

    async def _async_merge_sorted_readers(self, *readers):
        self.logger.info(
            f"Download worker len(readers) = {len(readers)}"
        )

        start_time = time.time()
        download_duration = 0
        download_bytes_mb = 0

        async for msg_bytes, info in async_merge_sorted_readers(*readers):
            download_duration += time.time() - start_time
            yield msg_bytes, info
            start_time = time.time()
            download_bytes_mb += len(msg_bytes)

        download_bytes_mb /= 1024 * 1024
        download_bandwidth = (
            download_bytes_mb / download_duration
        ) if download_duration else 0

        self.logger.info(
            f"Download worker done, total_size: {download_bytes_mb:.2f} MB, "
            f"download time: {download_duration:.2f} s, bandwidth: {download_bandwidth:.2f} MB/s. "
        )

    def parse_msg(
        self,
        watchdog: Watchdog,
        msg_bytes: bytes,
        info: str
    ):
        if not watchdog.is_alive():
            raise exceptions.ParentProcessTerminatedError

        try:
            msg = self.message_class()
            msg_length = len(msg_bytes)
            msg.ParseFromString(msg_bytes)

        except DecodeError as e:
            self.logger.error(
                f"Decode error, reader info: {info}"
            )
            raise

        except Exception as e:
            self.logger.error(
                f"Unexpected error, reader info: {info}"
            )
            raise

        self.msg_queue.put((msg, msg_length))

        with self.produced_count.get_lock():
            self.produced_count.value += 1

    async def _async_read_unordered(
        self,
        tokens,
        watchdog: Watchdog
    ) -> None:
        """Consume all module streams concurrently without merge-sorting.

        Each token spawns an independent async task; messages are parsed and
        enqueued as soon as they arrive from any stream. This maximises I/O
        concurrency and avoids the heap-merge overhead when cross-module
        ordering is not required.
        """
        self.logger.info(
            f"Unordered download: {len(tokens)} concurrent readers"
        )

        start_time = time.time()
        loop = asyncio.get_event_loop()

        async def _consume_one(token: str) -> int:
            nbytes = 0

            async for msg_bytes, info in async_read_msgs(
                token,
                self.client_id
            ):
                # parse_msg contains a blocking queue.put(); offload to thread
                # pool so it doesn't freeze the event loop when the queue is full.
                await loop.run_in_executor(
                    None,
                    self.parse_msg,
                    watchdog,
                    msg_bytes,
                    info
                )

                nbytes += len(msg_bytes)

            return nbytes

        results = await asyncio.gather(
            *[_consume_one(t) for t in tokens],
            return_exceptions=True,
        )

        # Log per-module errors, aggregate stats from successful ones
        total_bytes = 0

        for i, result in enumerate(results):
            if isinstance(result, Exception):
                self.logger.error(
                    f"Unordered reader {i} failed: {result}"
                )
                raise result

            total_bytes += result

        elapsed = time.time() - start_time
        total_mb = total_bytes / (1024 * 1024)
        bw = total_mb / elapsed if elapsed else 0

        self.logger.info(
            f"Unordered download done, total_size: {total_mb:.2f} MB, "
            f"elapsed: {elapsed:.2f} s, bandwidth: {bw:.2f} MB/s"
        )

    async def _async_read(self) -> None:
        tokens = get_record_tokens(self.segment)
        watchdog = Watchdog()

        # single reader
        if len(tokens) == 1:
            async for msg_bytes, info in self._async_read_msgs(
                tokens[0],
                self.client_id
            ):
                self.parse_msg(
                    watchdog,
                    msg_bytes,
                    info
                )

        elif not self.ordered:
            await self._async_read_unordered(
                tokens,
                watchdog
            )

        # read and merge msg
        else:
            readers = [
                async_read_msgs(token, self.client_id)
                for token in tokens
            ]

            async for msg_bytes, info in self._async_merge_sorted_readers(
                *readers
            ):
                self.parse_msg(
                    watchdog,
                    msg_bytes,
                    info
                )

    def _download_worker(self) -> None:
        try:
            self.logger.info(
                f"Downloading worker start"
            )

            loop = asyncio.new_event_loop()  # Isolation of Event Loops
            asyncio.set_event_loop(loop)

            loop.run_until_complete(
                self._async_read()
            )

        except exceptions.ParentProcessTerminatedError as e:
            self.logger.error(
                f"Download worker catch system error: {e}"
            )
            sys.exit(-1)

        except Exception as e:
            self.logger.error(
                f"Download worker error: {e}"
            )
            self.msg_queue.put(e)

        else:
            self.msg_queue.put(EOF_FLAG)

        finally:
            self.msg_queue.close()

    def __iter__(self) -> Iterator[T]:
        self.msg_queue = multiprocessing.Queue(
            maxsize=self.queue_size
        )

        self.msg_queue.cancel_join_thread()

        self.produced_count = multiprocessing.Value(
            'i',
            0
        )

        process = multiprocessing.Process(
            target=self._download_worker
        )

        process.daemon = True
        process.start()

        try:
            # initial tracking variable
            # bandwidth tracking
            total_size = 0
            start_time = time.time()

            # progress tracking
            time_span = (
                self.segment.end_time -
                self.segment.start_time
            )  # in seconds

            progress_interval = min(
                max(
                    time_span / PROGRESS_INTERVAL_DIVIDER,
                    LOWER_BOUND_SECONDS
                ),
                UPPER_BOUND_SECONDS
            )

            last_progress_time = 0  # in seconds
            consumed_count = 0

            while True:
                msg = self.msg_queue.get(
                    timeout=self.timeout
                )

                if msg == EOF_FLAG:
                    break

                elif isinstance(msg, Exception):
                    raise msg

                msg, size = msg

                # count size and consumed messages
                total_size += size
                consumed_count += 1

                # print progress based on wall clock time
                current_wall_time = time.time() - start_time

                if (
                    current_wall_time - last_progress_time
                    >= progress_interval
                ):
                    # Calculate business progress based on message timestamp
                    header_time = msg.header.timestamp / 1e9  # convert from ns to seconds

                    progress = (
                        (header_time - self.segment.start_time)
                        / time_span
                        * 100
                    )

                    progress = min(
                        progress,
                        100.0
                    )  # Cap at 100%

                    # Estimate current queue size
                    estimated_queue_size = max(
                        0,
                        self.produced_count.value - consumed_count
                    )

                    queue_ratio = (
                        estimated_queue_size / self.queue_size
                        if self.queue_size > 0
                        else 0
                    )

                    self.logger.info(
                        f"Progress: {progress:.1f}%, "
                        f"(rec header time: {header_time - self.segment.start_time:.1f}s / {time_span:.1f}s), "
                        f"Elapsed time: {current_wall_time:.1f}s, "
                        f"Queue: {estimated_queue_size}/{self.queue_size} ({queue_ratio:.1%}), "
                    )

                    last_progress_time = current_wall_time

                yield msg

        except (queue.Empty, ConnectionError) as e:  # timeout
            self.logger.error(
                f"RecordLoader timeout: {e}, segment: {self.segment}"
            )
            raise exceptions.NetworkError

        except (DecodeError, DataCorruptionError) as e:
            self.logger.error(
                f"RecordLoader exception: {e}"
            )
            raise exceptions.DataCorruptionError

        except DataListOpsLimitException as e:
            self.logger.error(
                f"RecordLoader service rejected request: {e}"
            )
            raise exceptions.ServiceRejectedError from e

        except Exception as e:
            self.logger.error(
                "Unexpected error:",
                exc_info=e
            )
            raise exceptions.NonRetryableError from e

        else:
            total_size_mb = total_size / (1024 ** 2)
            elapsed_time = time.time() - start_time
            bandwidth = total_size_mb / elapsed_time

            self.logger.info(
                f"RecordLoader touch the end, total_size: {total_size_mb:.2f} MB, "
                f"elapsed time: {elapsed_time:.2f} s, bandwidth: {bandwidth:.2f} MB/s, "
                f"segment: {self.segment}"
            )

        finally:
            if process.is_alive():
                self.logger.info(
                    "Terminate download process"
                )
                process.terminate()  # daemon process

            self.logger.info(
                f"Waiting download process(join) for {self.process_timeout} seconds"
            )

            process.join(
                timeout=self.process_timeout
            )

            self.logger.info(
                f"Close queue"
            )

            self.msg_queue.close()

            self.logger.info(
                f"Download process exit"
            )