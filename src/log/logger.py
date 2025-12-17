import json
import logging
import logging.handlers
import os
import sys
from collections import deque
from datetime import datetime
from pathlib import Path
from threading import Lock, Semaphore
from typing import Any, TypedDict

import orjson

import structlog
from platformdirs import user_cache_dir
from typing_extensions import NotRequired


DEV_MODE = os.getenv("DEV_MODE", "FALSE").upper() == "TRUE"

VALID_LOG_LEVELS = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]

# Map log level names to integers
LOG_LEVEL_MAP = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
    "CRITICAL": logging.CRITICAL,
}


class SizedLogBuffer:
    """A buffer for storing log messages for the log retrieval API."""

    DEFAULT_MAX_SIZE = 1000

    def __init__(
        self,
        max_readers: int = 20,  # max number of concurrent readers
    ):
        """Initialize the buffer."""

        env_buffer_size = os.getenv("LOG_RETRIEVER_BUFFER_SIZE", None)
        size = self.DEFAULT_MAX_SIZE

        if env_buffer_size is not None:
            env_buffer_size = env_buffer_size.strip()
            if env_buffer_size.isdigit():
                env_buffer_size = int(env_buffer_size)
                if env_buffer_size > 0:
                    size = env_buffer_size

        self._max = size
        self.buffer: deque = deque(maxlen=self._max)
        self._max_readers = max_readers
        self._wlock = Lock()
        self._rsemaphore = Semaphore(max_readers)

    @property
    def max(self) -> int:
        """Get the maximum buffer size."""
        return self._max

    @max.setter
    def max(self, value: int) -> None:
        """Set the maximum buffer size (recreates deque if changed)."""
        if value != self._max:
            # the value should be positive integer or zero (disabled)
            if value <= 0:
                value = self.DEFAULT_MAX_SIZE
            with self._wlock:
                old_data = list(self.buffer)
                self.buffer = deque(old_data[-value:], maxlen=value)
                self._max = value

    def enabled(self) -> bool:
        """Check if the buffer is enabled."""
        return self.max > 0

    def max_size(self) -> int:
        """Get the maximum buffer size."""
        return self.max

    def get_write_lock(self) -> Lock:
        """Get the write lock."""
        return self._wlock

    def write(self, message: str) -> None:
        """Write a message to the buffer."""
        # Parse the JSON log message
        record = json.loads(message)

        # try to get the event field, if not present, fallback to msg or text or empty string
        log_entry = record.get("event", record.get("msg", record.get("text", "")))
        timestamp = record.get("timestamp", 0)

        # Convert timestamp to milliseconds
        if isinstance(timestamp, str):
            # Parse ISO format timestamp
            dt = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            epoch = int(dt.timestamp() * 1000)
        else:
            epoch = int(timestamp * 1000)

        # Write to buffer with lock protection
        with self._wlock:
            self.buffer.append((epoch, log_entry))

    def __len__(self) -> int:
        """Get the current size of the buffer."""
        return len(self.buffer)

    def get_after_timestamp(self, timestamp: int, lines: int = 5) -> dict[int, str]:
        """Get log entries after a timestamp."""
        rc = {}

        if lines == 0:
            return rc

        self._rsemaphore.acquire()
        try:
            with self._wlock:
                for ts, log in self.buffer:
                    if lines == 0:
                        break

                    if ts >= timestamp and lines > 0:
                        rc[ts] = log
                        lines -= 1
        finally:
            self._rsemaphore.release()

        return rc

    def get_before_timestamp(self, timestamp: int, lines: int = 5) -> dict[int, str]:
        """Get log entries before a timestamp."""
        self._rsemaphore.acquire()
        try:
            with self._wlock:
                as_list = list(self.buffer)
            max_index = -1
            for i, (ts, _) in enumerate(as_list):
                if ts >= timestamp:
                    max_index = i
                    break
            if max_index == -1:
                return dict(as_list[-lines:])
            rc = {}
            start_from = max(max_index - lines, 0)
            for i, (ts, msg) in enumerate(as_list):
                if start_from <= i < max_index:
                    rc[ts] = msg
            return rc
        finally:
            self._rsemaphore.release()

    def get_last_n(self, last_idx: int) -> dict[int, str]:
        rc = {}

        self._rsemaphore.acquire()
        try:
            with self._wlock:
                as_list = list(self.buffer)
                return dict(as_list[-last_idx:])
        finally:
            self._rsemaphore.release()

        return rc


# log buffer for capturing log messages
log_buffer = SizedLogBuffer()


def add_serialized(
    _logger: Any, _method_name: str, event_dict: dict[str, Any]
) -> dict[str, Any]:
    """Add serialized version of the log entry."""

    # Only add serialized if the buffer is enabled
    if log_buffer.enabled():
        # Create a subset with only the fields we want in the buffer
        subset = {
            "timestamp": event_dict.get("timestamp", 0),
            "event": event_dict.get("event", ""),  # "event" is the log message
            "level": _method_name.upper(),  # DEBUG, INFO, ERROR, etc.
            "module": event_dict.get("module", ""),
        }

        # Serialize to JSON bytes using orjson (faster than json.dumps)
        event_dict["serialized"] = orjson.dumps(subset)

    return event_dict


def remove_exception_in_production(
    _logger: Any, _method_name: str, event_dict: dict[str, Any]
) -> dict[str, Any]:
    """Remove exception details in production."""

    if DEV_MODE is False:
        event_dict.pop("exception", None)  # The exception message
        event_dict.pop("exc_info", None)  # The full traceback

    return event_dict


def buffer_writer(
    _logger: Any, _method_name: str, event_dict: dict[str, Any]
) -> dict[str, Any]:
    """Write to log buffer if enabled."""

    if log_buffer.enabled() and "serialized" in event_dict:
        # Use the already-serialized version prepared by add_serialized()
        # This avoids duplicate serialization and ensures consistency
        serialized_bytes = event_dict["serialized"]
        log_buffer.write(serialized_bytes.decode("utf-8"))
    return event_dict


class LogConfig(TypedDict):
    """Configuration for logging."""

    log_level: NotRequired[str]
    log_file: NotRequired[Path]
    disable: NotRequired[bool]
    log_env: NotRequired[str]
    log_format: NotRequired[str]


def configure(
    *,
    log_level: str | None = None,
    log_file: Path | None = None,
    disable: bool | None = False,
    log_env: str | None = None,
    log_format: str | None = None,
    log_rotation: str | None = None,
    cache: bool | None = None,
    output_file=None,
) -> None:
    """Configure the logger.

    Args:
        log_level: Log level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        log_file: Path to log file (optional)
        disable: If True, disable all logging
        log_env: Environment mode (container, container_json, container_csv)
        log_format: Custom log format
        log_rotation: File rotation setting (e.g., "100 MB", "1 day")
        cache: Whether to cache logger on first use
        output_file: Custom output file handle (default: sys.stdout)
    """

    env_log_level = os.getenv("LOG_LEVEL", "").upper()
    final_log_level = None

    # Priority: parameter > env var > smart default
    if log_level is not None and log_level.upper() in VALID_LOG_LEVELS:
        final_log_level = log_level.upper()

    if final_log_level is None and env_log_level in VALID_LOG_LEVELS:
        final_log_level = env_log_level

    if final_log_level is None:
        final_log_level = "DEBUG" if DEV_MODE else "ERROR"

    requested_min_level = LOG_LEVEL_MAP.get(final_log_level.upper(), logging.ERROR)

    # Get current structlog configuration to check existing min_level
    structlog_config = structlog.get_config() if structlog.is_configured() else {}
    wrapper_class = structlog_config.get("wrapper_class")
    current_min_level = getattr(wrapper_class, "min_level", None)

    # Check if the current min level matches the requested min level
    if current_min_level == requested_min_level:
        # No change needed
        return

    if log_file is None:
        env_log_file = os.getenv("LOG_FILE", "")
        log_file = Path(env_log_file) if env_log_file else None

    if log_env is None:
        log_env = os.getenv("LOG_ENV", "")

    if log_format is None:
        log_format = os.getenv("LOG_FORMAT")

    # Configure processors based on environment
    processors = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
    ]

    if DEV_MODE:
        processors.append(
            structlog.processors.CallsiteParameterAdder(
                parameters=[
                    structlog.processors.CallsiteParameter.FILENAME,
                    structlog.processors.CallsiteParameter.FUNC_NAME,
                    structlog.processors.CallsiteParameter.LINENO,
                ]
            )
        )

    processors.extend(
        [
            add_serialized,
            remove_exception_in_production,
            buffer_writer,
        ]
    )

    # Configure output based on environment
    if log_env.lower() == "container" or log_env.lower() == "container_json":
        processors.append(structlog.processors.JSONRenderer())
    elif log_env.lower() == "container_csv":
        # Include callsite fields in key order when DEV_MODE is enabled
        key_order = ["timestamp", "level", "event"]
        if DEV_MODE:
            key_order += ["filename", "func_name", "lineno"]

        processors.append(
            structlog.processors.KeyValueRenderer(
                key_order=key_order, drop_missing=True
            )
        )
    else:
        # Use rich console for pretty printing based on environment variable
        log_stdout_pretty = os.getenv("PRETTY_LOGS", "true").lower() == "true"
        if log_stdout_pretty:
            # If custom format is provided, use KeyValueRenderer with custom format
            if log_format:
                processors.append(structlog.processors.KeyValueRenderer())
            else:
                processors.append(structlog.dev.ConsoleRenderer(colors=True))
        else:
            processors.append(structlog.processors.JSONRenderer())

    wrapper_class = structlog.make_filtering_bound_logger(requested_min_level)
    wrapper_class.min_level = requested_min_level

    # Configure structlog
    # Default to stdout for backward compatibility, unless output_file is specified
    log_output_file = output_file if output_file is not None else sys.stdout

    structlog.configure(
        processors=processors,
        wrapper_class=wrapper_class,
        context_class=dict,
        logger_factory=(
            structlog.PrintLoggerFactory(file=log_output_file)
            if not log_file
            else structlog.stdlib.LoggerFactory()
        ),
        cache_logger_on_first_use=cache if cache is not None else True,
    )

    # Set up file logging if needed
    if log_file:
        if not log_file.parent.exists():
            cache_dir = Path(user_cache_dir("logs"))
            log_file = cache_dir / "logs.log"

        # Parse rotation settings
        if log_rotation:
            # Handle rotation like "1 day", "100 MB", etc.
            max_bytes = 10 * 1024 * 1024  # Default 10MB
            if "MB" in log_rotation.upper():
                try:
                    # Look for pattern like "100 MB" (with space)
                    parts = log_rotation.split()
                    expected_parts = 2
                    if len(parts) >= expected_parts and parts[1].upper() == "MB":
                        mb = int(parts[0])
                        if mb > 0:  # Only use valid positive values
                            max_bytes = mb * 1024 * 1024
                except (ValueError, IndexError):
                    pass
        else:
            max_bytes = 10 * 1024 * 1024  # Default 10MB

        # Since structlog doesn't have built-in rotation, we'll use stdlib logging for file output
        file_handler = logging.handlers.RotatingFileHandler(
            log_file,
            maxBytes=max_bytes,
            backupCount=5,
        )
        file_handler.setFormatter(logging.Formatter("%(message)s"))

        # Add file handler to root logger
        logging.root.addHandler(file_handler)
        logging.root.setLevel(requested_min_level)

    # Set up interceptor for uvicorn
    setup_uvicorn_logger()
    setup_gunicorn_logger()

    # Create the global logger instance
    global logger
    logger = structlog.get_logger()

    if disable:
        # In structlog, we can set a very high filter level to effectively disable logging
        structlog.configure(
            wrapper_class=structlog.make_filtering_bound_logger(logging.CRITICAL),
        )

    logger.debug("Logger set up with log level: %s", log_level)


def setup_uvicorn_logger() -> None:
    """Redirect uvicorn logs through structlog."""
    loggers = (
        logging.getLogger(name)
        for name in logging.root.manager.loggerDict
        if name.startswith("uvicorn.")
    )
    for uvicorn_logger in loggers:
        uvicorn_logger.handlers = []
        uvicorn_logger.propagate = True


def setup_gunicorn_logger() -> None:
    """Redirect gunicorn logs through structlog."""
    logging.getLogger("gunicorn.error").handlers = []
    logging.getLogger("gunicorn.error").propagate = True
    logging.getLogger("gunicorn.access").handlers = []
    logging.getLogger("gunicorn.access").propagate = True


class InterceptHandler(logging.Handler):
    """Intercept standard logging messages and route them to structlog."""

    def emit(self, record: logging.LogRecord) -> None:
        """Emit a log record by passing it to structlog."""
        # Get corresponding structlog logger
        logger_name = record.name
        structlog_logger = structlog.get_logger(logger_name)

        # Map log levels
        level = record.levelno
        if level >= logging.CRITICAL:
            structlog_logger.critical(record.getMessage())
        elif level >= logging.ERROR:
            structlog_logger.error(record.getMessage())
        elif level >= logging.WARNING:
            structlog_logger.warning(record.getMessage())
        elif level >= logging.INFO:
            structlog_logger.info(record.getMessage())
        else:
            structlog_logger.debug(record.getMessage())


logger: structlog.BoundLogger = structlog.get_logger()
configure(log_level="CRITICAL", cache=False)
