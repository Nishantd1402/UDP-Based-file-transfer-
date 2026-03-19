"""
Structured JSON logging with protocol event tracing.
"""

import json
import logging
import sys
import time
from typing import Any, Optional


class JSONFormatter(logging.Formatter):
    """Formats log records as JSON lines for structured logging."""

    def format(self, record: logging.LogRecord) -> str:
        log_entry = {
            "timestamp": self.formatTime(record, self.datefmt),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        # Attach extra fields if present
        for key in ("event", "transport", "peer", "stream_id",
                     "seq_num", "rtt_ms", "cwnd", "bytes_in_flight",
                     "packet_type", "detail"):
            val = getattr(record, key, None)
            if val is not None:
                log_entry[key] = val
        if record.exc_info and record.exc_info[0]:
            log_entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_entry)


def setup_logger(
    name: str = "file_transfer",
    level: str = "INFO",
    debug_mode: bool = False,
    log_file: Optional[str] = None,
) -> logging.Logger:
    """
    Configure and return a structured JSON logger.
    
    Args:
        name: Logger name (typically module name).
        level: Base log level (INFO, DEBUG, WARNING, ERROR).
        debug_mode: If True, enables DEBUG level with verbose packet tracing.
        log_file: Optional path to write logs to a file as well.
    """
    logger = logging.getLogger(name)

    # Prevent adding duplicate handlers on repeated calls
    if logger.handlers:
        return logger

    effective_level = logging.DEBUG if debug_mode else getattr(logging, level.upper(), logging.INFO)
    logger.setLevel(effective_level)

    # Console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(effective_level)
    console_handler.setFormatter(JSONFormatter())
    logger.addHandler(console_handler)

    # Optional file handler
    if log_file:
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(effective_level)
        file_handler.setFormatter(JSONFormatter())
        logger.addHandler(file_handler)

    return logger


class ProtocolLogger:
    """
    High-level helper for logging protocol events with structured fields.
    Uses categories: HANDSHAKE, DATA, ACK, RETRANSMIT, CONGESTION, STREAM, ERROR.
    """

    def __init__(self, logger: logging.Logger, transport: str = "udp"):
        self._log = logger
        self._transport = transport

    def _extra(self, **kwargs) -> dict:
        base = {"transport": self._transport}
        base.update(kwargs)
        return base

    def handshake(self, message: str, **kwargs):
        self._log.info(message, extra=self._extra(event="HANDSHAKE", **kwargs))

    def data(self, message: str, **kwargs):
        self._log.debug(message, extra=self._extra(event="DATA", **kwargs))

    def ack(self, message: str, **kwargs):
        self._log.debug(message, extra=self._extra(event="ACK", **kwargs))

    def retransmit(self, message: str, **kwargs):
        self._log.warning(message, extra=self._extra(event="RETRANSMIT", **kwargs))

    def congestion(self, message: str, **kwargs):
        self._log.info(message, extra=self._extra(event="CONGESTION", **kwargs))

    def stream(self, message: str, **kwargs):
        self._log.debug(message, extra=self._extra(event="STREAM", **kwargs))

    def error(self, message: str, **kwargs):
        self._log.error(message, extra=self._extra(event="ERROR", **kwargs))

    def metric(self, message: str, **kwargs):
        self._log.info(message, extra=self._extra(event="METRIC", **kwargs))
