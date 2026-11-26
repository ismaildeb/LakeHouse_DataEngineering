"""
src/utils/logger.py
-------------------
Centralised logging factory for the entire pipeline.

Why a factory?
  Every module calls get_logger(__name__) and gets a logger named after the
  module (e.g. "src.bronze.ingest").  All loggers share the same format and
  are configured once here, so changing the format or level in one place
  affects the whole pipeline.

Log format: timestamp | level | logger-name | message
"""

import logging
import sys


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """
    Return a configured logger for the given module name.

    Parameters
    ----------
    name  : str   – typically pass __name__ from the calling module
    level : int   – default INFO; use logging.DEBUG for verbose output

    Returns
    -------
    logging.Logger
    """
    logger = logging.getLogger(name)

    # Avoid adding duplicate handlers when the function is called multiple times
    if logger.handlers:
        return logger

    logger.setLevel(level)

    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(level)

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)

    # Prevent log messages from propagating to the root logger (avoids duplicates
    # when Airflow's own root logger is also configured)
    logger.propagate = False

    return logger
