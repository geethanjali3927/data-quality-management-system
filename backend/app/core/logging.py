"""Application logging configuration."""

import logging


def configure_logging(log_level: str) -> None:
    """Configure consistent standard-library logging for the application."""
    logging.basicConfig(
        level=getattr(logging, log_level),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
