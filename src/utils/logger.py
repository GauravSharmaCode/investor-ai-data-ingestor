import os
import logging
import structlog
from typing import Optional


def setup_logger(
    log_level: str = "INFO",
    service_name: str = "data-ingestion-service",
    log_file: Optional[str] = None
) -> structlog.BoundLogger:
    """
    Setup structured logging for the data ingestion service.
    
    Args:
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR)
        service_name: Name of the service for log context
        log_file: Optional file path for logging output
    
    Returns:
        Configured structlog logger
    """
    
    # Configure standard library logging
    logging.basicConfig(
        format="%(message)s",
        level=getattr(logging, log_level.upper()),
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(log_file) if log_file else logging.NullHandler()
        ]
    )
    
    # Configure structlog
    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.stdlib.PositionalArgumentsFormatter(),
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.UnicodeDecoder(),
            structlog.processors.JSONRenderer()
        ],
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )
    
    # Create logger with service context
    logger = structlog.get_logger()
    return logger.bind(service=service_name)


def get_logger(name: str = None) -> structlog.BoundLogger:
    """
    Get a logger instance with optional name binding.
    
    Args:
        name: Optional name to bind to the logger
    
    Returns:
        Configured logger instance
    """
    logger = structlog.get_logger()
    if name:
        return logger.bind(component=name)
    return logger