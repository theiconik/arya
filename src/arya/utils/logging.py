"""
Enhanced logging configuration for the Arya pub-sub system.
Supports structured logging, correlation IDs, and performance monitoring.
"""

import logging
import json
import time
import contextvars
from datetime import datetime
from typing import Optional, Dict, Any
from functools import wraps

# Context variable for correlation ID
correlation_id_var: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
    'correlation_id', default=None
)


class StructuredFormatter(logging.Formatter):
    """Custom formatter for structured JSON logging."""
    
    def format(self, record: logging.LogRecord) -> str:
        """Format log record as structured JSON."""
        log_data = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "function": record.funcName,
            "line": record.lineno,
        }
        
        # Add correlation ID if available
        correlation_id = correlation_id_var.get()
        if correlation_id:
            log_data["correlation_id"] = correlation_id
        
        # Add extra fields from record
        if hasattr(record, 'extra_data'):
            log_data.update(record.extra_data)
        
        # Add exception info if present
        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)
        
        # Add performance metrics if available
        if hasattr(record, 'duration'):
            log_data["duration_ms"] = record.duration
        
        return json.dumps(log_data, ensure_ascii=False)


class CorrelationFilter(logging.Filter):
    """Logging filter to add correlation ID to log records."""
    
    def filter(self, record: logging.LogRecord) -> bool:
        """Add correlation ID to log record if available."""
        correlation_id = correlation_id_var.get()
        if correlation_id:
            record.correlation_id = correlation_id
        return True


class PerformanceLogger:
    """Context manager for measuring and logging performance."""
    
    def __init__(self, logger: logging.Logger, operation: str, **extra_data):
        self.logger = logger
        self.operation = operation
        self.extra_data = extra_data
        self.start_time = None
        
    def __enter__(self):
        self.start_time = time.perf_counter()
        self.logger.debug(f"Started {self.operation}", extra={'extra_data': self.extra_data})
        return self
        
    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.start_time:
            duration = (time.perf_counter() - self.start_time) * 1000  # Convert to milliseconds
            
            if exc_type:
                self.logger.error(
                    f"Failed {self.operation}",
                    extra={
                        'extra_data': {**self.extra_data, 'duration_ms': duration},
                        'duration': duration
                    },
                    exc_info=True
                )
            else:
                self.logger.info(
                    f"Completed {self.operation}",
                    extra={
                        'extra_data': {**self.extra_data, 'duration_ms': duration},
                        'duration': duration
                    }
                )


def setup_logging(
    level: str = "INFO",
    enable_structured: bool = True,
    log_format: Optional[str] = None
) -> None:
    """
    Set up logging configuration for the application.
    
    Args:
        level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        enable_structured: Enable structured JSON logging
        log_format: Custom log format (ignored if structured logging is enabled)
    """
    # Convert string level to logging constant
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    
    # Remove existing handlers
    root_logger = logging.getLogger()
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)
    
    # Create console handler
    console_handler = logging.StreamHandler()
    console_handler.setLevel(numeric_level)
    
    # Set formatter
    if enable_structured:
        formatter = StructuredFormatter()
    else:
        format_string = log_format or '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        formatter = logging.Formatter(format_string)
    
    console_handler.setFormatter(formatter)
    
    # Add correlation filter
    correlation_filter = CorrelationFilter()
    console_handler.addFilter(correlation_filter)
    
    # Configure root logger
    root_logger.setLevel(numeric_level)
    root_logger.addHandler(console_handler)
    
    # Suppress noisy third-party loggers
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("websockets").setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    """
    Get a logger with the specified name.
    
    Args:
        name: Logger name (usually __name__)
        
    Returns:
        Configured logger instance
    """
    return logging.getLogger(name)


def set_correlation_id(correlation_id: str) -> None:
    """Set correlation ID for the current context."""
    correlation_id_var.set(correlation_id)


def get_correlation_id() -> Optional[str]:
    """Get correlation ID from the current context."""
    return correlation_id_var.get()


def log_performance(operation: str, **extra_data):
    """Decorator for logging function performance."""
    def decorator(func):
        @wraps(func)
        async def async_wrapper(*args, **kwargs):
            logger = get_logger(func.__module__)
            with PerformanceLogger(logger, operation, **extra_data):
                return await func(*args, **kwargs)
        
        @wraps(func)
        def sync_wrapper(*args, **kwargs):
            logger = get_logger(func.__module__)
            with PerformanceLogger(logger, operation, **extra_data):
                return func(*args, **kwargs)
        
        # Return appropriate wrapper based on function type
        import asyncio
        if asyncio.iscoroutinefunction(func):
            return async_wrapper
        else:
            return sync_wrapper
    
    return decorator