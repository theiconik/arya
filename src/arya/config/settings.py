"""
Configuration settings for the Arya pub-sub system.
Centralized configuration management with environment variable support.
"""

import os
from typing import Optional
from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings with environment variable support."""
    
    # Server Configuration
    host: str = Field(default="0.0.0.0", env="ARYA_HOST")
    port: int = Field(default=8000, env="ARYA_PORT")
    reload: bool = Field(default=False, env="ARYA_RELOAD")
    
    # Application Configuration
    app_name: str = Field(default="Arya Pub-Sub System", env="ARYA_APP_NAME")
    app_version: str = Field(default="1.0.0", env="ARYA_APP_VERSION")
    app_description: str = Field(
        default="A high-performance WebSocket-based pub-sub system with REST API",
        env="ARYA_APP_DESCRIPTION"
    )
    
    # Logging Configuration
    log_level: str = Field(default="INFO", env="LOG_LEVEL")
    log_format: str = Field(
        default="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        env="ARYA_LOG_FORMAT"
    )
    enable_structured_logging: bool = Field(default=True, env="ARYA_STRUCTURED_LOGGING")
    
    # Topic Configuration
    default_topic_max_history: int = Field(default=100, env="ARYA_TOPIC_MAX_HISTORY")
    max_topics: int = Field(default=1000, env="ARYA_MAX_TOPICS")
    max_topic_name_length: int = Field(default=100, env="ARYA_MAX_TOPIC_NAME_LENGTH")
    
    # WebSocket Configuration
    ws_message_queue_size: int = Field(default=100, env="ARYA_WS_QUEUE_SIZE")
    ws_heartbeat_interval: int = Field(default=30, env="ARYA_WS_HEARTBEAT_INTERVAL")
    ws_connection_timeout: int = Field(default=60, env="ARYA_WS_CONNECTION_TIMEOUT")
    max_concurrent_connections: int = Field(default=1000, env="ARYA_MAX_CONNECTIONS")
    
    # Performance Configuration
    enable_message_batching: bool = Field(default=True, env="ARYA_MESSAGE_BATCHING")
    batch_size: int = Field(default=10, env="ARYA_BATCH_SIZE")
    batch_timeout: float = Field(default=0.1, env="ARYA_BATCH_TIMEOUT")
    
    # Security Configuration
    enable_cors: bool = Field(default=True, env="ARYA_ENABLE_CORS")
    cors_origins: str = Field(default="*", env="ARYA_CORS_ORIGINS")
    max_message_size: int = Field(default=1024 * 1024, env="ARYA_MAX_MESSAGE_SIZE")  # 1MB
    
    # Monitoring Configuration
    enable_metrics: bool = Field(default=True, env="ARYA_ENABLE_METRICS")
    metrics_path: str = Field(default="/metrics", env="ARYA_METRICS_PATH")
    
    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = False


@lru_cache()
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()


# Environment detection utilities
def is_development() -> bool:
    """Check if running in development mode."""
    return os.getenv("ARYA_ENV", "development").lower() == "development"


def is_production() -> bool:
    """Check if running in production mode."""
    return os.getenv("ARYA_ENV", "development").lower() == "production"


def is_testing() -> bool:
    """Check if running in testing mode."""
    return os.getenv("ARYA_ENV", "development").lower() == "testing"