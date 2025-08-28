"""
Pub-sub specific exception classes.
Handles topic management, subscription, and publishing errors.
"""

from typing import Optional, Dict, Any
from .base import AryaException


class TopicNotFoundException(AryaException):
    """Exception raised when a topic is not found."""
    
    def __init__(self, topic_name: str, **kwargs):
        super().__init__(
            message=f"Topic '{topic_name}' not found",
            error_code="TOPIC_NOT_FOUND",
            details={"topic": topic_name},
            **kwargs
        )


class TopicAlreadyExistsException(AryaException):
    """Exception raised when trying to create an existing topic."""
    
    def __init__(self, topic_name: str, **kwargs):
        super().__init__(
            message=f"Topic '{topic_name}' already exists",
            error_code="TOPIC_ALREADY_EXISTS",
            details={"topic": topic_name},
            **kwargs
        )


class SubscriptionException(AryaException):
    """Exception raised for subscription-related errors."""
    
    def __init__(
        self,
        message: str,
        topic: Optional[str] = None,
        client_id: Optional[str] = None,
        **kwargs
    ):
        details = kwargs.get("details", {})
        if topic:
            details["topic"] = topic
        if client_id:
            details["client_id"] = client_id
        
        super().__init__(
            message=message,
            error_code="SUBSCRIPTION_ERROR",
            details=details,
            **{k: v for k, v in kwargs.items() if k != "details"}
        )


class PublishException(AryaException):
    """Exception raised for publishing-related errors."""
    
    def __init__(
        self,
        message: str,
        topic: Optional[str] = None,
        message_id: Optional[str] = None,
        **kwargs
    ):
        details = kwargs.get("details", {})
        if topic:
            details["topic"] = topic
        if message_id:
            details["message_id"] = message_id
        
        super().__init__(
            message=message,
            error_code="PUBLISH_ERROR",
            details=details,
            **{k: v for k, v in kwargs.items() if k != "details"}
        )


class MessageQueueFullException(AryaException):
    """Exception raised when message queue is full."""
    
    def __init__(self, queue_size: int, client_id: Optional[str] = None, **kwargs):
        details = {"queue_size": queue_size}
        if client_id:
            details["client_id"] = client_id
        
        super().__init__(
            message=f"Message queue is full (size: {queue_size})",
            error_code="QUEUE_FULL",
            details=details,
            **kwargs
        )