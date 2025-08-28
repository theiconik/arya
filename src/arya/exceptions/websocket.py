"""
WebSocket specific exception classes.
Handles WebSocket connection and communication errors.
"""

from typing import Optional, Dict, Any
from .base import AryaException


class WebSocketConnectionError(AryaException):
    """Exception raised for WebSocket connection errors."""
    
    def __init__(
        self,
        message: str,
        connection_id: Optional[str] = None,
        client_address: Optional[str] = None,
        **kwargs
    ):
        details = kwargs.get("details", {})
        if connection_id:
            details["connection_id"] = connection_id
        if client_address:
            details["client_address"] = client_address
        
        super().__init__(
            message=message,
            error_code="WEBSOCKET_CONNECTION_ERROR",
            details=details,
            **{k: v for k, v in kwargs.items() if k != "details"}
        )


class WebSocketMessageError(AryaException):
    """Exception raised for WebSocket message handling errors."""
    
    def __init__(
        self,
        message: str,
        connection_id: Optional[str] = None,
        message_type: Optional[str] = None,
        request_id: Optional[str] = None,
        **kwargs
    ):
        details = kwargs.get("details", {})
        if connection_id:
            details["connection_id"] = connection_id
        if message_type:
            details["message_type"] = message_type
        if request_id:
            details["request_id"] = request_id
        
        super().__init__(
            message=message,
            error_code="WEBSOCKET_MESSAGE_ERROR",
            details=details,
            **{k: v for k, v in kwargs.items() if k != "details"}
        )


class ClientDisconnectedError(AryaException):
    """Exception raised when client is unexpectedly disconnected."""
    
    def __init__(
        self,
        message: str = "Client disconnected unexpectedly",
        connection_id: Optional[str] = None,
        client_id: Optional[str] = None,
        **kwargs
    ):
        details = kwargs.get("details", {})
        if connection_id:
            details["connection_id"] = connection_id
        if client_id:
            details["client_id"] = client_id
        
        super().__init__(
            message=message,
            error_code="CLIENT_DISCONNECTED",
            details=details,
            **{k: v for k, v in kwargs.items() if k != "details"}
        )


class SlowConsumerError(AryaException):
    """Exception raised when a consumer is too slow."""
    
    def __init__(
        self,
        message: str = "Consumer is too slow, disconnecting",
        connection_id: Optional[str] = None,
        client_id: Optional[str] = None,
        queue_size: Optional[int] = None,
        **kwargs
    ):
        details = kwargs.get("details", {})
        if connection_id:
            details["connection_id"] = connection_id
        if client_id:
            details["client_id"] = client_id
        if queue_size is not None:
            details["queue_size"] = queue_size
        
        super().__init__(
            message=message,
            error_code="SLOW_CONSUMER",
            details=details,
            **{k: v for k, v in kwargs.items() if k != "details"}
        )