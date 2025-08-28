"""
Data models for the Arya pub-sub system.
Defines Pydantic models for messages, WebSocket requests/responses, and HTTP API models.
Enhanced with better validation and error handling.
"""

from datetime import datetime
from typing import Any, Dict, List, Optional, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, validator


class Message(BaseModel):
    """Core message model for pub-sub system."""
    
    id: UUID = Field(default_factory=uuid4, description="Unique message identifier")
    payload: Any = Field(..., description="Message payload (JSON serializable)")
    timestamp: datetime = Field(default_factory=datetime.utcnow, description="Message creation timestamp")
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat(),
            UUID: lambda v: str(v)
        }


# WebSocket Request Models
class WebSocketRequest(BaseModel):
    """Base WebSocket request model."""
    type: str = Field(..., description="Request type")
    request_id: Optional[str] = Field(None, description="Optional request ID for correlation")


class SubscribeRequest(WebSocketRequest):
    """WebSocket subscribe request."""
    type: Literal["subscribe"] = Field(default="subscribe")
    topic: str = Field(..., description="Topic name to subscribe to")
    client_id: str = Field(..., description="Unique client identifier")
    last_n: Optional[int] = Field(0, ge=0, le=100, description="Number of recent messages to replay")
    
    @validator('topic')
    def validate_topic(cls, v):
        if not v or not v.strip():
            raise ValueError("Topic name cannot be empty")
        return v.strip()


class UnsubscribeRequest(WebSocketRequest):
    """WebSocket unsubscribe request."""
    type: Literal["unsubscribe"] = Field(default="unsubscribe")
    topic: str = Field(..., description="Topic name to unsubscribe from")
    client_id: str = Field(..., description="Unique client identifier")


class PublishRequest(WebSocketRequest):
    """WebSocket publish request."""
    type: Literal["publish"] = Field(default="publish")
    topic: str = Field(..., description="Topic name to publish to")
    message: Any = Field(..., description="Message payload to publish")
    
    @validator('topic')
    def validate_topic(cls, v):
        if not v or not v.strip():
            raise ValueError("Topic name cannot be empty")
        return v.strip()


class PingRequest(WebSocketRequest):
    """WebSocket ping request for heartbeat."""
    type: Literal["ping"] = Field(default="ping")


# WebSocket Response Models
class WebSocketResponse(BaseModel):
    """Base WebSocket response model."""
    type: str = Field(..., description="Response type")
    request_id: Optional[str] = Field(None, description="Correlated request ID")
    ts: datetime = Field(default_factory=datetime.utcnow, description="Response timestamp", alias="ts")
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }
        populate_by_name = True


class AckResponse(WebSocketResponse):
    """Acknowledgment response for successful operations."""
    type: Literal["ack"] = Field(default="ack")
    topic: Optional[str] = Field(None, description="Topic name if applicable")
    status: str = Field(default="ok", description="Operation status")


class EventResponse(WebSocketResponse):
    """Event response for published messages."""
    type: Literal["event"] = Field(default="event")
    topic: str = Field(..., description="Topic name")
    message: Message = Field(..., description="Published message")


class ErrorResponse(WebSocketResponse):
    """Error response for failed operations."""
    type: Literal["error"] = Field(default="error")
    error: Dict[str, str] = Field(..., description="Error details with code and message")
    
    @classmethod
    def create_error(cls, error_code: str, error_message: str, request_id: Optional[str] = None):
        """Create error response with proper structure."""
        return cls(
            error={"code": error_code, "message": error_message},
            request_id=request_id
        )


class PongResponse(WebSocketResponse):
    """Pong response for ping requests."""
    type: Literal["pong"] = Field(default="pong")


class InfoResponse(WebSocketResponse):
    """Info response for system information."""
    type: Literal["info"] = Field(default="info")
    topic: Optional[str] = Field(None, description="Topic name if applicable")
    msg: str = Field(..., description="Information message")


# HTTP API Models
class TopicCreateRequest(BaseModel):
    """HTTP request to create a topic."""
    name: str = Field(..., description="Topic name")
    
    @validator('name')
    def validate_name(cls, v):
        if not v or not v.strip():
            raise ValueError("Topic name cannot be empty")
        if len(v.strip()) > 100:
            raise ValueError("Topic name too long (max 100 characters)")
        return v.strip()


class TopicInfo(BaseModel):
    """Topic information model."""
    name: str = Field(..., description="Topic name")
    subscribers: int = Field(..., description="Number of active subscribers")
    messages: int = Field(..., description="Number of messages in history")


class TopicResponse(BaseModel):
    """HTTP response for topic operations."""
    status: str = Field(..., description="Operation status")
    topic: str = Field(..., description="Topic name")


class TopicsListResponse(BaseModel):
    """HTTP response for listing topics."""
    topics: List[TopicInfo] = Field(..., description="List of topics")


class HealthResponse(BaseModel):
    """HTTP response for health check."""
    uptime_sec: int = Field(..., description="Application uptime in seconds")
    topics: int = Field(..., description="Number of topics")
    subscribers: int = Field(..., description="Total number of subscribers")


class StatsResponse(BaseModel):
    """HTTP response for system statistics."""
    topics: Dict[str, Dict[str, int]] = Field(..., description="Per-topic statistics")


class ErrorResponseHTTP(BaseModel):
    """HTTP error response."""
    error: str = Field(..., description="Error message")


# Error codes for WebSocket responses
class ErrorCodes:
    """Standard error codes for the pub-sub system."""
    BAD_REQUEST = "BAD_REQUEST"
    TOPIC_NOT_FOUND = "TOPIC_NOT_FOUND"
    SLOW_CONSUMER = "SLOW_CONSUMER"
    INTERNAL_ERROR = "INTERNAL_ERROR"
    UNAUTHORIZED = "UNAUTHORIZED"
    RATE_LIMITED = "RATE_LIMITED"