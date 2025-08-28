"""
Unit tests for Pydantic models in the Arya pub-sub system.
"""

import pytest
from datetime import datetime
from uuid import UUID
from pydantic import ValidationError

from arya.core.models import (
    Message, SubscribeRequest, UnsubscribeRequest, PublishRequest, PingRequest,
    AckResponse, EventResponse, ErrorResponse, PongResponse, InfoResponse,
    TopicCreateRequest, TopicInfo, HealthResponse, StatsResponse
)


class TestMessage:
    """Test Message model validation and serialization."""
    
    def test_message_creation_with_defaults(self):
        """Test message creation with auto-generated fields."""
        payload = {"order_id": 123, "amount": 99.99}
        message = Message(payload=payload)
        
        assert isinstance(message.id, UUID)
        assert message.payload == payload
        assert isinstance(message.timestamp, datetime)
    
    def test_message_creation_with_explicit_values(self):
        """Test message creation with explicit field values."""
        message_id = UUID('12345678-1234-5678-1234-567812345678')
        timestamp = datetime(2024, 1, 1, 12, 0, 0)
        payload = {"test": "data"}
        
        message = Message(id=message_id, payload=payload, timestamp=timestamp)
        
        assert message.id == message_id
        assert message.payload == payload
        assert message.timestamp == timestamp
    
    def test_message_json_serialization(self):
        """Test message JSON serialization."""
        message = Message(payload={"test": "data"})
        json_data = message.model_dump_json()
        
        assert "id" in json_data
        assert "payload" in json_data
        assert "timestamp" in json_data
        assert '"test":"data"' in json_data


class TestWebSocketRequests:
    """Test WebSocket request models."""
    
    def test_subscribe_request_valid(self):
        """Test valid subscribe request."""
        request = SubscribeRequest(
            topic="orders",
            client_id="client-123",
            last_n=5,
            request_id="req-1"
        )
        
        assert request.type == "subscribe"
        assert request.topic == "orders"
        assert request.client_id == "client-123"
        assert request.last_n == 5
        assert request.request_id == "req-1"
    
    def test_subscribe_request_defaults(self):
        """Test subscribe request with default values."""
        request = SubscribeRequest(
            topic="orders",
            client_id="client-123"
        )
        
        assert request.type == "subscribe"
        assert request.last_n == 0
        assert request.request_id is None
    
    def test_subscribe_request_invalid_topic(self):
        """Test subscribe request with invalid topic."""
        with pytest.raises(ValidationError):
            SubscribeRequest(topic="", client_id="client-123")
        
        with pytest.raises(ValidationError):
            SubscribeRequest(topic="   ", client_id="client-123")
    
    def test_subscribe_request_invalid_last_n(self):
        """Test subscribe request with invalid last_n values."""
        with pytest.raises(ValidationError):
            SubscribeRequest(topic="orders", client_id="client-123", last_n=-1)
        
        with pytest.raises(ValidationError):
            SubscribeRequest(topic="orders", client_id="client-123", last_n=101)
    
    def test_unsubscribe_request_valid(self):
        """Test valid unsubscribe request."""
        request = UnsubscribeRequest(
            topic="orders",
            client_id="client-123",
            request_id="req-2"
        )
        
        assert request.type == "unsubscribe"
        assert request.topic == "orders"
        assert request.client_id == "client-123"
    
    def test_publish_request_valid(self):
        """Test valid publish request."""
        request = PublishRequest(
            topic="orders",
            message={"order_id": 123},
            request_id="req-3"
        )
        
        assert request.type == "publish"
        assert request.topic == "orders"
        assert request.message == {"order_id": 123}
    
    def test_publish_request_invalid_topic(self):
        """Test publish request with invalid topic."""
        with pytest.raises(ValidationError):
            PublishRequest(topic="", message={"test": "data"})
    
    def test_ping_request_valid(self):
        """Test valid ping request."""
        request = PingRequest(request_id="req-4")
        
        assert request.type == "ping"
        assert request.request_id == "req-4"


class TestWebSocketResponses:
    """Test WebSocket response models."""
    
    def test_ack_response(self):
        """Test acknowledgment response."""
        response = AckResponse(
            topic="orders",
            status="ok",
            request_id="req-1"
        )
        
        assert response.type == "ack"
        assert response.topic == "orders"
        assert response.status == "ok"
        assert response.request_id == "req-1"
        assert isinstance(response.ts, datetime)
    
    def test_event_response(self):
        """Test event response."""
        message = Message(payload={"test": "data"})
        response = EventResponse(
            topic="orders",
            message=message,
            request_id="req-2"
        )
        
        assert response.type == "event"
        assert response.topic == "orders"
        assert response.message == message
    
    def test_error_response(self):
        """Test error response."""
        response = ErrorResponse.create_error(
            error_code="BAD_REQUEST",
            error_message="Invalid input",
            request_id="req-3"
        )
        
        assert response.type == "error"
        assert response.error["code"] == "BAD_REQUEST"
        assert response.error["message"] == "Invalid input"
    
    def test_pong_response(self):
        """Test pong response."""
        response = PongResponse(request_id="req-4")
        
        assert response.type == "pong"
        assert response.request_id == "req-4"
    
    def test_info_response(self):
        """Test info response."""
        response = InfoResponse(
            msg="System information",
            request_id="req-5"
        )
        
        assert response.type == "info"
        assert response.msg == "System information"


class TestHTTPModels:
    """Test HTTP API models."""
    
    def test_topic_create_request_valid(self):
        """Test valid topic creation request."""
        request = TopicCreateRequest(name="orders")
        
        assert request.name == "orders"
    
    def test_topic_create_request_invalid(self):
        """Test invalid topic creation requests."""
        with pytest.raises(ValidationError):
            TopicCreateRequest(name="")
        
        with pytest.raises(ValidationError):
            TopicCreateRequest(name="   ")
        
        with pytest.raises(ValidationError):
            TopicCreateRequest(name="a" * 101)  # Too long
    
    def test_topic_info(self):
        """Test topic info model."""
        info = TopicInfo(
            name="orders",
            subscribers=5,
            messages=100
        )
        
        assert info.name == "orders"
        assert info.subscribers == 5
        assert info.messages == 100
    
    def test_health_response(self):
        """Test health response model."""
        response = HealthResponse(
            uptime_sec=3600,
            topics=5,
            subscribers=20
        )
        
        assert response.uptime_sec == 3600
        assert response.topics == 5
        assert response.subscribers == 20
    
    def test_stats_response(self):
        """Test stats response model."""
        stats_data = {
            "orders": {"messages": 100, "subscribers": 5},
            "notifications": {"messages": 50, "subscribers": 10}
        }
        
        response = StatsResponse(topics=stats_data)
        
        assert response.topics == stats_data