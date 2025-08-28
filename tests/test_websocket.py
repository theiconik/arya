"""
Integration tests for WebSocket functionality.
"""

import asyncio
import json
import pytest
from fastapi.testclient import TestClient
from fastapi import WebSocket

from arya.api.main import create_app
from arya.websocket.handler import WebSocketManager
from arya.core.models import Message

app = create_app()


class TestWebSocketConnection:
    """Test WebSocket connection management."""
    
    @pytest.fixture
    def client(self):
        """FastAPI test client."""
        return TestClient(app)
    
    def test_websocket_connection_basic(self, client):
        """Test basic WebSocket connection."""
        with client.websocket_connect("/ws") as websocket:
            # Should receive welcome message
            data = websocket.receive_json()
            assert data["type"] == "info"
            assert "Connected to Arya pub-sub system" in data["msg"]
    
    def test_websocket_ping_pong(self, client):
        """Test WebSocket ping-pong functionality."""
        with client.websocket_connect("/ws") as websocket:
            # Skip welcome message
            websocket.receive_json()
            
            # Send ping
            ping_request = {
                "type": "ping",
                "request_id": "test-ping-1"
            }
            websocket.send_json(ping_request)
            
            # Should receive pong
            response = websocket.receive_json()
            assert response["type"] == "pong"
            assert response["request_id"] == "test-ping-1"
    
    def test_websocket_invalid_json(self, client):
        """Test WebSocket handling of invalid JSON."""
        with client.websocket_connect("/ws") as websocket:
            # Skip welcome message
            websocket.receive_json()
            
            # Send invalid JSON
            websocket.send_text("invalid json")
            
            # Should receive error
            response = websocket.receive_json()
            assert response["type"] == "error"
            assert response["error"]["code"] == "BAD_REQUEST"
            assert "Invalid JSON" in response["error"]["message"]
    
    def test_websocket_unknown_message_type(self, client):
        """Test WebSocket handling of unknown message types."""
        with client.websocket_connect("/ws") as websocket:
            # Skip welcome message
            websocket.receive_json()
            
            # Send unknown message type
            unknown_request = {
                "type": "unknown_type",
                "request_id": "test-1"
            }
            websocket.send_json(unknown_request)
            
            # Should receive error
            response = websocket.receive_json()
            assert response["type"] == "error"
            assert response["error"]["code"] == "BAD_REQUEST"
            assert "Unknown request type" in response["error"]["message"]


class TestWebSocketSubscription:
    """Test WebSocket subscription functionality."""
    
    @pytest.fixture
    def client(self):
        """FastAPI test client."""
        return TestClient(app)
    
    def test_subscribe_to_existing_topic(self, client):
        """Test subscribing to an existing topic."""
        # Create topic via REST API
        rest_client = TestClient(app)
        rest_client.post("/topics", json={"name": "orders"})
        
        with client.websocket_connect("/ws") as websocket:
            # Skip welcome message
            websocket.receive_json()
            
            # Subscribe to topic
            subscribe_request = {
                "type": "subscribe",
                "topic": "orders",
                "client_id": "test-client-1",
                "request_id": "sub-1"
            }
            websocket.send_json(subscribe_request)
            
            # Should receive acknowledgment
            response = websocket.receive_json()
            assert response["type"] == "ack"
            assert response["request_id"] == "sub-1"
            assert response["topic"] == "orders"
            assert response["status"] == "ok"
    
    def test_subscribe_to_nonexistent_topic(self, client):
        """Test subscribing to non-existent topic."""
        with client.websocket_connect("/ws") as websocket:
            # Skip welcome message
            websocket.receive_json()
            
            # Subscribe to non-existent topic
            subscribe_request = {
                "type": "subscribe",
                "topic": "nonexistent",
                "client_id": "test-client-1",
                "request_id": "sub-1"
            }
            websocket.send_json(subscribe_request)
            
            # Should receive error
            response = websocket.receive_json()
            assert response["type"] == "error"
            assert response["error"]["code"] == "TOPIC_NOT_FOUND"
            assert response["request_id"] == "sub-1"
    
    def test_unsubscribe_success(self, client):
        """Test successful unsubscription."""
        # Create topic via REST API
        rest_client = TestClient(app)
        rest_client.post("/topics", json={"name": "orders"})
        
        with client.websocket_connect("/ws") as websocket:
            # Skip welcome message
            websocket.receive_json()
            
            # Subscribe first
            subscribe_request = {
                "type": "subscribe",
                "topic": "orders",
                "client_id": "test-client-1"
            }
            websocket.send_json(subscribe_request)
            websocket.receive_json()  # Skip ack
            
            # Unsubscribe
            unsubscribe_request = {
                "type": "unsubscribe",
                "topic": "orders",
                "client_id": "test-client-1",
                "request_id": "unsub-1"
            }
            websocket.send_json(unsubscribe_request)
            
            # Should receive acknowledgment
            response = websocket.receive_json()
            assert response["type"] == "ack"
            assert response["request_id"] == "unsub-1"
            assert response["topic"] == "orders"
            assert response["status"] == "ok"
    
    def test_unsubscribe_not_subscribed(self, client):
        """Test unsubscribing when not subscribed."""
        # Create topic via REST API
        rest_client = TestClient(app)
        rest_client.post("/topics", json={"name": "orders"})
        
        with client.websocket_connect("/ws") as websocket:
            # Skip welcome message
            websocket.receive_json()
            
            # Unsubscribe without subscribing first
            unsubscribe_request = {
                "type": "unsubscribe",
                "topic": "orders",
                "client_id": "test-client-1",
                "request_id": "unsub-1"
            }
            websocket.send_json(unsubscribe_request)
            
            # Should receive error
            response = websocket.receive_json()
            assert response["type"] == "error"
            assert response["error"]["code"] == "BAD_REQUEST"
            assert "Not subscribed" in response["error"]["message"]


class TestWebSocketPublishing:
    """Test WebSocket publishing functionality."""
    
    @pytest.fixture
    def client(self):
        """FastAPI test client."""
        return TestClient(app)
    
    def test_publish_to_existing_topic(self, client):
        """Test publishing to an existing topic."""
        # Create topic via REST API
        rest_client = TestClient(app)
        rest_client.post("/topics", json={"name": "orders"})
        
        with client.websocket_connect("/ws") as websocket:
            # Skip welcome message
            websocket.receive_json()
            
            # Publish message
            publish_request = {
                "type": "publish",
                "topic": "orders",
                "message": {"order_id": 123, "amount": 99.99},
                "request_id": "pub-1"
            }
            websocket.send_json(publish_request)
            
            # Should receive acknowledgment
            response = websocket.receive_json()
            assert response["type"] == "ack"
            assert response["request_id"] == "pub-1"
            assert response["topic"] == "orders"
            assert response["status"] == "ok"
    
    def test_publish_to_nonexistent_topic(self, client):
        """Test publishing to non-existent topic."""
        with client.websocket_connect("/ws") as websocket:
            # Skip welcome message
            websocket.receive_json()
            
            # Publish to non-existent topic
            publish_request = {
                "type": "publish",
                "topic": "nonexistent",
                "message": {"test": "data"},
                "request_id": "pub-1"
            }
            websocket.send_json(publish_request)
            
            # Should receive error
            response = websocket.receive_json()
            assert response["type"] == "error"
            assert response["error"]["code"] == "TOPIC_NOT_FOUND"
            assert response["request_id"] == "pub-1"


class TestWebSocketPubSubFlow:
    """Test complete pub-sub flow via WebSocket."""
    
    @pytest.fixture
    def client(self):
        """FastAPI test client."""
        return TestClient(app)
    
    def test_publish_receive_flow(self, client):
        """Test publishing and receiving messages."""
        # Create topic via REST API
        rest_client = TestClient(app)
        rest_client.post("/topics", json={"name": "orders"})
        
        # Create two WebSocket connections
        with client.websocket_connect("/ws") as ws1, \
             client.websocket_connect("/ws") as ws2:
            
            # Skip welcome messages
            ws1.receive_json()
            ws2.receive_json()
            
            # Subscribe both clients to the same topic
            subscribe_request = {
                "type": "subscribe",
                "topic": "orders",
                "client_id": "subscriber-1"
            }
            ws1.send_json(subscribe_request)
            ws1.receive_json()  # Skip ack
            
            subscribe_request["client_id"] = "subscriber-2"
            ws2.send_json(subscribe_request)
            ws2.receive_json()  # Skip ack
            
            # Publish message from first client
            publish_request = {
                "type": "publish",
                "topic": "orders",
                "message": {"order_id": 123, "amount": 99.99}
            }
            ws1.send_json(publish_request)
            ws1.receive_json()  # Skip ack
            
            # Second client should receive the event
            event = ws2.receive_json()
            assert event["type"] == "event"
            assert event["topic"] == "orders"
            assert event["message"]["payload"]["order_id"] == 123
            assert event["message"]["payload"]["amount"] == 99.99
    
    def test_multiple_subscribers(self, client):
        """Test message delivery to multiple subscribers."""
        # Create topic via REST API
        rest_client = TestClient(app)
        rest_client.post("/topics", json={"name": "notifications"})
        
        # Create multiple WebSocket connections
        websockets = []
        for i in range(3):
            ws = client.websocket_connect("/ws")
            websockets.append(ws.__enter__())
        
        try:
            # Skip welcome messages and subscribe all clients
            for i, ws in enumerate(websockets):
                ws.receive_json()  # Skip welcome
                
                subscribe_request = {
                    "type": "subscribe",
                    "topic": "notifications",
                    "client_id": f"client-{i}"
                }
                ws.send_json(subscribe_request)
                ws.receive_json()  # Skip ack
            
            # Publish message from first client
            publish_request = {
                "type": "publish",
                "topic": "notifications",
                "message": {"message": "Hello everyone!"}
            }
            websockets[0].send_json(publish_request)
            websockets[0].receive_json()  # Skip ack
            
            # All other clients should receive the event
            for i in range(1, 3):
                event = websockets[i].receive_json()
                assert event["type"] == "event"
                assert event["topic"] == "notifications"
                assert event["message"]["payload"]["message"] == "Hello everyone!"
        
        finally:
            # Clean up connections
            for ws in websockets:
                ws.__exit__(None, None, None)
    
    def test_message_history_replay(self, client):
        """Test message history replay on subscription."""
        # Create topic and publish some messages via REST API
        rest_client = TestClient(app)
        rest_client.post("/topics", json={"name": "orders"})
        
        # Publish messages via WebSocket first
        with client.websocket_connect("/ws") as publisher:
            publisher.receive_json()  # Skip welcome
            
            # Publish multiple messages
            for i in range(3):
                publish_request = {
                    "type": "publish",
                    "topic": "orders",
                    "message": {"order_id": i, "amount": 100 + i}
                }
                publisher.send_json(publish_request)
                publisher.receive_json()  # Skip ack
        
        # Now subscribe with history replay
        with client.websocket_connect("/ws") as subscriber:
            subscriber.receive_json()  # Skip welcome
            
            # Subscribe with last_n = 2
            subscribe_request = {
                "type": "subscribe",
                "topic": "orders",
                "client_id": "history-client",
                "last_n": 2
            }
            subscriber.send_json(subscribe_request)
            subscriber.receive_json()  # Skip ack
            
            # Should receive 2 historical messages
            for i in range(2):
                event = subscriber.receive_json()
                assert event["type"] == "event"
                assert event["topic"] == "orders"
                # Should be the last 2 messages (order_id 1 and 2)
                assert event["message"]["payload"]["order_id"] in [1, 2]


class TestWebSocketErrorHandling:
    """Test WebSocket error handling scenarios."""
    
    @pytest.fixture
    def client(self):
        """FastAPI test client."""
        return TestClient(app)
    
    def test_invalid_request_format(self, client):
        """Test handling of invalid request formats."""
        with client.websocket_connect("/ws") as websocket:
            # Skip welcome message
            websocket.receive_json()
            
            # Send request without required fields
            invalid_request = {
                "type": "subscribe"
                # Missing topic and client_id
            }
            websocket.send_json(invalid_request)
            
            # Should receive error
            response = websocket.receive_json()
            assert response["type"] == "error"
            assert response["error"]["code"] == "BAD_REQUEST"
    
    def test_client_id_mismatch(self, client):
        """Test client ID mismatch handling."""
        # Create topic via REST API
        rest_client = TestClient(app)
        rest_client.post("/topics", json={"name": "orders"})
        
        with client.websocket_connect("/ws") as websocket:
            # Skip welcome message
            websocket.receive_json()
            
            # Subscribe with one client ID
            subscribe_request = {
                "type": "subscribe",
                "topic": "orders",
                "client_id": "client-1"
            }
            websocket.send_json(subscribe_request)
            websocket.receive_json()  # Skip ack
            
            # Try to use different client ID in same connection
            subscribe_request["client_id"] = "client-2"
            websocket.send_json(subscribe_request)
            
            # Should receive error
            response = websocket.receive_json()
            assert response["type"] == "error"
            assert response["error"]["code"] == "BAD_REQUEST"
            assert "Client ID mismatch" in response["error"]["message"]