"""
Pytest configuration and fixtures for Arya pub-sub system tests.
"""

import asyncio
import pytest
from unittest.mock import AsyncMock, MagicMock
from fastapi.testclient import TestClient
from fastapi import WebSocket

from arya.api.main import create_app

app = create_app()
from arya.core.pubsub import PubSubManager
from arya.core.models import Message


@pytest.fixture
def test_client():
    """FastAPI test client fixture."""
    return TestClient(app)


@pytest.fixture
async def pubsub_manager():
    """Fresh PubSubManager instance for each test."""
    return PubSubManager()


@pytest.fixture
def sample_messages():
    """Sample messages for testing."""
    return [
        Message(payload={"type": "order", "id": 1, "amount": 100.0}),
        Message(payload={"type": "order", "id": 2, "amount": 250.0}),
        Message(payload={"type": "notification", "message": "Hello World"}),
    ]


@pytest.fixture
def mock_websocket():
    """Mock WebSocket connection for testing."""
    mock_ws = AsyncMock(spec=WebSocket)
    mock_ws.accept = AsyncMock()
    mock_ws.send_text = AsyncMock()
    mock_ws.receive_text = AsyncMock()
    mock_ws.close = AsyncMock()
    return mock_ws


@pytest.fixture
def event_loop():
    """Create an instance of the default event loop for the test session."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()


@pytest.fixture
async def setup_test_topics(pubsub_manager):
    """Setup test topics with some initial data."""
    await pubsub_manager.create_topic("orders")
    await pubsub_manager.create_topic("notifications")
    await pubsub_manager.create_topic("analytics")
    
    # Add some test messages
    await pubsub_manager.publish("orders", {"id": 1, "amount": 100})
    await pubsub_manager.publish("orders", {"id": 2, "amount": 200})
    await pubsub_manager.publish("notifications", {"message": "Test notification"})
    
    return pubsub_manager