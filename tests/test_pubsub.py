"""
Unit tests for PubSubManager core functionality.
"""

import asyncio
import pytest
from unittest.mock import AsyncMock

from arya.core.pubsub import PubSubManager, Topic
from arya.core.models import Message


class TestTopic:
    """Test Topic class functionality."""
    
    def test_topic_creation(self):
        """Test topic creation with default settings."""
        topic = Topic("orders")
        
        assert topic.name == "orders"
        assert topic.max_history == 100
        assert len(topic.messages) == 0
    
    def test_topic_add_message(self):
        """Test adding messages to topic."""
        topic = Topic("orders", max_history=3)
        
        # Add messages
        msg1 = Message(payload={"id": 1})
        msg2 = Message(payload={"id": 2})
        msg3 = Message(payload={"id": 3})
        
        topic.add_message(msg1)
        topic.add_message(msg2)
        topic.add_message(msg3)
        
        assert len(topic.messages) == 3
        assert topic.messages[0] == msg1
        assert topic.messages[-1] == msg3
    
    def test_topic_message_history_limit(self):
        """Test topic message history respects max limit."""
        topic = Topic("orders", max_history=2)
        
        # Add more messages than limit
        msg1 = Message(payload={"id": 1})
        msg2 = Message(payload={"id": 2})
        msg3 = Message(payload={"id": 3})
        
        topic.add_message(msg1)
        topic.add_message(msg2)
        topic.add_message(msg3)
        
        # Should only keep last 2 messages
        assert len(topic.messages) == 2
        assert topic.messages[0] == msg2
        assert topic.messages[1] == msg3
    
    def test_get_recent_messages(self):
        """Test getting recent messages from topic."""
        topic = Topic("orders")
        
        # Add test messages
        messages = [Message(payload={"id": i}) for i in range(5)]
        for msg in messages:
            topic.add_message(msg)
        
        # Test getting recent messages
        recent_2 = topic.get_recent_messages(2)
        assert len(recent_2) == 2
        assert recent_2[0] == messages[3]  # Second to last
        assert recent_2[1] == messages[4]  # Last
        
        # Test getting more than available
        recent_10 = topic.get_recent_messages(10)
        assert len(recent_10) == 5
        assert recent_10 == messages
        
        # Test getting zero messages
        recent_0 = topic.get_recent_messages(0)
        assert len(recent_0) == 0


class TestPubSubManager:
    """Test PubSubManager functionality."""
    
    @pytest.fixture
    def manager(self):
        """Fresh PubSubManager for each test."""
        return PubSubManager()
    
    @pytest.mark.asyncio
    @pytest.mark.asyncio
    async def test_create_topic_success(self, manager):
        """Test successful topic creation."""
        result = await manager.create_topic("orders")
        
        assert result is True
        assert await manager.topic_exists("orders")
    
    @pytest.mark.asyncio
    @pytest.mark.asyncio
    async def test_create_topic_duplicate(self, manager):
        """Test creating duplicate topic."""
        await manager.create_topic("orders")
        result = await manager.create_topic("orders")
        
        assert result is False
    
    @pytest.mark.asyncio
    @pytest.mark.asyncio
    async def test_delete_topic_success(self, manager):
        """Test successful topic deletion."""
        await manager.create_topic("orders")
        result = await manager.delete_topic("orders")
        
        assert result is True
        assert not await manager.topic_exists("orders")
    
    @pytest.mark.asyncio
    @pytest.mark.asyncio
    async def test_delete_topic_not_found(self, manager):
        """Test deleting non-existent topic."""
        result = await manager.delete_topic("nonexistent")
        
        assert result is False
    
    @pytest.mark.asyncio
    async def test_subscribe_success(self, manager):
        """Test successful subscription."""
        await manager.create_topic("orders")
        mock_ws = AsyncMock()
        
        recent_messages = await manager.subscribe("orders", "client-1", mock_ws, 0)
        
        assert recent_messages == []
        
        # Verify subscription
        subscribers = await manager.get_topic_subscribers("orders")
        assert len(subscribers) == 1
        assert subscribers[0] == mock_ws
    
    @pytest.mark.asyncio
    async def test_subscribe_with_history(self, manager):
        """Test subscription with message history replay."""
        await manager.create_topic("orders")
        
        # Publish some messages first
        msg1 = await manager.publish("orders", {"id": 1})
        msg2 = await manager.publish("orders", {"id": 2})
        msg3 = await manager.publish("orders", {"id": 3})
        
        mock_ws = AsyncMock()
        recent_messages = await manager.subscribe("orders", "client-1", mock_ws, 2)
        
        assert len(recent_messages) == 2
        assert recent_messages[0].payload == {"id": 2}
        assert recent_messages[1].payload == {"id": 3}
    
    @pytest.mark.asyncio
    async def test_subscribe_topic_not_found(self, manager):
        """Test subscription to non-existent topic."""
        mock_ws = AsyncMock()
        
        with pytest.raises(ValueError, match="Topic 'nonexistent' not found"):
            await manager.subscribe("nonexistent", "client-1", mock_ws)
    
    @pytest.mark.asyncio
    async def test_unsubscribe_success(self, manager):
        """Test successful unsubscription."""
        await manager.create_topic("orders")
        mock_ws = AsyncMock()
        
        # Subscribe first
        await manager.subscribe("orders", "client-1", mock_ws)
        
        # Then unsubscribe
        result = await manager.unsubscribe("orders", "client-1")
        
        assert result is True
        
        # Verify no subscribers
        subscribers = await manager.get_topic_subscribers("orders")
        assert len(subscribers) == 0
    
    @pytest.mark.asyncio
    async def test_unsubscribe_not_subscribed(self, manager):
        """Test unsubscribing when not subscribed."""
        await manager.create_topic("orders")
        
        result = await manager.unsubscribe("orders", "client-1")
        
        assert result is False
    
    @pytest.mark.asyncio
    async def test_unsubscribe_client_from_all(self, manager):
        """Test unsubscribing client from all topics."""
        # Create topics and subscribe
        await manager.create_topic("orders")
        await manager.create_topic("notifications")
        
        mock_ws = AsyncMock()
        await manager.subscribe("orders", "client-1", mock_ws)
        await manager.subscribe("notifications", "client-1", mock_ws)
        
        # Unsubscribe from all
        count = await manager.unsubscribe_client_from_all("client-1")
        
        assert count == 2
        
        # Verify no subscriptions
        orders_subs = await manager.get_topic_subscribers("orders")
        notif_subs = await manager.get_topic_subscribers("notifications")
        assert len(orders_subs) == 0
        assert len(notif_subs) == 0
    
    @pytest.mark.asyncio
    async def test_publish_success(self, manager):
        """Test successful message publishing."""
        await manager.create_topic("orders")
        
        payload = {"order_id": 123, "amount": 99.99}
        message = await manager.publish("orders", payload)
        
        assert message.payload == payload
        assert message.id is not None
        assert message.timestamp is not None
    
    @pytest.mark.asyncio
    async def test_publish_topic_not_found(self, manager):
        """Test publishing to non-existent topic."""
        with pytest.raises(ValueError, match="Topic 'nonexistent' not found"):
            await manager.publish("nonexistent", {"test": "data"})
    
    @pytest.mark.asyncio
    async def test_get_topics(self, manager):
        """Test getting topic information."""
        # Create topics with different states
        await manager.create_topic("orders")
        await manager.create_topic("notifications")
        
        # Add subscribers and messages
        mock_ws1 = AsyncMock()
        mock_ws2 = AsyncMock()
        
        await manager.subscribe("orders", "client-1", mock_ws1)
        await manager.subscribe("orders", "client-2", mock_ws2)
        await manager.subscribe("notifications", "client-1", mock_ws1)
        
        await manager.publish("orders", {"id": 1})
        await manager.publish("orders", {"id": 2})
        await manager.publish("notifications", {"msg": "hello"})
        
        # Get topics info
        topics = await manager.get_topics()
        
        assert len(topics) == 2
        
        # Find orders topic
        orders_topic = next(t for t in topics if t.name == "orders")
        assert orders_topic.subscribers == 2
        assert orders_topic.messages == 2
        
        # Find notifications topic
        notif_topic = next(t for t in topics if t.name == "notifications")
        assert notif_topic.subscribers == 1
        assert notif_topic.messages == 1
    
    @pytest.mark.asyncio
    async def test_get_stats(self, manager):
        """Test getting system statistics."""
        # Setup test data
        await manager.create_topic("orders")
        await manager.create_topic("notifications")
        
        mock_ws = AsyncMock()
        await manager.subscribe("orders", "client-1", mock_ws)
        await manager.publish("orders", {"id": 1})
        
        # Get stats
        stats = await manager.get_stats()
        
        assert stats["total_topics"] == 2
        assert stats["total_subscribers"] == 1
        assert stats["total_messages_published"] == 1
        
        assert "orders" in stats["topics"]
        assert stats["topics"]["orders"]["messages"] == 1
        assert stats["topics"]["orders"]["subscribers"] == 1
        
        assert "notifications" in stats["topics"]
        assert stats["topics"]["notifications"]["messages"] == 0
        assert stats["topics"]["notifications"]["subscribers"] == 0
    
    @pytest.mark.asyncio
    async def test_concurrent_operations(self, manager):
        """Test thread safety with concurrent operations."""
        await manager.create_topic("orders")
        
        # Create multiple mock websockets
        websockets = [AsyncMock() for _ in range(10)]
        
        # Concurrent subscribe operations
        subscribe_tasks = [
            manager.subscribe("orders", f"client-{i}", ws)
            for i, ws in enumerate(websockets)
        ]
        
        # Concurrent publish operations
        publish_tasks = [
            manager.publish("orders", {"id": i})
            for i in range(5)
        ]
        
        # Run all operations concurrently
        await asyncio.gather(*subscribe_tasks, *publish_tasks)
        
        # Verify results
        subscribers = await manager.get_topic_subscribers("orders")
        assert len(subscribers) == 10
        
        stats = await manager.get_stats()
        assert stats["topics"]["orders"]["subscribers"] == 10
        assert stats["topics"]["orders"]["messages"] == 5
    
    @pytest.mark.asyncio
    async def test_subscriber_cleanup_on_topic_delete(self, manager):
        """Test that subscribers are cleaned up when topic is deleted."""
        await manager.create_topic("orders")
        
        # Add subscribers
        mock_ws1 = AsyncMock()
        mock_ws2 = AsyncMock()
        
        await manager.subscribe("orders", "client-1", mock_ws1)
        await manager.subscribe("orders", "client-2", mock_ws2)
        
        # Verify subscribers exist
        subscribers = await manager.get_topic_subscribers("orders")
        assert len(subscribers) == 2
        
        # Delete topic
        await manager.delete_topic("orders")
        
        # Verify subscribers are cleaned up
        subscribers = await manager.get_topic_subscribers("orders")
        assert len(subscribers) == 0