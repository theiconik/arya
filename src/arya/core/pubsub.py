"""
Enhanced pub-sub manager for the Arya system.
Handles thread-safe in-memory storage, topic management, and message distribution.
Improved with better error handling, performance optimizations, and monitoring.
"""

import asyncio
from collections import defaultdict, deque
from datetime import datetime
from typing import Dict, List, Optional, Set
from uuid import uuid4

from fastapi import WebSocket

from .models import Message, TopicInfo, ErrorCodes
from ..config.settings import get_settings
from ..exceptions import (
    TopicNotFoundException, TopicAlreadyExistsException,
    SubscriptionException, PublishException
)
from ..utils.logging import get_logger, log_performance, set_correlation_id

# Configure logging
logger = get_logger(__name__)
settings = get_settings()


class Topic:
    """Represents a topic with message history and metadata."""
    
    def __init__(self, name: str, max_history: Optional[int] = None):
        self.name = name
        self.max_history = max_history or settings.default_topic_max_history
        self.messages: deque = deque(maxlen=self.max_history)
        self.created_at = datetime.utcnow()
        self._message_count = 0  # Total messages ever published
        
    def add_message(self, message: Message) -> None:
        """Add a message to the topic history."""
        self.messages.append(message)
        self._message_count += 1
        logger.debug(
            f"Added message to topic",
            extra={
                'extra_data': {
                    'topic': self.name,
                    'message_id': str(message.id),
                    'history_size': len(self.messages),
                    'total_messages': self._message_count
                }
            }
        )
    
    def get_recent_messages(self, count: int) -> List[Message]:
        """Get the most recent N messages from the topic."""
        if count <= 0:
            return []
        
        # Convert deque to list and get last N messages
        messages_list = list(self.messages)
        recent = messages_list[-count:] if count < len(messages_list) else messages_list
        
        logger.debug(
            f"Retrieved recent messages",
            extra={
                'extra_data': {
                    'topic': self.name,
                    'requested_count': count,
                    'returned_count': len(recent)
                }
            }
        )
        
        return recent
    
    @property
    def total_message_count(self) -> int:
        """Get total number of messages ever published to this topic."""
        return self._message_count


class ConnectionTracker:
    """Tracks WebSocket connections and their metadata."""
    
    def __init__(self):
        self._connections: Dict[str, Dict] = {}  # connection_id -> connection_info
        self._lock = asyncio.Lock()
    
    async def add_connection(self, connection_id: str, websocket: WebSocket, client_id: Optional[str] = None):
        """Add a new connection."""
        async with self._lock:
            self._connections[connection_id] = {
                'websocket': websocket,
                'client_id': client_id,
                'connected_at': datetime.utcnow(),
                'last_activity': datetime.utcnow(),
                'message_count': 0,
                'subscriptions': set()
            }
    
    async def remove_connection(self, connection_id: str):
        """Remove a connection."""
        async with self._lock:
            self._connections.pop(connection_id, None)
    
    async def update_activity(self, connection_id: str):
        """Update last activity time for a connection."""
        async with self._lock:
            if connection_id in self._connections:
                self._connections[connection_id]['last_activity'] = datetime.utcnow()
                self._connections[connection_id]['message_count'] += 1
    
    async def add_subscription(self, connection_id: str, topic: str):
        """Add topic subscription to connection."""
        async with self._lock:
            if connection_id in self._connections:
                self._connections[connection_id]['subscriptions'].add(topic)
    
    async def remove_subscription(self, connection_id: str, topic: str):
        """Remove topic subscription from connection."""
        async with self._lock:
            if connection_id in self._connections:
                self._connections[connection_id]['subscriptions'].discard(topic)
    
    async def get_connection_count(self) -> int:
        """Get total number of active connections."""
        async with self._lock:
            return len(self._connections)
    
    async def get_connection_info(self, connection_id: str) -> Optional[Dict]:
        """Get connection information."""
        async with self._lock:
            return self._connections.get(connection_id)


class PubSubManager:
    """
    Enhanced thread-safe pub-sub manager with in-memory storage.
    Handles topic management, subscriptions, and message distribution.
    Includes performance monitoring and better error handling.
    """
    
    def __init__(self):
        # Core data structures with thread-safe access
        self._topics: Dict[str, Topic] = {}
        self._subscribers: Dict[str, Dict[str, WebSocket]] = defaultdict(dict)  # topic -> client_id -> websocket
        self._client_subscriptions: Dict[str, Set[str]] = defaultdict(set)  # client_id -> set of topics
        
        # Enhanced connection tracking
        self._connection_tracker = ConnectionTracker()
        
        # Locks for thread safety
        self._topics_lock = asyncio.Lock()
        self._subscribers_lock = asyncio.Lock()
        
        # Statistics and monitoring
        self._total_messages_published = 0
        self._total_connections = 0
        self._start_time = datetime.utcnow()
        
        logger.info("Enhanced PubSubManager initialized")
    
    @log_performance("create_topic")
    async def create_topic(self, name: str) -> bool:
        """
        Create a new topic with enhanced validation and monitoring.
        
        Args:
            name: Topic name
            
        Returns:
            True if created, False if already exists
            
        Raises:
            TopicAlreadyExistsException: If topic already exists (when strict=True)
        """
        # Set correlation ID for logging
        correlation_id = str(uuid4())
        set_correlation_id(correlation_id)
        
        # Validate topic limits
        async with self._topics_lock:
            if len(self._topics) >= settings.max_topics:
                raise PublishException(
                    f"Maximum number of topics ({settings.max_topics}) reached",
                    correlation_id=correlation_id
                )
            
            if name in self._topics:
                logger.warning(
                    f"Attempted to create existing topic",
                    extra={'extra_data': {'topic': name}}
                )
                return False
            
            self._topics[name] = Topic(name)
            logger.info(
                f"Created topic",
                extra={'extra_data': {'topic': name, 'total_topics': len(self._topics)}}
            )
            return True
    
    @log_performance("delete_topic")
    async def delete_topic(self, name: str) -> bool:
        """
        Delete a topic and disconnect all subscribers with cleanup.
        
        Args:
            name: Topic name
            
        Returns:
            True if deleted, False if not found
        """
        correlation_id = str(uuid4())
        set_correlation_id(correlation_id)
        
        async with self._topics_lock:
            if name not in self._topics:
                logger.warning(
                    f"Attempted to delete non-existent topic",
                    extra={'extra_data': {'topic': name}}
                )
                return False
            
            # Get topic info before deletion for logging
            topic = self._topics[name]
            message_count = topic.total_message_count
            
            # Remove topic
            del self._topics[name]
            logger.info(
                f"Deleted topic",
                extra={
                    'extra_data': {
                        'topic': name,
                        'total_messages': message_count,
                        'remaining_topics': len(self._topics)
                    }
                }
            )
        
        # Disconnect all subscribers to this topic
        async with self._subscribers_lock:
            if name in self._subscribers:
                subscribers = list(self._subscribers[name].items())
                del self._subscribers[name]
                
                # Clean up client subscriptions
                for client_id, websocket in subscribers:
                    if client_id in self._client_subscriptions:
                        self._client_subscriptions[client_id].discard(name)
                        if not self._client_subscriptions[client_id]:
                            del self._client_subscriptions[client_id]
                
                logger.info(
                    f"Disconnected subscribers from deleted topic",
                    extra={
                        'extra_data': {
                            'topic': name,
                            'subscriber_count': len(subscribers)
                        }
                    }
                )
        
        return True
    
    async def topic_exists(self, name: str) -> bool:
        """Check if a topic exists."""
        async with self._topics_lock:
            return name in self._topics
    
    @log_performance("subscribe")
    async def subscribe(self, topic: str, client_id: str, websocket: WebSocket, last_n: int = 0) -> Optional[List[Message]]:
        """
        Subscribe a client to a topic with enhanced tracking.
        
        Args:
            topic: Topic name
            client_id: Unique client identifier
            websocket: WebSocket connection
            last_n: Number of recent messages to replay
            
        Returns:
            List of recent messages if last_n > 0, None otherwise
            
        Raises:
            TopicNotFoundException: If topic doesn't exist
        """
        correlation_id = str(uuid4())
        set_correlation_id(correlation_id)
        
        # Check if topic exists
        async with self._topics_lock:
            if topic not in self._topics:
                logger.warning(
                    f"Subscribe attempt to non-existent topic",
                    extra={'extra_data': {'topic': topic, 'client_id': client_id}}
                )
                raise TopicNotFoundException(topic, correlation_id=correlation_id)
            
            # Get recent messages if requested
            recent_messages = None
            if last_n > 0:
                recent_messages = self._topics[topic].get_recent_messages(last_n)
        
        # Add subscriber
        async with self._subscribers_lock:
            # Check if client is already subscribed to this topic
            if topic in self._subscribers and client_id in self._subscribers[topic]:
                logger.warning(
                    f"Client already subscribed to topic",
                    extra={'extra_data': {'topic': topic, 'client_id': client_id}}
                )
                return recent_messages
            
            self._subscribers[topic][client_id] = websocket
            self._client_subscriptions[client_id].add(topic)
            
            logger.info(
                f"Client subscribed to topic",
                extra={
                    'extra_data': {
                        'topic': topic,
                        'client_id': client_id,
                        'total_subscribers': len(self._subscribers[topic]),
                        'recent_messages_count': len(recent_messages) if recent_messages else 0
                    }
                }
            )
        
        return recent_messages
    
    @log_performance("unsubscribe")
    async def unsubscribe(self, topic: str, client_id: str) -> bool:
        """
        Unsubscribe a client from a topic.
        
        Args:
            topic: Topic name
            client_id: Client identifier
            
        Returns:
            True if unsubscribed, False if not subscribed
        """
        async with self._subscribers_lock:
            if topic not in self._subscribers or client_id not in self._subscribers[topic]:
                logger.warning(
                    f"Unsubscribe attempt for non-subscribed client",
                    extra={'extra_data': {'topic': topic, 'client_id': client_id}}
                )
                return False
            
            # Remove subscriber
            del self._subscribers[topic][client_id]
            self._client_subscriptions[client_id].discard(topic)
            
            # Clean up empty structures
            if not self._subscribers[topic]:
                del self._subscribers[topic]
            
            if not self._client_subscriptions[client_id]:
                del self._client_subscriptions[client_id]
            
            logger.info(
                f"Client unsubscribed from topic",
                extra={'extra_data': {'topic': topic, 'client_id': client_id}}
            )
            return True
    
    @log_performance("unsubscribe_client_from_all")
    async def unsubscribe_client_from_all(self, client_id: str) -> int:
        """
        Unsubscribe a client from all topics (cleanup on disconnect).
        
        Args:
            client_id: Client identifier
            
        Returns:
            Number of topics unsubscribed from
        """
        async with self._subscribers_lock:
            if client_id not in self._client_subscriptions:
                return 0
            
            topics_to_unsubscribe = list(self._client_subscriptions[client_id])
            count = 0
            
            for topic in topics_to_unsubscribe:
                if topic in self._subscribers and client_id in self._subscribers[topic]:
                    del self._subscribers[topic][client_id]
                    count += 1
                    
                    # Clean up empty topic subscriber lists
                    if not self._subscribers[topic]:
                        del self._subscribers[topic]
            
            # Clean up client subscriptions
            del self._client_subscriptions[client_id]
            
            logger.info(
                f"Client unsubscribed from all topics on disconnect",
                extra={
                    'extra_data': {
                        'client_id': client_id,
                        'topics_count': count,
                        'topics': topics_to_unsubscribe
                    }
                }
            )
            return count
    
    @log_performance("publish")
    async def publish(self, topic: str, payload: any) -> Message:
        """
        Publish a message to a topic with enhanced monitoring.
        
        Args:
            topic: Topic name
            payload: Message payload
            
        Returns:
            Created message
            
        Raises:
            TopicNotFoundException: If topic doesn't exist
        """
        correlation_id = str(uuid4())
        set_correlation_id(correlation_id)
        
        # Create message
        message = Message(payload=payload)
        
        # Add to topic history
        async with self._topics_lock:
            if topic not in self._topics:
                logger.warning(
                    f"Publish attempt to non-existent topic",
                    extra={'extra_data': {'topic': topic, 'message_id': str(message.id)}}
                )
                raise TopicNotFoundException(topic, correlation_id=correlation_id)
            
            self._topics[topic].add_message(message)
            self._total_messages_published += 1
        
        logger.info(
            f"Published message to topic",
            extra={
                'extra_data': {
                    'topic': topic,
                    'message_id': str(message.id),
                    'total_published': self._total_messages_published
                }
            }
        )
        return message
    
    async def get_topic_subscribers(self, topic: str) -> List[WebSocket]:
        """
        Get all WebSocket connections subscribed to a topic.
        
        Args:
            topic: Topic name
            
        Returns:
            List of WebSocket connections
        """
        async with self._subscribers_lock:
            if topic not in self._subscribers:
                return []
            
            return list(self._subscribers[topic].values())
    
    async def get_topics(self) -> List[TopicInfo]:
        """Get information about all topics with enhanced metadata."""
        async with self._topics_lock:
            topics_info = []
            
            for topic_name, topic in self._topics.items():
                # Get subscriber count
                async with self._subscribers_lock:
                    subscriber_count = len(self._subscribers.get(topic_name, {}))
                
                topics_info.append(TopicInfo(
                    name=topic_name,
                    subscribers=subscriber_count,
                    messages=len(topic.messages)
                ))
            
            return topics_info
    
    async def get_stats(self) -> Dict:
        """Get enhanced system statistics."""
        async with self._topics_lock:
            async with self._subscribers_lock:
                uptime_seconds = (datetime.utcnow() - self._start_time).total_seconds()
                
                stats = {
                    "topics": {},
                    "total_topics": len(self._topics),
                    "total_subscribers": sum(len(subs) for subs in self._subscribers.values()),
                    "total_messages_published": self._total_messages_published,
                    "uptime_seconds": int(uptime_seconds),
                    "connections_count": await self._connection_tracker.get_connection_count()
                }
                
                for topic_name, topic in self._topics.items():
                    subscriber_count = len(self._subscribers.get(topic_name, {}))
                    stats["topics"][topic_name] = {
                        "messages": len(topic.messages),
                        "total_messages": topic.total_message_count,
                        "subscribers": subscriber_count
                    }
                
                return stats


# Singleton instance
_pubsub_manager: Optional[PubSubManager] = None


def get_pubsub_manager() -> PubSubManager:
    """Get the singleton PubSubManager instance."""
    global _pubsub_manager
    if _pubsub_manager is None:
        _pubsub_manager = PubSubManager()
    return _pubsub_manager