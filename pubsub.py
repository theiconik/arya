"""
Core pub-sub manager for the Arya system.
Handles thread-safe in-memory storage, topic management, and message distribution.
"""

import asyncio
import logging
from collections import defaultdict, deque
from datetime import datetime
from typing import Dict, List, Optional, Set
from uuid import uuid4

from fastapi import WebSocket

from models import Message, TopicInfo, ErrorCodes

# Configure logging
logger = logging.getLogger(__name__)


class Topic:
    """Represents a topic with message history and metadata."""
    
    def __init__(self, name: str, max_history: int = 100):
        self.name = name
        self.max_history = max_history
        self.messages: deque = deque(maxlen=max_history)
        self.created_at = datetime.utcnow()
        
    def add_message(self, message: Message) -> None:
        """Add a message to the topic history."""
        self.messages.append(message)
        logger.debug(f"Added message {message.id} to topic '{self.name}'. History size: {len(self.messages)}")
    
    def get_recent_messages(self, count: int) -> List[Message]:
        """Get the most recent N messages from the topic."""
        if count <= 0:
            return []
        
        # Convert deque to list and get last N messages
        messages_list = list(self.messages)
        return messages_list[-count:] if count < len(messages_list) else messages_list


class PubSubManager:
    """
    Thread-safe pub-sub manager with in-memory storage.
    Handles topic management, subscriptions, and message distribution.
    """
    
    def __init__(self):
        # Core data structures with thread-safe access
        self._topics: Dict[str, Topic] = {}
        self._subscribers: Dict[str, Dict[str, WebSocket]] = defaultdict(dict)  # topic -> client_id -> websocket
        self._client_subscriptions: Dict[str, Set[str]] = defaultdict(set)  # client_id -> set of topics
        
        # Locks for thread safety
        self._topics_lock = asyncio.Lock()
        self._subscribers_lock = asyncio.Lock()
        
        # Statistics
        self._total_messages_published = 0
        self._total_connections = 0
        
        logger.info("PubSubManager initialized")
    
    async def create_topic(self, name: str) -> bool:
        """
        Create a new topic.
        
        Args:
            name: Topic name
            
        Returns:
            True if created, False if already exists
        """
        async with self._topics_lock:
            if name in self._topics:
                logger.warning(f"Attempted to create existing topic: '{name}'")
                return False
            
            self._topics[name] = Topic(name)
            logger.info(f"Created topic: '{name}'")
            return True
    
    async def delete_topic(self, name: str) -> bool:
        """
        Delete a topic and disconnect all subscribers.
        
        Args:
            name: Topic name
            
        Returns:
            True if deleted, False if not found
        """
        async with self._topics_lock:
            if name not in self._topics:
                logger.warning(f"Attempted to delete non-existent topic: '{name}'")
                return False
            
            # Remove topic
            del self._topics[name]
            logger.info(f"Deleted topic: '{name}'")
        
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
                
                logger.info(f"Disconnected {len(subscribers)} subscribers from deleted topic '{name}'")
        
        return True
    
    async def topic_exists(self, name: str) -> bool:
        """Check if a topic exists."""
        async with self._topics_lock:
            return name in self._topics
    
    async def subscribe(self, topic: str, client_id: str, websocket: WebSocket, last_n: int = 0) -> Optional[List[Message]]:
        """
        Subscribe a client to a topic.
        
        Args:
            topic: Topic name
            client_id: Unique client identifier
            websocket: WebSocket connection
            last_n: Number of recent messages to replay
            
        Returns:
            List of recent messages if last_n > 0, None otherwise
            
        Raises:
            ValueError: If topic doesn't exist
        """
        # Check if topic exists
        async with self._topics_lock:
            if topic not in self._topics:
                logger.warning(f"Client {client_id} attempted to subscribe to non-existent topic: '{topic}'")
                raise ValueError(f"Topic '{topic}' not found")
            
            # Get recent messages if requested
            recent_messages = None
            if last_n > 0:
                recent_messages = self._topics[topic].get_recent_messages(last_n)
                logger.debug(f"Retrieved {len(recent_messages)} recent messages for client {client_id} on topic '{topic}'")
        
        # Add subscriber
        async with self._subscribers_lock:
            # Check if client is already subscribed to this topic
            if topic in self._subscribers and client_id in self._subscribers[topic]:
                logger.warning(f"Client {client_id} already subscribed to topic '{topic}'")
                return recent_messages
            
            self._subscribers[topic][client_id] = websocket
            self._client_subscriptions[client_id].add(topic)
            
            logger.info(f"Client {client_id} subscribed to topic '{topic}'. Total subscribers: {len(self._subscribers[topic])}")
        
        return recent_messages
    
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
                logger.warning(f"Client {client_id} not subscribed to topic '{topic}'")
                return False
            
            # Remove subscriber
            del self._subscribers[topic][client_id]
            self._client_subscriptions[client_id].discard(topic)
            
            # Clean up empty structures
            if not self._subscribers[topic]:
                del self._subscribers[topic]
            
            if not self._client_subscriptions[client_id]:
                del self._client_subscriptions[client_id]
            
            logger.info(f"Client {client_id} unsubscribed from topic '{topic}'")
            return True
    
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
            
            logger.info(f"Client {client_id} unsubscribed from {count} topics on disconnect")
            return count
    
    async def publish(self, topic: str, payload: any) -> Message:
        """
        Publish a message to a topic.
        
        Args:
            topic: Topic name
            payload: Message payload
            
        Returns:
            Created message
            
        Raises:
            ValueError: If topic doesn't exist
        """
        # Create message
        message = Message(payload=payload)
        
        # Add to topic history
        async with self._topics_lock:
            if topic not in self._topics:
                logger.warning(f"Attempted to publish to non-existent topic: '{topic}'")
                raise ValueError(f"Topic '{topic}' not found")
            
            self._topics[topic].add_message(message)
            self._total_messages_published += 1
        
        logger.info(f"Published message {message.id} to topic '{topic}'")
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
        """Get information about all topics."""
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
        """Get system statistics."""
        async with self._topics_lock:
            async with self._subscribers_lock:
                stats = {
                    "topics": {},
                    "total_topics": len(self._topics),
                    "total_subscribers": sum(len(subs) for subs in self._subscribers.values()),
                    "total_messages_published": self._total_messages_published
                }
                
                for topic_name, topic in self._topics.items():
                    subscriber_count = len(self._subscribers.get(topic_name, {}))
                    stats["topics"][topic_name] = {
                        "messages": len(topic.messages),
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