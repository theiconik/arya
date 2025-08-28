"""Exception classes for the Arya pub-sub system."""

from .base import (
    AryaException,
    AryaValidationError,
    AryaConfigurationError
)
from .pubsub import (
    TopicNotFoundException,
    TopicAlreadyExistsException,
    SubscriptionException,
    PublishException,
    MessageQueueFullException
)
from .websocket import (
    WebSocketConnectionError,
    WebSocketMessageError,
    ClientDisconnectedError,
    SlowConsumerError
)

__all__ = [
    # Base exceptions
    "AryaException",
    "AryaValidationError", 
    "AryaConfigurationError",
    # Pub-sub exceptions
    "TopicNotFoundException",
    "TopicAlreadyExistsException",
    "SubscriptionException",
    "PublishException",
    "MessageQueueFullException",
    # WebSocket exceptions
    "WebSocketConnectionError",
    "WebSocketMessageError",
    "ClientDisconnectedError",
    "SlowConsumerError"
]