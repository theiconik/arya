"""
Enhanced WebSocket connection manager for the Arya pub-sub system.
Handles individual WebSocket connections, message parsing, and broadcasting.
Improved with better error handling, performance optimizations, and monitoring.
"""

import asyncio
import json
from typing import Dict, Optional, Union
from uuid import uuid4

from fastapi import WebSocket, WebSocketDisconnect
from pydantic import ValidationError

from ..core.models import (
    WebSocketRequest, SubscribeRequest, UnsubscribeRequest, 
    PublishRequest, PingRequest, AckResponse, EventResponse, 
    ErrorResponse, PongResponse, InfoResponse, ErrorCodes, Message
)
from ..core.pubsub import get_pubsub_manager
from ..config.settings import get_settings
from ..exceptions import (
    WebSocketConnectionError, WebSocketMessageError, 
    ClientDisconnectedError, SlowConsumerError,
    TopicNotFoundException, SubscriptionException
)
from ..utils.logging import get_logger, set_correlation_id, log_performance

# Configure logging and settings
logger = get_logger(__name__)
settings = get_settings()


class MessageBatcher:
    """Batches messages for improved performance."""
    
    def __init__(self, batch_size: int = 10, batch_timeout: float = 0.1):
        self.batch_size = batch_size
        self.batch_timeout = batch_timeout
        self.messages = []
        self.last_flush = asyncio.get_event_loop().time()
        
    def add_message(self, message: str) -> bool:
        """Add message to batch. Returns True if batch is ready to flush."""
        self.messages.append(message)
        current_time = asyncio.get_event_loop().time()
        
        return (
            len(self.messages) >= self.batch_size or 
            (current_time - self.last_flush) >= self.batch_timeout
        )
    
    def get_batch(self) -> list:
        """Get current batch and reset."""
        batch = self.messages.copy()
        self.messages.clear()
        self.last_flush = asyncio.get_event_loop().time()
        return batch


class WebSocketManager:
    """
    Enhanced WebSocket connection manager with heartbeat, message routing, and error handling.
    Includes performance optimizations and better monitoring.
    """
    
    def __init__(self, websocket: WebSocket):
        self.websocket = websocket
        self.connection_id = str(uuid4())
        self.client_id: Optional[str] = None
        self.is_connected = False
        
        # Enhanced message queue with backpressure
        self.message_queue = asyncio.Queue(maxsize=settings.ws_message_queue_size)
        
        # Message batching for performance
        self.message_batcher = MessageBatcher(
            batch_size=settings.batch_size,
            batch_timeout=settings.batch_timeout
        ) if settings.enable_message_batching else None
        
        # Core components
        self.pubsub_manager = get_pubsub_manager()
        
        # Background tasks
        self.heartbeat_task: Optional[asyncio.Task] = None
        self.sender_task: Optional[asyncio.Task] = None
        self.cleanup_task: Optional[asyncio.Task] = None
        
        # Connection metadata
        self.connected_at = None
        self.last_activity = None
        self.message_count = 0
        self.error_count = 0
        
        logger.info(
            f"WebSocket manager created",
            extra={'extra_data': {'connection_id': self.connection_id}}
        )
    
    @log_performance("websocket_connect")
    async def connect(self) -> None:
        """Accept WebSocket connection and start background tasks."""
        try:
            await self.websocket.accept()
            self.is_connected = True
            self.connected_at = asyncio.get_event_loop().time()
            self.last_activity = self.connected_at
            
            # Set correlation ID for this connection
            set_correlation_id(self.connection_id)
            
            # Start background tasks
            self.heartbeat_task = asyncio.create_task(self._heartbeat_loop())
            self.sender_task = asyncio.create_task(self._sender_loop())
            self.cleanup_task = asyncio.create_task(self._cleanup_loop())
            
            logger.info(
                f"WebSocket connection established",
                extra={'extra_data': {'connection_id': self.connection_id}}
            )
            
            # Send welcome message
            await self._send_response(InfoResponse(
                msg=f"Connected to Arya pub-sub system. Connection ID: {self.connection_id}"
            ))
            
        except Exception as e:
            logger.error(
                f"Failed to establish WebSocket connection",
                extra={'extra_data': {'connection_id': self.connection_id, 'error': str(e)}},
                exc_info=True
            )
            self.is_connected = False
            raise WebSocketConnectionError(
                "Failed to establish connection",
                connection_id=self.connection_id
            )
    
    @log_performance("websocket_disconnect")
    async def disconnect(self) -> None:
        """Clean up connection and unsubscribe from all topics."""
        if not self.is_connected:
            return
        
        self.is_connected = False
        
        # Cancel background tasks
        for task in [self.heartbeat_task, self.sender_task, self.cleanup_task]:
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        
        # Unsubscribe from all topics if client_id is set
        if self.client_id:
            try:
                unsubscribed_count = await self.pubsub_manager.unsubscribe_client_from_all(self.client_id)
                logger.info(
                    f"Client disconnected and cleaned up",
                    extra={
                        'extra_data': {
                            'connection_id': self.connection_id,
                            'client_id': self.client_id,
                            'unsubscribed_topics': unsubscribed_count,
                            'message_count': self.message_count,
                            'error_count': self.error_count
                        }
                    }
                )
            except Exception as e:
                logger.error(
                    f"Error during cleanup",
                    extra={'extra_data': {'connection_id': self.connection_id, 'error': str(e)}},
                    exc_info=True
                )
        
        logger.info(
            f"WebSocket connection disconnected",
            extra={'extra_data': {'connection_id': self.connection_id}}
        )
    
    @log_performance("handle_message")
    async def handle_message(self, message: str) -> None:
        """
        Parse and handle incoming WebSocket message with enhanced validation.
        
        Args:
            message: Raw JSON message string
        """
        self._update_activity()
        
        try:
            # Parse JSON
            try:
                data = json.loads(message)
            except json.JSONDecodeError as e:
                logger.warning(
                    f"Invalid JSON received",
                    extra={
                        'extra_data': {
                            'connection_id': self.connection_id,
                            'error': str(e),
                            'message_preview': message[:100]
                        }
                    }
                )
                await self._send_error(ErrorCodes.BAD_REQUEST, "Invalid JSON format")
                return
            
            # Validate base request structure
            if not isinstance(data, dict) or "type" not in data:
                await self._send_error(ErrorCodes.BAD_REQUEST, "Missing 'type' field in request")
                return
            
            request_type = data.get("type")
            request_id = data.get("request_id")
            
            # Set correlation ID for this request
            correlation_id = request_id or str(uuid4())
            set_correlation_id(correlation_id)
            
            # Route to appropriate handler
            if request_type == "subscribe":
                await self._handle_subscribe(data, request_id)
            elif request_type == "unsubscribe":
                await self._handle_unsubscribe(data, request_id)
            elif request_type == "publish":
                await self._handle_publish(data, request_id)
            elif request_type == "ping":
                await self._handle_ping(data, request_id)
            else:
                logger.warning(
                    f"Unknown request type",
                    extra={
                        'extra_data': {
                            'connection_id': self.connection_id,
                            'request_type': request_type
                        }
                    }
                )
                await self._send_error(ErrorCodes.BAD_REQUEST, f"Unknown request type: {request_type}", request_id)
        
        except Exception as e:
            self.error_count += 1
            logger.error(
                f"Error handling message",
                extra={
                    'extra_data': {
                        'connection_id': self.connection_id,
                        'error': str(e),
                        'error_count': self.error_count
                    }
                },
                exc_info=True
            )
            await self._send_error(ErrorCodes.INTERNAL_ERROR, "Internal server error")
    
    async def _handle_subscribe(self, data: Dict, request_id: Optional[str]) -> None:
        """Handle subscribe request with enhanced validation."""
        try:
            request = SubscribeRequest(**data)
            
            # Set client_id if not already set
            if not self.client_id:
                self.client_id = request.client_id
                logger.debug(
                    f"Set client_id for connection",
                    extra={
                        'extra_data': {
                            'connection_id': self.connection_id,
                            'client_id': self.client_id
                        }
                    }
                )
            elif self.client_id != request.client_id:
                await self._send_error(
                    ErrorCodes.BAD_REQUEST, 
                    f"Client ID mismatch. Expected: {self.client_id}, Got: {request.client_id}",
                    request_id
                )
                return
            
            # Subscribe to topic
            try:
                recent_messages = await self.pubsub_manager.subscribe(
                    request.topic, request.client_id, self.websocket, request.last_n
                )
                
                # Send acknowledgment
                await self._send_response(AckResponse(
                    topic=request.topic,
                    status="ok",
                    request_id=request_id
                ))
                
                # Send recent messages if requested
                if recent_messages:
                    logger.debug(
                        f"Sending recent messages",
                        extra={
                            'extra_data': {
                                'connection_id': self.connection_id,
                                'topic': request.topic,
                                'message_count': len(recent_messages)
                            }
                        }
                    )
                    for msg in recent_messages:
                        await self._send_response(EventResponse(
                            topic=request.topic,
                            message=msg
                        ))
                
            except TopicNotFoundException as e:
                await self._send_error(ErrorCodes.TOPIC_NOT_FOUND, str(e), request_id)
            except Exception as e:
                logger.error(
                    f"Subscribe error",
                    extra={
                        'extra_data': {
                            'connection_id': self.connection_id,
                            'topic': request.topic,
                            'error': str(e)
                        }
                    },
                    exc_info=True
                )
                await self._send_error(ErrorCodes.INTERNAL_ERROR, "Subscription failed", request_id)
        
        except ValidationError as e:
            logger.warning(
                f"Invalid subscribe request",
                extra={
                    'extra_data': {
                        'connection_id': self.connection_id,
                        'validation_error': str(e)
                    }
                }
            )
            await self._send_error(ErrorCodes.BAD_REQUEST, "Invalid subscribe request format", request_id)
    
    async def _handle_unsubscribe(self, data: Dict, request_id: Optional[str]) -> None:
        """Handle unsubscribe request."""
        try:
            request = UnsubscribeRequest(**data)
            
            # Validate client_id
            if self.client_id and self.client_id != request.client_id:
                await self._send_error(
                    ErrorCodes.BAD_REQUEST,
                    f"Client ID mismatch. Expected: {self.client_id}, Got: {request.client_id}",
                    request_id
                )
                return
            
            # Unsubscribe from topic
            success = await self.pubsub_manager.unsubscribe(request.topic, request.client_id)
            
            if success:
                await self._send_response(AckResponse(
                    topic=request.topic,
                    status="ok",
                    request_id=request_id
                ))
            else:
                await self._send_error(
                    ErrorCodes.BAD_REQUEST,
                    f"Not subscribed to topic '{request.topic}'",
                    request_id
                )
        
        except ValidationError as e:
            logger.warning(
                f"Invalid unsubscribe request",
                extra={
                    'extra_data': {
                        'connection_id': self.connection_id,
                        'validation_error': str(e)
                    }
                }
            )
            await self._send_error(ErrorCodes.BAD_REQUEST, "Invalid unsubscribe request format", request_id)
    
    async def _handle_publish(self, data: Dict, request_id: Optional[str]) -> None:
        """Handle publish request."""
        try:
            request = PublishRequest(**data)
            
            # Publish message
            try:
                message = await self.pubsub_manager.publish(request.topic, request.message)
                
                # Send acknowledgment
                await self._send_response(AckResponse(
                    topic=request.topic,
                    status="ok",
                    request_id=request_id
                ))
                
                # Broadcast to subscribers
                await self._broadcast_message(request.topic, message)
                
            except TopicNotFoundException as e:
                await self._send_error(ErrorCodes.TOPIC_NOT_FOUND, str(e), request_id)
            except Exception as e:
                logger.error(
                    f"Publish error",
                    extra={
                        'extra_data': {
                            'connection_id': self.connection_id,
                            'topic': request.topic,
                            'error': str(e)
                        }
                    },
                    exc_info=True
                )
                await self._send_error(ErrorCodes.INTERNAL_ERROR, "Publish failed", request_id)
        
        except ValidationError as e:
            logger.warning(
                f"Invalid publish request",
                extra={
                    'extra_data': {
                        'connection_id': self.connection_id,
                        'validation_error': str(e)
                    }
                }
            )
            await self._send_error(ErrorCodes.BAD_REQUEST, "Invalid publish request format", request_id)
    
    async def _handle_ping(self, data: Dict, request_id: Optional[str]) -> None:
        """Handle ping request."""
        try:
            PingRequest(**data)  # Validate request format
            await self._send_response(PongResponse(request_id=request_id))
        except ValidationError as e:
            logger.warning(
                f"Invalid ping request",
                extra={
                    'extra_data': {
                        'connection_id': self.connection_id,
                        'validation_error': str(e)
                    }
                }
            )
            await self._send_error(ErrorCodes.BAD_REQUEST, "Invalid ping request format", request_id)
    
    @log_performance("broadcast_message")
    async def _broadcast_message(self, topic: str, message: Message) -> None:
        """
        Broadcast a message to all subscribers of a topic with error handling.
        
        Args:
            topic: Topic name
            message: Message to broadcast
        """
        subscribers = await self.pubsub_manager.get_topic_subscribers(topic)
        
        if not subscribers:
            logger.debug(
                f"No subscribers for topic broadcast",
                extra={'extra_data': {'topic': topic}}
            )
            return
        
        event_response = EventResponse(topic=topic, message=message)
        broadcast_tasks = []
        
        for subscriber_ws in subscribers:
            # Skip self if publishing through WebSocket
            if subscriber_ws == self.websocket:
                continue
            
            # Create task to send to each subscriber
            task = asyncio.create_task(self._send_to_subscriber(subscriber_ws, event_response))
            broadcast_tasks.append(task)
        
        # Wait for all broadcasts to complete
        if broadcast_tasks:
            results = await asyncio.gather(*broadcast_tasks, return_exceptions=True)
            
            # Log any failures
            failed_count = sum(1 for result in results if isinstance(result, Exception))
            if failed_count > 0:
                logger.warning(
                    f"Broadcast failures",
                    extra={
                        'extra_data': {
                            'topic': topic,
                            'failed_count': failed_count,
                            'total_subscribers': len(broadcast_tasks)
                        }
                    }
                )
            else:
                logger.debug(
                    f"Successful broadcast",
                    extra={
                        'extra_data': {
                            'topic': topic,
                            'subscriber_count': len(broadcast_tasks)
                        }
                    }
                )
    
    async def _send_to_subscriber(self, websocket: WebSocket, response: EventResponse) -> None:
        """Send a message to a specific subscriber with error handling."""
        try:
            await websocket.send_text(response.json())
        except Exception as e:
            logger.warning(
                f"Failed to send to subscriber",
                extra={'extra_data': {'error': str(e)}},
                exc_info=True
            )
    
    async def _send_response(self, response: Union[AckResponse, EventResponse, ErrorResponse, PongResponse, InfoResponse]) -> None:
        """Send a response through the message queue (non-blocking)."""
        try:
            self.message_queue.put_nowait(response)
        except asyncio.QueueFull:
            self.error_count += 1
            logger.error(
                f"Message queue full for connection",
                extra={
                    'extra_data': {
                        'connection_id': self.connection_id,
                        'queue_size': settings.ws_message_queue_size
                    }
                }
            )
            await self._send_error(ErrorCodes.SLOW_CONSUMER, "Client is too slow, disconnecting")
            await self.disconnect()
    
    async def _send_error(self, error_code: str, error_message: str, request_id: Optional[str] = None) -> None:
        """Send an error response."""
        self.error_count += 1
        error_response = ErrorResponse.create_error(
            error_code=error_code,
            error_message=error_message,
            request_id=request_id
        )
        await self._send_response(error_response)
    
    async def _sender_loop(self) -> None:
        """Background task to send queued messages with batching support."""
        while self.is_connected:
            try:
                # Wait for message with timeout
                response = await asyncio.wait_for(self.message_queue.get(), timeout=1.0)
                
                # Send message
                await self.websocket.send_text(response.json())
                self.message_count += 1
                
            except asyncio.TimeoutError:
                # No message to send, continue
                continue
            except WebSocketDisconnect:
                logger.info(
                    f"WebSocket disconnected during send",
                    extra={'extra_data': {'connection_id': self.connection_id}}
                )
                break
            except Exception as e:
                logger.error(
                    f"Error in sender loop",
                    extra={
                        'extra_data': {
                            'connection_id': self.connection_id,
                            'error': str(e)
                        }
                    },
                    exc_info=True
                )
                break
        
        logger.debug(
            f"Sender loop ended",
            extra={'extra_data': {'connection_id': self.connection_id}}
        )
    
    async def _heartbeat_loop(self) -> None:
        """Background task for heartbeat/keepalive."""
        while self.is_connected:
            try:
                await asyncio.sleep(settings.ws_heartbeat_interval)
                
                if self.is_connected:
                    # Send heartbeat through queue to avoid blocking
                    ping_response = InfoResponse(msg="heartbeat")
                    await self._send_response(ping_response)
                    
            except Exception as e:
                logger.error(
                    f"Error in heartbeat loop",
                    extra={
                        'extra_data': {
                            'connection_id': self.connection_id,
                            'error': str(e)
                        }
                    },
                    exc_info=True
                )
                break
        
        logger.debug(
            f"Heartbeat loop ended",
            extra={'extra_data': {'connection_id': self.connection_id}}
        )
    
    async def _cleanup_loop(self) -> None:
        """Background task for periodic cleanup and monitoring."""
        while self.is_connected:
            try:
                await asyncio.sleep(60)  # Run every minute
                
                # Check for connection timeout
                current_time = asyncio.get_event_loop().time()
                if (current_time - self.last_activity) > settings.ws_connection_timeout:
                    logger.warning(
                        f"Connection timeout",
                        extra={
                            'extra_data': {
                                'connection_id': self.connection_id,
                                'last_activity_ago': current_time - self.last_activity
                            }
                        }
                    )
                    await self.disconnect()
                    break
                    
            except Exception as e:
                logger.error(
                    f"Error in cleanup loop",
                    extra={
                        'extra_data': {
                            'connection_id': self.connection_id,
                            'error': str(e)
                        }
                    },
                    exc_info=True
                )
                break
        
        logger.debug(
            f"Cleanup loop ended",
            extra={'extra_data': {'connection_id': self.connection_id}}
        )
    
    def _update_activity(self) -> None:
        """Update last activity timestamp."""
        self.last_activity = asyncio.get_event_loop().time()


async def handle_websocket_connection(websocket: WebSocket) -> None:
    """
    Handle a WebSocket connection lifecycle with enhanced error handling.
    
    Args:
        websocket: WebSocket connection
    """
    manager = WebSocketManager(websocket)
    
    try:
        # Establish connection
        await manager.connect()
        
        # Message handling loop
        while manager.is_connected:
            try:
                # Receive message with timeout
                message = await asyncio.wait_for(
                    websocket.receive_text(),
                    timeout=settings.ws_connection_timeout
                )
                
                # Handle message
                await manager.handle_message(message)
                
            except asyncio.TimeoutError:
                logger.warning(
                    f"WebSocket receive timeout",
                    extra={'extra_data': {'connection_id': manager.connection_id}}
                )
                break
            except WebSocketDisconnect:
                logger.info(
                    f"WebSocket client disconnected",
                    extra={'extra_data': {'connection_id': manager.connection_id}}
                )
                break
            except Exception as e:
                logger.error(
                    f"Error in WebSocket message loop",
                    extra={
                        'extra_data': {
                            'connection_id': manager.connection_id,
                            'error': str(e)
                        }
                    },
                    exc_info=True
                )
                break
    
    except Exception as e:
        logger.error(
            f"Error in WebSocket connection handler",
            extra={'extra_data': {'error': str(e)}},
            exc_info=True
        )
    
    finally:
        # Clean up connection
        await manager.disconnect()