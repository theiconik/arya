"""
WebSocket connection manager for the Arya pub-sub system.
Handles individual WebSocket connections, message parsing, and broadcasting.
"""

import asyncio
import json
import logging
from typing import Dict, Optional, Union
from uuid import uuid4

from fastapi import WebSocket, WebSocketDisconnect
from pydantic import ValidationError

from models import (
    WebSocketRequest, SubscribeRequest, UnsubscribeRequest, 
    PublishRequest, PingRequest, AckResponse, EventResponse, 
    ErrorResponse, PongResponse, InfoResponse, ErrorCodes, Message
)
from pubsub import get_pubsub_manager

# Configure logging
logger = logging.getLogger(__name__)


class WebSocketManager:
    """
    Manages individual WebSocket connections with heartbeat, message routing, and error handling.
    """
    
    def __init__(self, websocket: WebSocket):
        self.websocket = websocket
        self.connection_id = str(uuid4())
        self.client_id: Optional[str] = None
        self.is_connected = False
        self.message_queue = asyncio.Queue(maxsize=100)  # Bounded queue for backpressure
        self.pubsub_manager = get_pubsub_manager()
        self.heartbeat_task: Optional[asyncio.Task] = None
        self.sender_task: Optional[asyncio.Task] = None
        
        logger.info(f"WebSocket manager created for connection {self.connection_id}")
    
    async def connect(self) -> None:
        """Accept WebSocket connection and start background tasks."""
        try:
            await self.websocket.accept()
            self.is_connected = True
            
            # Start background tasks
            self.heartbeat_task = asyncio.create_task(self._heartbeat_loop())
            self.sender_task = asyncio.create_task(self._sender_loop())
            
            logger.info(f"WebSocket connection {self.connection_id} established")
            
            # Send welcome message
            await self._send_response(InfoResponse(
                msg=f"Connected to Arya pub-sub system. Connection ID: {self.connection_id}"
            ))
            
        except Exception as e:
            logger.error(f"Failed to establish WebSocket connection {self.connection_id}: {e}")
            self.is_connected = False
            raise
    
    async def disconnect(self) -> None:
        """Clean up connection and unsubscribe from all topics."""
        if not self.is_connected:
            return
        
        self.is_connected = False
        
        # Cancel background tasks
        if self.heartbeat_task:
            self.heartbeat_task.cancel()
        if self.sender_task:
            self.sender_task.cancel()
        
        # Unsubscribe from all topics if client_id is set
        if self.client_id:
            unsubscribed_count = await self.pubsub_manager.unsubscribe_client_from_all(self.client_id)
            logger.info(f"Client {self.client_id} disconnected. Unsubscribed from {unsubscribed_count} topics")
        
        logger.info(f"WebSocket connection {self.connection_id} disconnected")
    
    async def handle_message(self, message: str) -> None:
        """
        Parse and handle incoming WebSocket message.
        
        Args:
            message: Raw JSON message string
        """
        try:
            # Parse JSON
            try:
                data = json.loads(message)
            except json.JSONDecodeError as e:
                logger.warning(f"Invalid JSON from connection {self.connection_id}: {e}")
                await self._send_error(ErrorCodes.BAD_REQUEST, "Invalid JSON format")
                return
            
            # Validate base request structure
            if not isinstance(data, dict) or "type" not in data:
                await self._send_error(ErrorCodes.BAD_REQUEST, "Missing 'type' field in request")
                return
            
            request_type = data.get("type")
            request_id = data.get("request_id")
            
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
                logger.warning(f"Unknown request type '{request_type}' from connection {self.connection_id}")
                await self._send_error(ErrorCodes.BAD_REQUEST, f"Unknown request type: {request_type}", request_id)
        
        except Exception as e:
            logger.error(f"Error handling message from connection {self.connection_id}: {e}")
            await self._send_error(ErrorCodes.INTERNAL_ERROR, "Internal server error")
    
    async def _handle_subscribe(self, data: Dict, request_id: Optional[str]) -> None:
        """Handle subscribe request."""
        try:
            request = SubscribeRequest(**data)
            
            # Set client_id if not already set
            if not self.client_id:
                self.client_id = request.client_id
                logger.debug(f"Set client_id to {self.client_id} for connection {self.connection_id}")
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
                    logger.debug(f"Sending {len(recent_messages)} recent messages to client {self.client_id}")
                    for msg in recent_messages:
                        await self._send_response(EventResponse(
                            topic=request.topic,
                            message=msg
                        ))
                
            except ValueError as e:
                await self._send_error(ErrorCodes.TOPIC_NOT_FOUND, str(e), request_id)
        
        except ValidationError as e:
            logger.warning(f"Invalid subscribe request from connection {self.connection_id}: {e}")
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
            logger.warning(f"Invalid unsubscribe request from connection {self.connection_id}: {e}")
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
                
            except ValueError as e:
                await self._send_error(ErrorCodes.TOPIC_NOT_FOUND, str(e), request_id)
        
        except ValidationError as e:
            logger.warning(f"Invalid publish request from connection {self.connection_id}: {e}")
            await self._send_error(ErrorCodes.BAD_REQUEST, "Invalid publish request format", request_id)
    
    async def _handle_ping(self, data: Dict, request_id: Optional[str]) -> None:
        """Handle ping request."""
        try:
            PingRequest(**data)  # Validate request format
            await self._send_response(PongResponse(request_id=request_id))
        except ValidationError as e:
            logger.warning(f"Invalid ping request from connection {self.connection_id}: {e}")
            await self._send_error(ErrorCodes.BAD_REQUEST, "Invalid ping request format", request_id)
    
    async def _broadcast_message(self, topic: str, message: Message) -> None:
        """
        Broadcast a message to all subscribers of a topic.
        
        Args:
            topic: Topic name
            message: Message to broadcast
        """
        subscribers = await self.pubsub_manager.get_topic_subscribers(topic)
        
        if not subscribers:
            logger.debug(f"No subscribers for topic '{topic}', skipping broadcast")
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
                logger.warning(f"Failed to broadcast to {failed_count}/{len(broadcast_tasks)} subscribers for topic '{topic}'")
            else:
                logger.debug(f"Successfully broadcasted message to {len(broadcast_tasks)} subscribers for topic '{topic}'")
    
    async def _send_to_subscriber(self, websocket: WebSocket, response: EventResponse) -> None:
        """
        Send a message to a specific subscriber with error handling.
        
        Args:
            websocket: Target WebSocket connection
            response: Response to send
        """
        try:
            await websocket.send_text(response.json())
        except Exception as e:
            logger.warning(f"Failed to send message to subscriber: {e}")
            # Note: Connection cleanup will be handled by the subscriber's own WebSocketManager
    
    async def _send_response(self, response: Union[AckResponse, EventResponse, ErrorResponse, PongResponse, InfoResponse]) -> None:
        """
        Send a response through the message queue (non-blocking).
        
        Args:
            response: Response to send
        """
        try:
            self.message_queue.put_nowait(response)
        except asyncio.QueueFull:
            logger.error(f"Message queue full for connection {self.connection_id}. Disconnecting slow consumer.")
            await self._send_error(ErrorCodes.SLOW_CONSUMER, "Client is too slow, disconnecting")
            await self.disconnect()
    
    async def _send_error(self, error_code: str, error_message: str, request_id: Optional[str] = None) -> None:
        """Send an error response."""
        error_response = ErrorResponse.create_error(
            error_code=error_code,
            error_message=error_message,
            request_id=request_id
        )
        await self._send_response(error_response)
    
    async def _sender_loop(self) -> None:
        """Background task to send queued messages."""
        while self.is_connected:
            try:
                # Wait for message with timeout
                response = await asyncio.wait_for(self.message_queue.get(), timeout=1.0)
                
                # Send message
                await self.websocket.send_text(response.json())
                
            except asyncio.TimeoutError:
                # No message to send, continue
                continue
            except WebSocketDisconnect:
                logger.info(f"WebSocket disconnected during send for connection {self.connection_id}")
                break
            except Exception as e:
                logger.error(f"Error in sender loop for connection {self.connection_id}: {e}")
                break
        
        logger.debug(f"Sender loop ended for connection {self.connection_id}")
    
    async def _heartbeat_loop(self) -> None:
        """Background task for heartbeat/keepalive."""
        while self.is_connected:
            try:
                await asyncio.sleep(30)  # Send ping every 30 seconds
                
                if self.is_connected:
                    # Send ping through queue to avoid blocking
                    ping_response = InfoResponse(msg="heartbeat")
                    await self._send_response(ping_response)
                    
            except Exception as e:
                logger.error(f"Error in heartbeat loop for connection {self.connection_id}: {e}")
                break
        
        logger.debug(f"Heartbeat loop ended for connection {self.connection_id}")


async def send_topic_deletion_notice(topic_name: str) -> None:
    """Send topic deletion notice to all connected WebSocket clients."""
    from pubsub import get_pubsub_manager
    
    # This is a simplified version - in a production system, you'd track all connections
    # For now, we'll add the info message structure for topic deletion
    logger.info(f"Topic '{topic_name}' has been deleted")


async def handle_websocket_connection(websocket: WebSocket) -> None:
    """
    Handle a WebSocket connection lifecycle.
    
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
                # Receive message
                message = await websocket.receive_text()
                
                # Handle message
                await manager.handle_message(message)
                
            except WebSocketDisconnect:
                logger.info(f"WebSocket client disconnected: {manager.connection_id}")
                break
            except Exception as e:
                logger.error(f"Error in WebSocket message loop for {manager.connection_id}: {e}")
                break
    
    except Exception as e:
        logger.error(f"Error in WebSocket connection handler: {e}")
    
    finally:
        # Clean up connection
        await manager.disconnect()