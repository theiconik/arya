"""
Main FastAPI application for the Arya pub-sub system.
Provides REST API endpoints and WebSocket connections for pub-sub functionality.
"""

import asyncio
import logging
import signal
import time
from contextlib import asynccontextmanager
from typing import Dict

from fastapi import FastAPI, HTTPException, WebSocket, status
from fastapi.responses import JSONResponse

from models import (
    TopicCreateRequest, TopicResponse, TopicsListResponse, 
    HealthResponse, StatsResponse, ErrorResponseHTTP
)
from pubsub import get_pubsub_manager
from websocket_handler import handle_websocket_connection

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Application state
app_start_time = time.time()
shutdown_event = asyncio.Event()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager for startup and shutdown."""
    # Startup
    logger.info("Starting Arya pub-sub system")
    
    # Setup signal handlers for graceful shutdown
    def signal_handler(signum, frame):
        logger.info(f"Received signal {signum}, initiating graceful shutdown")
        shutdown_event.set()
    
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)
    
    yield
    
    # Shutdown
    logger.info("Shutting down Arya pub-sub system")
    shutdown_event.set()
    
    # Give some time for cleanup
    await asyncio.sleep(1)


# Create FastAPI application
app = FastAPI(
    title="Arya Pub-Sub System",
    description="A high-performance WebSocket-based pub-sub system with REST API",
    version="1.0.0",
    lifespan=lifespan
)

# Get pub-sub manager instance
pubsub_manager = get_pubsub_manager()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """
    WebSocket endpoint for pub-sub operations.
    
    Supports:
    - subscribe: Subscribe to a topic
    - unsubscribe: Unsubscribe from a topic  
    - publish: Publish a message to a topic
    - ping: Heartbeat/keepalive
    """
    logger.info(f"New WebSocket connection attempt from {websocket.client}")
    await handle_websocket_connection(websocket)


@app.post("/topics", response_model=TopicResponse, status_code=status.HTTP_201_CREATED)
async def create_topic(request: TopicCreateRequest):
    """
    Create a new topic.
    
    Args:
        request: Topic creation request with name
        
    Returns:
        Success response with topic name
        
    Raises:
        409: If topic already exists
    """
    logger.info(f"Creating topic: '{request.name}'")
    
    success = await pubsub_manager.create_topic(request.name)
    
    if not success:
        logger.warning(f"Topic '{request.name}' already exists")
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Topic '{request.name}' already exists"
        )
    
    logger.info(f"Successfully created topic: '{request.name}'")
    return TopicResponse(status="created", topic=request.name)


@app.delete("/topics/{name}", response_model=TopicResponse)
async def delete_topic(name: str):
    """
    Delete a topic and disconnect all subscribers.
    
    Args:
        name: Topic name to delete
        
    Returns:
        Success response with topic name
        
    Raises:
        404: If topic doesn't exist
    """
    logger.info(f"Deleting topic: '{name}'")
    
    success = await pubsub_manager.delete_topic(name)
    
    if not success:
        logger.warning(f"Topic '{name}' not found for deletion")
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Topic '{name}' not found"
        )
    
    logger.info(f"Successfully deleted topic: '{name}'")
    return TopicResponse(status="deleted", topic=name)


@app.get("/topics", response_model=TopicsListResponse)
async def list_topics():
    """
    List all topics with subscriber and message counts.
    
    Returns:
        List of topics with metadata
    """
    logger.debug("Listing all topics")
    
    topics = await pubsub_manager.get_topics()
    
    logger.debug(f"Found {len(topics)} topics")
    return TopicsListResponse(topics=topics)


@app.get("/health", response_model=HealthResponse)
async def health_check():
    """
    Health check endpoint with system status.
    
    Returns:
        System health information including uptime and counts
    """
    uptime_sec = int(time.time() - app_start_time)
    stats = await pubsub_manager.get_stats()
    
    health_info = HealthResponse(
        uptime_sec=uptime_sec,
        topics=stats["total_topics"],
        subscribers=stats["total_subscribers"]
    )
    
    logger.debug(f"Health check: uptime={uptime_sec}s, topics={health_info.topics}, subscribers={health_info.subscribers}")
    return health_info


@app.get("/stats", response_model=StatsResponse)
async def get_stats():
    """
    Get detailed system statistics.
    
    Returns:
        Per-topic statistics including message and subscriber counts
    """
    logger.debug("Getting system statistics")
    
    stats = await pubsub_manager.get_stats()
    
    return StatsResponse(topics=stats["topics"])


@app.exception_handler(HTTPException)
async def http_exception_handler(request, exc: HTTPException):
    """Custom HTTP exception handler for consistent error responses."""
    logger.warning(f"HTTP exception: {exc.status_code} - {exc.detail}")
    
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.detail}
    )


@app.exception_handler(Exception)
async def general_exception_handler(request, exc: Exception):
    """General exception handler for unexpected errors."""
    logger.error(f"Unexpected error: {exc}", exc_info=True)
    
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"error": "Internal server error"}
    )


# Root endpoint for basic info
@app.get("/")
async def root():
    """Root endpoint with basic system information."""
    uptime_sec = int(time.time() - app_start_time)
    stats = await pubsub_manager.get_stats()
    
    return {
        "service": "Arya Pub-Sub System",
        "version": "1.0.0",
        "status": "running",
        "uptime_sec": uptime_sec,
        "topics": stats["total_topics"],
        "subscribers": stats["total_subscribers"],
        "endpoints": {
            "websocket": "/ws",
            "health": "/health",
            "stats": "/stats",
            "topics": "/topics"
        }
    }


if __name__ == "__main__":
    import uvicorn
    
    logger.info("Starting Arya pub-sub system in development mode")
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )