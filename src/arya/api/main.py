"""
Enhanced FastAPI application for the Arya pub-sub system.
Provides REST API endpoints and WebSocket connections for pub-sub functionality.
Improved with better configuration, monitoring, and error handling.
"""

import asyncio
import signal
import time
from contextlib import asynccontextmanager
from typing import Dict

from fastapi import FastAPI, HTTPException, WebSocket, status
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware

from ..core.models import (
    TopicCreateRequest, TopicResponse, TopicsListResponse, 
    HealthResponse, StatsResponse, ErrorResponseHTTP
)
from ..core.pubsub import get_pubsub_manager
from ..websocket.handler import handle_websocket_connection
from ..config.settings import get_settings
from ..exceptions import AryaException, TopicAlreadyExistsException, TopicNotFoundException
from ..utils.logging import setup_logging, get_logger, set_correlation_id
from .. import __version__, __description__

# Get settings and setup logging
settings = get_settings()
setup_logging(
    level=settings.log_level,
    enable_structured=settings.enable_structured_logging,
    log_format=settings.log_format
)

logger = get_logger(__name__)

# Application state
app_start_time = time.time()
shutdown_event = asyncio.Event()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Enhanced application lifespan manager for startup and shutdown."""
    # Startup
    logger.info(
        f"Starting {settings.app_name} v{__version__}",
        extra={
            'extra_data': {
                'version': __version__,
                'environment': 'development' if settings.reload else 'production',
                'settings': {
                    'host': settings.host,
                    'port': settings.port,
                    'log_level': settings.log_level,
                    'max_topics': settings.max_topics,
                    'ws_queue_size': settings.ws_message_queue_size
                }
            }
        }
    )
    
    # Setup signal handlers for graceful shutdown
    def signal_handler(signum, frame):
        logger.info(
            f"Received signal {signum}, initiating graceful shutdown",
            extra={'extra_data': {'signal': signum}}
        )
        shutdown_event.set()
    
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)
    
    yield
    
    # Shutdown
    logger.info("Shutting down Arya pub-sub system")
    shutdown_event.set()
    
    # Give some time for cleanup
    await asyncio.sleep(1)
    
    logger.info("Arya pub-sub system shut down complete")


def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""
    
    # Create FastAPI application with enhanced configuration
    app = FastAPI(
        title=settings.app_name,
        description=settings.app_description,
        version=__version__,
        lifespan=lifespan,
        docs_url="/docs" if settings.reload else None,  # Disable docs in production
        redoc_url="/redoc" if settings.reload else None,
    )
    
    # Add CORS middleware if enabled
    if settings.enable_cors:
        origins = settings.cors_origins.split(',') if settings.cors_origins != '*' else ['*']
        app.add_middleware(
            CORSMiddleware,
            allow_origins=origins,
            allow_credentials=True,
            allow_methods=["*"],
            allow_headers=["*"],
        )
    
    # Get pub-sub manager instance
    pubsub_manager = get_pubsub_manager()
    
    @app.middleware("http")
    async def add_correlation_id(request, call_next):
        """Add correlation ID to all HTTP requests."""
        correlation_id = request.headers.get("X-Correlation-ID") or str(time.time()).replace('.', '')
        set_correlation_id(correlation_id)
        
        response = await call_next(request)
        response.headers["X-Correlation-ID"] = correlation_id
        return response
    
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
        client_info = f"{websocket.client.host}:{websocket.client.port}" if websocket.client else "unknown"
        logger.info(
            f"New WebSocket connection attempt",
            extra={'extra_data': {'client': client_info}}
        )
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
            400: If validation fails
        """
        logger.info(
            f"Creating topic",
            extra={'extra_data': {'topic_name': request.name}}
        )
        
        try:
            success = await pubsub_manager.create_topic(request.name)
            
            if not success:
                logger.warning(
                    f"Topic already exists",
                    extra={'extra_data': {'topic_name': request.name}}
                )
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Topic '{request.name}' already exists"
                )
            
            logger.info(
                f"Successfully created topic",
                extra={'extra_data': {'topic_name': request.name}}
            )
            return TopicResponse(status="created", topic=request.name)
            
        except AryaException as e:
            logger.error(
                f"Failed to create topic",
                extra={'extra_data': {'topic_name': request.name, 'error': str(e)}}
            )
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(e)
            )
    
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
        logger.info(
            f"Deleting topic",
            extra={'extra_data': {'topic_name': name}}
        )
        
        try:
            success = await pubsub_manager.delete_topic(name)
            
            if not success:
                logger.warning(
                    f"Topic not found for deletion",
                    extra={'extra_data': {'topic_name': name}}
                )
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Topic '{name}' not found"
                )
            
            logger.info(
                f"Successfully deleted topic",
                extra={'extra_data': {'topic_name': name}}
            )
            return TopicResponse(status="deleted", topic=name)
            
        except AryaException as e:
            logger.error(
                f"Failed to delete topic",
                extra={'extra_data': {'topic_name': name, 'error': str(e)}}
            )
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(e)
            )
    
    @app.get("/topics", response_model=TopicsListResponse)
    async def list_topics():
        """
        List all topics with subscriber and message counts.
        
        Returns:
            List of topics with metadata
        """
        logger.debug("Listing all topics")
        
        try:
            topics = await pubsub_manager.get_topics()
            
            logger.debug(
                f"Retrieved topics list",
                extra={'extra_data': {'topic_count': len(topics)}}
            )
            return TopicsListResponse(topics=topics)
            
        except Exception as e:
            logger.error(
                f"Failed to list topics",
                extra={'extra_data': {'error': str(e)}},
                exc_info=True
            )
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to retrieve topics"
            )
    
    @app.get("/health", response_model=HealthResponse)
    async def health_check():
        """
        Health check endpoint with system status.
        
        Returns:
            System health information including uptime and counts
        """
        try:
            uptime_sec = int(time.time() - app_start_time)
            stats = await pubsub_manager.get_stats()
            
            health_info = HealthResponse(
                uptime_sec=uptime_sec,
                topics=stats["total_topics"],
                subscribers=stats["total_subscribers"]
            )
            
            logger.debug(
                f"Health check performed",
                extra={
                    'extra_data': {
                        'uptime_sec': uptime_sec,
                        'topics': health_info.topics,
                        'subscribers': health_info.subscribers
                    }
                }
            )
            return health_info
            
        except Exception as e:
            logger.error(
                f"Health check failed",
                extra={'extra_data': {'error': str(e)}},
                exc_info=True
            )
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Health check failed"
            )
    
    @app.get("/stats", response_model=StatsResponse)
    async def get_stats():
        """
        Get detailed system statistics.
        
        Returns:
            Per-topic statistics including message and subscriber counts
        """
        logger.debug("Getting system statistics")
        
        try:
            stats = await pubsub_manager.get_stats()
            
            logger.debug(
                f"Retrieved system statistics",
                extra={
                    'extra_data': {
                        'total_topics': stats.get('total_topics', 0),
                        'total_subscribers': stats.get('total_subscribers', 0),
                        'total_messages': stats.get('total_messages_published', 0)
                    }
                }
            )
            
            return StatsResponse(topics=stats["topics"])
            
        except Exception as e:
            logger.error(
                f"Failed to get statistics",
                extra={'extra_data': {'error': str(e)}},
                exc_info=True
            )
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to retrieve statistics"
            )
    
    @app.exception_handler(HTTPException)
    async def http_exception_handler(request, exc: HTTPException):
        """Enhanced HTTP exception handler for consistent error responses."""
        logger.warning(
            f"HTTP exception occurred",
            extra={
                'extra_data': {
                    'status_code': exc.status_code,
                    'detail': exc.detail,
                    'path': str(request.url)
                }
            }
        )
        
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": exc.detail}
        )
    
    @app.exception_handler(AryaException)
    async def arya_exception_handler(request, exc: AryaException):
        """Handler for Arya-specific exceptions."""
        logger.error(
            f"Arya exception occurred",
            extra={
                'extra_data': {
                    'error_code': exc.error_code,
                    'message': exc.message,
                    'details': exc.details,
                    'correlation_id': exc.correlation_id,
                    'path': str(request.url)
                }
            }
        )
        
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content=exc.to_dict()
        )
    
    @app.exception_handler(Exception)
    async def general_exception_handler(request, exc: Exception):
        """Enhanced general exception handler for unexpected errors."""
        logger.error(
            f"Unexpected error occurred",
            extra={
                'extra_data': {
                    'error_type': type(exc).__name__,
                    'error': str(exc),
                    'path': str(request.url)
                }
            },
            exc_info=True
        )
        
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"error": "Internal server error"}
        )
    
    # Root endpoint for basic info
    @app.get("/")
    async def root():
        """Root endpoint with enhanced system information."""
        try:
            uptime_sec = int(time.time() - app_start_time)
            stats = await pubsub_manager.get_stats()
            
            return {
                "service": settings.app_name,
                "version": __version__,
                "description": settings.app_description,
                "status": "running",
                "uptime_sec": uptime_sec,
                "topics": stats["total_topics"],
                "subscribers": stats["total_subscribers"],
                "total_messages_published": stats["total_messages_published"],
                "endpoints": {
                    "websocket": "/ws",
                    "health": "/health",
                    "stats": "/stats",
                    "topics": "/topics",
                    "docs": "/docs" if settings.reload else None
                },
                "configuration": {
                    "max_topics": settings.max_topics,
                    "ws_queue_size": settings.ws_message_queue_size,
                    "heartbeat_interval": settings.ws_heartbeat_interval,
                    "message_batching": settings.enable_message_batching
                }
            }
            
        except Exception as e:
            logger.error(
                f"Root endpoint error",
                extra={'extra_data': {'error': str(e)}},
                exc_info=True
            )
            return {
                "service": settings.app_name,
                "version": __version__,
                "status": "error",
                "error": "Failed to retrieve system information"
            }
    
    return app