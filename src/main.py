"""
Main entry point for the Arya pub-sub system.
Enhanced with better configuration and monitoring.
"""

import uvicorn
from arya.api.main import create_app
from arya.config.settings import get_settings
from arya.utils.logging import setup_logging, get_logger

def main():
    """Main function to start the Arya pub-sub system."""
    # Get settings
    settings = get_settings()
    
    # Setup logging
    setup_logging(
        level=settings.log_level,
        enable_structured=settings.enable_structured_logging,
        log_format=settings.log_format
    )
    
    # Get logger
    logger = get_logger(__name__)
    
    # Create app
    app = create_app()
    
    # Log startup information
    logger.info(
        f"Starting {settings.app_name} in {'development' if settings.reload else 'production'} mode",
        extra={
            'extra_data': {
                'host': settings.host,
                'port': settings.port,
                'reload': settings.reload,
                'log_level': settings.log_level
            }
        }
    )
    
    # Start server
    uvicorn.run(
        app,
        host=settings.host,
        port=settings.port,
        reload=settings.reload,
        log_level=settings.log_level.lower(),
        access_log=True
    )

if __name__ == "__main__":
    main()