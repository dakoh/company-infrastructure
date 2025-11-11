# SmartDoc-AI/src/llm-parser/main.py

"""
Main entry point for SmartDoc-AI LLM Parser Service.
Integrates Kafka consumer with LLM orchestrator for document processing.
PEP 8 compliant with comprehensive error handling and graceful shutdown.
"""

import asyncio
import signal
import sys
import logging
from contextlib import asynccontextmanager
from typing import Dict, Any, Optional

from fastapi import FastAPI, HTTPException, status
from fastapi.responses import JSONResponse

from services.kafka_consumer import get_kafka_consumer_service
from services.llm_orchestrator import get_llm_orchestrator, kafka_processor_callback
from config.settings import get_settings
from shared_lib.custom_logging.structured_logger import get_logger
from shared_lib.error_handling.error_handler import ErrorHandler, ErrorContext


logger = get_logger("llm-parser-main")
error_handler = ErrorHandler("llm-parser-main", logger)
settings = get_settings()


class LlmParserService:
    """
    Main LLM Parser Service managing Kafka consumer and LLM orchestrator.
    """
    
    def __init__(self):
        """Initialize LLM parser service."""
        self.kafka_consumer = None
        self.llm_orchestrator = None
        self.is_running = False
        self.health_status = "starting"
        
        logger.info(
            "Initializing LLM Parser Service",
            version="1.0.0",
            kafka_consumer_group=settings.kafka_consumer_group,
            kafka_topics={
                "input": settings.kafka_input_topic,
                "output": settings.kafka_output_topic,
                "error": settings.kafka_error_topic
            }
        )
    
    async def start(self) -> None:
        """Start the LLM parser service."""
        try:
            logger.info("Starting LLM Parser Service...")
            
            # Initialize LLM orchestrator first
            self.llm_orchestrator = await get_llm_orchestrator()
            logger.info("LLM orchestrator initialized successfully")
            
            # Initialize Kafka consumer with orchestrator as processor
            self.kafka_consumer = get_kafka_consumer_service(kafka_processor_callback)
            
            # Start Kafka consumer
            await self.kafka_consumer.start()
            logger.info("Kafka consumer started successfully")
            
            self.is_running = True
            self.health_status = "healthy"
            
            logger.info(
                "LLM Parser Service started successfully",
                status="running",
                kafka_connected=self.kafka_consumer.is_connected,
                orchestrator_initialized=self.llm_orchestrator.is_initialized()
            )
            
        except Exception as error:
            self.health_status = "degraded"
            logger.error(
                "Failed to start LLM Parser Service",
                error=str(error)
            )
            raise
    
    async def stop(self) -> None:
        """Stop the LLM parser service gracefully."""
        logger.info("Stopping LLM Parser Service...")
        
        self.is_running = False
        self.health_status = "stopping"
        
        try:
            if self.kafka_consumer:
                await self.kafka_consumer.stop()
                logger.info("Kafka consumer stopped successfully")
            
            self.health_status = "stopped"
            logger.info("LLM Parser Service stopped successfully")
            
        except Exception as error:
            logger.error(
                "Error during service shutdown",
                error=str(error)
            )
            self.health_status = "error"
    
    def get_status(self) -> Dict[str, Any]:
        """Get comprehensive service status."""
        kafka_status = {}
        orchestrator_status = {}
        
        if self.kafka_consumer:
            kafka_status = self.kafka_consumer.get_status()
        
        if self.llm_orchestrator:
            orchestrator_status = self.llm_orchestrator.get_metrics()
        
        return {
            "service": {
                "name": "llm-parser",
                "version": "1.0.0",
                "status": self.health_status,
                "is_running": self.is_running
            },
            "kafka": kafka_status,
            "orchestrator": orchestrator_status,
            "infrastructure": {
                "kafka_bootstrap_servers": settings.kafka_bootstrap_servers,
                "kafka_consumer_group": settings.kafka_consumer_group,
                "llm_parser_host": settings.llm_parser_host,
                "llm_parser_port": settings.llm_parser_port
            }
        }


# Global service instance
llm_parser_service: Optional[LlmParserService] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Lifespan manager for FastAPI application.
    Handles startup and shutdown events.
    """
    global llm_parser_service
    
    # Startup
    logger.info("Starting LLM Parser Service lifespan...")
    llm_parser_service = LlmParserService()
    
    try:
        await llm_parser_service.start()
        logger.info("LLM Parser Service lifespan started successfully")
        yield
        
    except Exception as error:
        logger.error(
            "Failed to start LLM Parser Service lifespan",
            error=str(error)
        )
        raise
        
    finally:
        # Shutdown
        logger.info("Shutting down LLM Parser Service lifespan...")
        if llm_parser_service:
            await llm_parser_service.stop()
        logger.info("LLM Parser Service lifespan shutdown complete")


# FastAPI application
app = FastAPI(
    title="SmartDoc-AI LLM Parser Service",
    description="Enterprise-grade LLM document parsing service with Kafka integration",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc"
)


# API Routes
@app.get("/")
async def root() -> Dict[str, Any]:
    """Root endpoint with service information."""
    return {
        "service": "SmartDoc-AI LLM Parser",
        "version": "1.0.0",
        "status": "running",
        "documentation": {
            "docs": "/docs",
            "redoc": "/redoc",
            "health": "/health",
            "metrics": "/metrics",
            "status": "/status"
        }
    }


@app.get("/health")
async def health_check() -> Dict[str, Any]:
    """Health check endpoint."""
    global llm_parser_service
    
    if not llm_parser_service:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )
    
    status_info = llm_parser_service.get_status()
    
    # Determine overall health
    overall_health = "healthy"
    if status_info["service"]["status"] != "healthy":
        overall_health = "degraded"
    elif not status_info["kafka"].get("kafka_consumer", {}).get("connected", False):
        overall_health = "degraded"
    
    return {
        "status": overall_health,
        "timestamp": asyncio.get_event_loop().time(),
        "components": {
            "service": status_info["service"]["status"],
            "kafka_consumer": status_info["kafka"].get("kafka_consumer", {}).get("status", "unknown"),
            "kafka_producer": status_info["kafka"].get("kafka_producer", {}).get("status", "unknown"),
            "llm_orchestrator": "healthy" if llm_parser_service.llm_orchestrator else "degraded"
        }
    }


@app.get("/status")
async def detailed_status() -> Dict[str, Any]:
    """Detailed service status endpoint."""
    global llm_parser_service
    
    if not llm_parser_service:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )
    
    return llm_parser_service.get_status()


@app.get("/metrics")
async def service_metrics() -> Dict[str, Any]:
    """Service metrics endpoint."""
    global llm_parser_service
    
    if not llm_parser_service or not llm_parser_service.llm_orchestrator:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )
    
    orchestrator_metrics = llm_parser_service.llm_orchestrator.get_metrics()
    kafka_metrics = {}
    
    if llm_parser_service.kafka_consumer:
        kafka_status = llm_parser_service.kafka_consumer.get_status()
        kafka_metrics = kafka_status.get("metrics", {})
    
    return {
        "timestamp": asyncio.get_event_loop().time(),
        "orchestrator_metrics": orchestrator_metrics,
        "kafka_metrics": kafka_metrics,
        "document_types": llm_parser_service.llm_orchestrator.get_available_document_types()
    }


@app.post("/process-document")
async def process_document_directly(document_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Process a document directly via API (for testing and debugging).
    
    Args:
        document_data: Document data to process
        
    Returns:
        Processing results
    """
    global llm_parser_service
    
    if not llm_parser_service or not llm_parser_service.llm_orchestrator:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )
    
    try:
        result = await llm_parser_service.llm_orchestrator.process_document(document_data)
        
        logger.info(
            "Document processed via direct API",
            file_id=document_data.get("file_id", "unknown"),
            document_type=document_data.get("document_type", "unknown"),
            success=result["success"]
        )
        
        return result
        
    except Exception as error:
        error_context = ErrorContext(
            file_id=document_data.get("file_id", "unknown"),
            processing_stage="direct_api_processing"
        )
        error_handler.handle_error(error, error_context)
        
        logger.error(
            "Direct document processing failed",
            file_id=document_data.get("file_id", "unknown"),
            error=str(error)
        )
        
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Document processing failed: {str(error)}"
        )


@app.get("/document-types")
async def get_available_document_types() -> Dict[str, Any]:
    """Get available document types with processors."""
    global llm_parser_service
    
    if not llm_parser_service or not llm_parser_service.llm_orchestrator:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )
    
    document_types = llm_parser_service.llm_orchestrator.get_available_document_types()
    
    return {
        "available_document_types": document_types,
        "count": len(document_types),
        "timestamp": asyncio.get_event_loop().time()
    }


# Signal handlers for graceful shutdown
def setup_signal_handlers():
    """Setup signal handlers for graceful shutdown."""
    
    def signal_handler(signum, frame):
        logger.info(
            "Received shutdown signal",
            signal=signum,
            signal_name=signal.Signals(signum).name
        )
        asyncio.create_task(shutdown_service())
    
    async def shutdown_service():
        """Shutdown service gracefully."""
        global llm_parser_service
        if llm_parser_service:
            await llm_parser_service.stop()
        sys.exit(0)
    
    # Register signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)


# Error handlers
@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    """Global exception handler."""
    logger.error(
        "Unhandled exception in API",
        path=request.url.path,
        method=request.method,
        error=str(exc)
    )
    
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "detail": "Internal server error",
            "error_type": type(exc).__name__
        }
    )


# Command line execution
async def main():
    """Main entry point for command line execution."""
    logger.info("Starting LLM Parser Service from command line...")
    
    setup_signal_handlers()
    
    service = LlmParserService()
    
    try:
        await service.start()
        logger.info("LLM Parser Service is running. Press Ctrl+C to stop.")
        
        # Keep the service running
        while service.is_running:
            await asyncio.sleep(1)
            
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt, shutting down...")
    except Exception as error:
        logger.error(
            "Service terminated with error",
            error=str(error)
        )
    finally:
        await service.stop()


if __name__ == "__main__":
    # Run the service
    asyncio.run(main())