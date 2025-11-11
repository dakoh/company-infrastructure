# SmartDoc-AI/src/ocr-processor/main.py

"""
OCR Processor - SmartDoc-AI Microservice
Updated for centralized infrastructure and LLM Parser compatibility.
PEP 8 compliant with comprehensive error handling.
"""

import asyncio
import signal
import sys
from contextlib import asynccontextmanager
from typing import Dict, Any

import uvicorn
from fastapi import FastAPI, HTTPException, status

from shared_lib.custom_logging.structured_logger import get_logger
from shared_lib.error_handling.error_handler import ErrorHandler, ErrorContext
from services.ocr_processor import OCRProcessorService, get_ocr_processor_service
from config.settings import get_settings


# Global service instance
ocr_processor: OCRProcessorService = None
logger = get_logger("ocr-processor-main")
error_handler = ErrorHandler("ocr-processor-main", logger)
settings = get_settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage application startup and shutdown events."""
    global ocr_processor

    logger.info(
        "Starting OCR Processor Service",
        process="startup",
        version="1.0.0"
    )

    try:
        # Initialize OCR Processor Service
        ocr_processor = get_ocr_processor_service()

        # Start the service
        await ocr_processor.start()

        logger.info(
            "OCR Processor Service started successfully",
            process="startup",
            status="running",
            kafka_bootstrap_servers=settings.kafka_bootstrap_servers,
            input_topic=settings.kafka_input_topic,
            output_topic=settings.kafka_output_topic,
            consumer_group=settings.kafka_consumer_group
        )

        yield  # Application runs here

    except Exception as error:
        logger.critical(
            "Failed to start OCR Processor Service",
            process="startup",
            error=str(error),
            status="failed"
        )
        raise

    finally:
        # Shutdown
        logger.info(
            "Shutting down OCR Processor Service",
            process="shutdown"
        )

        if ocr_processor:
            await ocr_processor.stop()

        logger.info(
            "OCR Processor Service shutdown completed",
            process="shutdown",
            status="stopped"
        )


# Create FastAPI application
app = FastAPI(
    title="SmartDoc-AI OCR Processor",
    description="Microservice for OCR processing in SmartDoc-AI pipeline with central Kafka infrastructure",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc"
)


@app.get("/")
async def root():
    """Root endpoint with service information."""
    return {
        "service": "SmartDoc-AI OCR Processor",
        "version": "1.0.0",
        "status": "running",
        "infrastructure": {
            "kafka_cluster": settings.kafka_bootstrap_servers,
            "input_topic": settings.kafka_input_topic,
            "output_topic": settings.kafka_output_topic,
            "consumer_group": settings.kafka_consumer_group
        },
        "endpoints": {
            "health": "/health",
            "status": "/status",
            "metrics": "/metrics",
            "docs": "/docs"
        }
    }


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    try:
        status_info = {
            "status": "healthy",
            "service": "ocr-processor",
            "version": "1.0.0",
            "timestamp": asyncio.get_event_loop().time(),
            "details": {}
        }

        if ocr_processor and ocr_processor.is_running:
            status_info["details"]["ocr_processor"] = "running"
            
            # Check Kafka connectivity
            kafka_status = ocr_processor.kafka_service.get_status() if ocr_processor.kafka_service else {}
            if kafka_status.get("kafka_consumer", {}).get("connected"):
                status_info["details"]["kafka_consumer"] = "connected"
            else:
                status_info["details"]["kafka_consumer"] = "disconnected"
                status_info["status"] = "degraded"
                
            status_info["details"]["ocr_engine"] = "available"
        else:
            status_info["status"] = "unhealthy"
            status_info["details"]["ocr_processor"] = "not_initialized"

        return status_info

    except Exception as error:
        error_context = ErrorContext(processing_stage="health_check")
        error_handler.handle_error(error, error_context)

        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service unhealthy"
        )


@app.get("/status")
async def service_status():
    """Detailed service status endpoint."""
    if not ocr_processor:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )

    try:
        status_info = await ocr_processor.get_status()
        return status_info

    except Exception as error:
        error_context = ErrorContext(processing_stage="status_check")
        error_handler.handle_error(error, error_context)

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to get service status"
        )


@app.get("/metrics")
async def service_metrics():
    """Service metrics endpoint."""
    if not ocr_processor:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )

    try:
        status_info = await ocr_processor.get_status()
        
        metrics = {
            "timestamp": asyncio.get_event_loop().time(),
            "ocr_processor": status_info.get("ocr_processor", {}),
            "kafka_service": status_info.get("kafka_service", {}),
            "infrastructure": status_info.get("infrastructure", {})
        }
        
        return metrics

    except Exception as error:
        error_context = ErrorContext(processing_stage="metrics_collection")
        error_handler.handle_error(error, error_context)

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to collect metrics"
        )


@app.post("/process-file")
async def process_file_directly(file_data: Dict[str, Any]):
    """
    Process a file directly via API (for testing and debugging).
    
    Body example:
    {
        "file_id": "test-123",
        "file_path": "/data/smartdoc/input/test.pdf",
        "filename": "test.pdf",
        "document_type": "invoice"
    }
    """
    global ocr_processor

    if not ocr_processor:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )

    try:
        # Validate required fields
        required_fields = ["file_id", "file_path"]
        for field in required_fields:
            if field not in file_data:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Missing required field: {field}"
                )

        # Simulate Kafka message processing
        await ocr_processor._process_message(file_data)

        logger.info(
            "File processed via direct API",
            file_id=file_data.get("file_id"),
            filename=file_data.get("filename", "unknown")
        )

        return {
            "status": "processing_started",
            "file_id": file_data.get("file_id"),
            "message": "File processing initiated via API"
        }

    except Exception as error:
        error_context = ErrorContext(
            file_id=file_data.get("file_id", "unknown"),
            processing_stage="direct_api_processing"
        )
        error_handler.handle_error(error, error_context)

        logger.error(
            "Direct file processing failed",
            file_id=file_data.get("file_id", "unknown"),
            error=str(error)
        )

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"File processing failed: {str(error)}"
        )


def setup_signal_handlers():
    """Setup signal handlers for graceful shutdown."""
    def signal_handler(sig, frame):
        logger.info(
            f"Received signal {sig}, initiating graceful shutdown",
            process="signal_handler",
            signal=sig,
            signal_name=signal.Signals(sig).name
        )
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)


def main():
    """Main application entry point."""
    setup_signal_handlers()

    logger.info(
        "Starting OCR Processor HTTP Server",
        process="main",
        host=settings.host,
        port=settings.port,
        log_level=settings.log_level,
        kafka_bootstrap_servers=settings.kafka_bootstrap_servers
    )

    # Start Uvicorn server
    uvicorn.run(
        "main:app",
        host=settings.host,
        port=settings.port,
        reload=settings.reload,
        log_level=settings.log_level.lower(),
        access_log=False,  # We use structured logging
        proxy_headers=True
    )


# Error handlers
@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    """Global exception handler."""
    logger.error(
        "Unhandled exception in API",
        path=request.url.path,
        method=request.method,
        error=str(exc),
        error_type=type(exc).__name__
    )
    
    return {
        "detail": "Internal server error",
        "error_type": type(exc).__name__
    }


if __name__ == "__main__":
    main()