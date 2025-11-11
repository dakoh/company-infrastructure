# SmartDoc-AI/src/file-ingestor/main.py

"""
File Ingestor Service - SmartDoc-AI Microservice
First service in the pipeline that receives files and routes them to Kafka.
PEP 8 compliant with comprehensive error handling and REST API.
"""

import asyncio
import signal
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Dict, Any, Optional

import uvicorn
from fastapi import FastAPI, HTTPException, status, UploadFile, File, Form
from fastapi.responses import JSONResponse
from aiokafka import AIOKafkaProducer

from shared_lib.custom_logging.structured_logger import get_logger
from shared_lib.error_handling.error_handler import ErrorHandler, ErrorContext
from services.document_router import DocumentRouter, get_document_router
from config.settings import get_settings


# Global service instances
document_router: DocumentRouter = None
kafka_producer: AIOKafkaProducer = None
logger = get_logger("file-ingestor-main")
error_handler = ErrorHandler("file-ingestor-main", logger)
settings = get_settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage application startup and shutdown events."""
    global document_router, kafka_producer

    logger.info(
        "Starting File Ingestor Service",
        process="startup",
        version="1.0.0"
    )

    try:
        # Initialize Kafka producer
        kafka_producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            client_id=settings.kafka_client_id,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            security_protocol=settings.kafka_security_protocol
        )
        
        await kafka_producer.start()
        logger.info(
            "Kafka producer started successfully",
            bootstrap_servers=settings.kafka_bootstrap_servers,
            client_id=settings.kafka_client_id
        )

        # Initialize Document Router
        document_router = get_document_router()
        document_router.set_kafka_producer(kafka_producer)

        logger.info(
            "File Ingestor Service started successfully",
            process="startup",
            status="running",
            kafka_topic=settings.kafka_output_topic,
            max_file_size_mb=settings.max_file_size_mb
        )

        yield  # Application runs here

    except Exception as error:
        logger.critical(
            "Failed to start File Ingestor Service",
            process="startup",
            error=str(error),
            status="failed"
        )
        raise

    finally:
        # Shutdown
        logger.info(
            "Shutting down File Ingestor Service",
            process="shutdown"
        )

        if kafka_producer:
            await kafka_producer.stop()
            logger.info("Kafka producer stopped")

        logger.info(
            "File Ingestor Service shutdown completed",
            process="shutdown",
            status="stopped"
        )


# Create FastAPI application
app = FastAPI(
    title="SmartDoc-AI File Ingestor",
    description="First service in SmartDoc-AI pipeline that receives files and routes them to Kafka",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
    max_upload_size=settings.max_file_size_mb * 1024 * 1024  # Set upload limit
)


@app.get("/")
async def root():
    """Root endpoint with service information."""
    return {
        "service": "SmartDoc-AI File Ingestor",
        "version": "1.0.0",
        "status": "running",
        "pipeline_role": "first_service",
        "infrastructure": {
            "kafka_cluster": settings.kafka_bootstrap_servers,
            "output_topic": settings.kafka_output_topic,
            "max_file_size_mb": settings.max_file_size_mb
        },
        "endpoints": {
            "health": "/health",
            "status": "/status",
            "upload_file": "/upload",
            "ingest_file": "/ingest",
            "docs": "/docs"
        }
    }


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    try:
        status_info = {
            "status": "healthy",
            "service": "file-ingestor",
            "version": "1.0.0",
            "timestamp": asyncio.get_event_loop().time(),
            "details": {}
        }

        # Check Kafka connectivity
        if kafka_producer:
            status_info["details"]["kafka_producer"] = "connected"
        else:
            status_info["details"]["kafka_producer"] = "disconnected"
            status_info["status"] = "degraded"

        # Check document router
        if document_router:
            status_info["details"]["document_router"] = "running"
        else:
            status_info["details"]["document_router"] = "not_initialized"
            status_info["status"] = "degraded"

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
    if not document_router:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )

    try:
        status_info = await document_router.get_status()
        return status_info

    except Exception as error:
        error_context = ErrorContext(processing_stage="status_check")
        error_handler.handle_error(error, error_context)

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to get service status"
        )


@app.post("/upload")
async def upload_file(
    file: UploadFile = File(..., description="File to upload and process"),
    document_type: str = Form("auto", description="Document type (auto for automatic detection)")
):
    """
    Upload a file for processing in the SmartDoc-AI pipeline.
    
    The file will be validated, processed and sent to Kafka for further processing.
    """
    global document_router

    if not document_router:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )

    # Validate file
    if not file.filename:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="No filename provided"
        )

    try:
        # Create temporary file path
        temp_dir = Path(settings.temp_dir)
        temp_dir.mkdir(parents=True, exist_ok=True)
        
        temp_file_path = temp_dir / f"upload_{int(time.time())}_{file.filename}"
        
        # Save uploaded file
        with open(temp_file_path, "wb") as buffer:
            content = await file.read()
            buffer.write(content)
        
        logger.info(
            "File uploaded successfully",
            filename=file.filename,
            file_size=len(content),
            temp_path=str(temp_file_path)
        )

        # Process file through document router
        result = await document_router.ingest_file(temp_file_path)
        
        # Clean up temporary file if processing started successfully
        if result.get("success"):
            try:
                temp_file_path.unlink()
                logger.debug("Temporary file cleaned up", path=str(temp_file_path))
            except Exception as cleanup_error:
                logger.warning(
                    "Failed to clean up temporary file",
                    path=str(temp_file_path),
                    error=str(cleanup_error)
                )

        return result

    except Exception as error:
        error_context = ErrorContext(
            filename=file.filename,
            processing_stage="file_upload"
        )
        error_handler.handle_error(error, error_context)

        logger.error(
            "File upload failed",
            filename=file.filename,
            error=str(error)
        )

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"File upload failed: {str(error)}"
        )


@app.post("/ingest")
async def ingest_existing_file(file_data: Dict[str, Any]):
    """
    Ingest an existing file from the filesystem.
    
    Body example:
    {
        "file_path": "/data/smartdoc/input/invoice.pdf",
        "document_type": "invoice"
    }
    """
    global document_router

    if not document_router:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )

    try:
        # Validate required fields
        file_path = file_data.get("file_path")
        if not file_path:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Missing required field: file_path"
            )

        file_path = Path(file_path)
        
        logger.info(
            "Ingesting existing file",
            file_path=str(file_path),
            document_type=file_data.get("document_type", "auto")
        )

        # Process file through document router
        result = await document_router.ingest_file(file_path)
        
        return result

    except HTTPException:
        raise
    except Exception as error:
        error_context = ErrorContext(
            file_path=file_data.get("file_path", "unknown"),
            processing_stage="file_ingestion"
        )
        error_handler.handle_error(error, error_context)

        logger.error(
            "File ingestion failed",
            file_path=file_data.get("file_path", "unknown"),
            error=str(error)
        )

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"File ingestion failed: {str(error)}"
        )


@app.get("/supported-types")
async def get_supported_file_types():
    """Get list of supported file types and their mappings."""
    if not document_router:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Service not initialized"
        )

    try:
        # This would come from document router configuration
        supported_types = {
            "application/pdf": {
                "document_type": "invoice",
                "processor": "ocr",
                "description": "PDF documents"
            },
            "image/png": {
                "document_type": "invoice", 
                "processor": "ocr",
                "description": "PNG images"
            },
            "image/jpeg": {
                "document_type": "invoice",
                "processor": "ocr", 
                "description": "JPEG images"
            },
            "text/plain": {
                "document_type": "contract",
                "processor": "direct",
                "description": "Text files"
            },
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document": {
                "document_type": "contract",
                "processor": "ocr",
                "description": "Word documents"
            }
        }
        
        return {
            "supported_types": supported_types,
            "max_file_size_mb": settings.max_file_size_mb,
            "total_supported_types": len(supported_types)
        }

    except Exception as error:
        error_context = ErrorContext(processing_stage="supported_types_query")
        error_handler.handle_error(error, error_context)

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to get supported file types"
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
        "Starting File Ingestor HTTP Server",
        process="main",
        host=settings.host,
        port=settings.port,
        log_level=settings.log_level,
        kafka_bootstrap_servers=settings.kafka_bootstrap_servers,
        max_file_size_mb=settings.max_file_size_mb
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
@app.exception_handler(HTTPException)
async def http_exception_handler(request, exc):
    """HTTP exception handler with structured logging."""
    logger.warning(
        "HTTP exception occurred",
        path=request.url.path,
        method=request.method,
        status_code=exc.status_code,
        detail=exc.detail
    )
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail}
    )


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
    
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "detail": "Internal server error",
            "error_type": type(exc).__name__
        }
    )


# Required imports for the main function
import json
import time

if __name__ == "__main__":
    main()