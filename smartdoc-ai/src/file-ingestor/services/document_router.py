# SmartDoc-AI/src/file-ingestor/services/document_router.py

"""
File Ingestor Service - Document Router
First service in SmartDoc-AI pipeline that receives files and routes them to appropriate processors.
Handles file validation, type detection, and Kafka message publishing.
PEP 8 compliant with comprehensive error handling.
"""

import asyncio
import hashlib
import magic
from pathlib import Path
from typing import Dict, Any, Optional, List
from dataclasses import dataclass
import time
import uuid

from shared_lib.custom_logging.structured_logger import get_logger
from shared_lib.error_handling.error_handler import ErrorHandler, ErrorContext
from config.settings import get_settings


logger = get_logger("file-ingestor")
error_handler = ErrorHandler("file-ingestor", logger)


@dataclass
class FileValidationResult:
    """Result of file validation with detailed metadata."""
    is_valid: bool
    file_path: Path
    file_size: int
    file_type: str
    mime_type: str
    error_message: Optional[str] = None
    suggested_document_type: str = "unknown"


@dataclass
class IngestedFile:
    """Represents an ingested file with complete metadata."""
    file_id: str
    file_path: Path
    filename: str
    file_size: int
    file_type: str
    mime_type: str
    document_type: str
    checksum: str
    processing_id: str
    timestamp: float


class DocumentRouter:
    """
    Document Router for File Ingestor service.
    
    Handles file ingestion, validation, type detection and routing to Kafka.
    First service in the SmartDoc-AI processing pipeline.
    """
    
    def __init__(self):
        """Initialize Document Router with centralized configuration."""
        self.settings = get_settings()
        
        self.logger = get_logger("document-router")
        self.error_handler = ErrorHandler("document-router", self.logger)
        
        # Initialize Kafka producer (will be set by main service)
        self.kafka_producer = None
        
        # Statistics
        self.stats = {
            "files_ingested": 0,
            "files_rejected": 0,
            "files_by_type": {},
            "total_processing_time": 0.0,
            "last_processed": None
        }
        
        # Supported file types and their document type mappings
        self.supported_types = {
            'application/pdf': {'document_type': 'invoice', 'processor': 'ocr'},
            'image/png': {'document_type': 'invoice', 'processor': 'ocr'},
            'image/jpeg': {'document_type': 'invoice', 'processor': 'ocr'},
            'image/jpg': {'document_type': 'invoice', 'processor': 'ocr'},
            'text/plain': {'document_type': 'contract', 'processor': 'direct'},
            'application/vnd.openxmlformats-officedocument.wordprocessingml.document': {
                'document_type': 'contract', 
                'processor': 'ocr'
            }
        }
        
        self._ensure_directories()
        self.logger.info(
            "Document Router initialized",
            supported_types=list(self.supported_types.keys()),
            max_file_size_mb=self.settings.max_file_size_mb,
            input_dir=self.settings.input_dir
        )
    
    def _ensure_directories(self) -> None:
        """Ensure required directories exist."""
        input_dir = Path(self.settings.input_dir)
        input_dir.mkdir(parents=True, exist_ok=True)
        
        self.logger.debug(
            "Input directory ensured",
            directory=str(input_dir)
        )
    
    def set_kafka_producer(self, kafka_producer) -> None:
        """
        Set Kafka producer instance from main service.
        
        Args:
            kafka_producer: Kafka producer instance
        """
        self.kafka_producer = kafka_producer
        self.logger.info("Kafka producer set for Document Router")
    
    async def ingest_file(self, file_path: Path) -> Dict[str, Any]:
        """
        Main method to ingest and route a file.
        
        Args:
            file_path: Path to the file to ingest
            
        Returns:
            Processing result with file metadata
        """
        start_time = time.time()
        
        try:
            self.logger.info(
                "Starting file ingestion",
                file_path=str(file_path)
            )
            
            # Step 1: Validate file
            validation_result = await self._validate_file(file_path)
            if not validation_result.is_valid:
                await self._handle_validation_failure(validation_result)
                return {
                    "success": False,
                    "error": validation_result.error_message,
                    "file_path": str(file_path)
                }
            
            # Step 2: Create file metadata
            ingested_file = await self._create_file_metadata(file_path, validation_result)
            
            # Step 3: Send to Kafka for processing
            await self._send_to_kafka(ingested_file)
            
            # Step 4: Update statistics
            processing_time = time.time() - start_time
            self._update_statistics(ingested_file, processing_time)
            
            self.logger.info(
                "File ingested successfully",
                file_id=ingested_file.file_id,
                filename=ingested_file.filename,
                document_type=ingested_file.document_type,
                file_size=ingested_file.file_size,
                processing_time=processing_time
            )
            
            return {
                "success": True,
                "file_id": ingested_file.file_id,
                "processing_id": ingested_file.processing_id,
                "document_type": ingested_file.document_type,
                "file_size": ingested_file.file_size,
                "processing_time": processing_time
            }
            
        except Exception as error:
            processing_time = time.time() - start_time
            error_context = ErrorContext(
                filename=file_path.name,
                processing_stage="file_ingestion"
            )
            
            self.logger.error(
                "File ingestion failed",
                file_path=str(file_path),
                error=str(error),
                processing_time=processing_time
            )
            
            self.error_handler.handle_error(error, error_context)
            
            return {
                "success": False,
                "error": str(error),
                "file_path": str(file_path),
                "processing_time": processing_time
            }
    
    async def _validate_file(self, file_path: Path) -> FileValidationResult:
        """
        Validate file for processing.
        
        Args:
            file_path: Path to file to validate
            
        Returns:
            FileValidationResult with validation details
        """
        try:
            # Check if file exists
            if not file_path.exists():
                return FileValidationResult(
                    is_valid=False,
                    file_path=file_path,
                    file_size=0,
                    file_type="unknown",
                    mime_type="unknown",
                    error_message=f"File not found: {file_path}"
                )
            
            # Check file size
            file_size = file_path.stat().st_size
            max_size_bytes = self.settings.max_file_size_mb * 1024 * 1024
            
            if file_size > max_size_bytes:
                return FileValidationResult(
                    is_valid=False,
                    file_path=file_path,
                    file_size=file_size,
                    file_type="unknown",
                    mime_type="unknown",
                    error_message=f"File too large: {file_size} bytes (max: {max_size_bytes} bytes)"
                )
            
            if file_size == 0:
                return FileValidationResult(
                    is_valid=False,
                    file_path=file_path,
                    file_size=0,
                    file_type="unknown",
                    mime_type="unknown",
                    error_message="File is empty"
                )
            
            # Detect MIME type
            try:
                mime_type = magic.from_file(file_path, mime=True)
            except Exception:
                # Fallback to extension-based detection
                mime_type = self._get_mime_type_from_extension(file_path)
            
            # Check if file type is supported
            file_type_info = self.supported_types.get(mime_type)
            if not file_type_info:
                return FileValidationResult(
                    is_valid=False,
                    file_path=file_path,
                    file_size=file_size,
                    file_type=file_path.suffix.lower(),
                    mime_type=mime_type,
                    error_message=f"Unsupported file type: {mime_type}",
                    suggested_document_type="unknown"
                )
            
            return FileValidationResult(
                is_valid=True,
                file_path=file_path,
                file_size=file_size,
                file_type=file_path.suffix.lower(),
                mime_type=mime_type,
                suggested_document_type=file_type_info['document_type']
            )
            
        except Exception as error:
            return FileValidationResult(
                is_valid=False,
                file_path=file_path,
                file_size=0,
                file_type="unknown",
                mime_type="unknown",
                error_message=f"Validation error: {str(error)}"
            )
    
    def _get_mime_type_from_extension(self, file_path: Path) -> str:
        """
        Get MIME type from file extension as fallback.
        
        Args:
            file_path: Path to file
            
        Returns:
            MIME type string
        """
        extension_mapping = {
            '.pdf': 'application/pdf',
            '.png': 'image/png',
            '.jpg': 'image/jpeg',
            '.jpeg': 'image/jpeg',
            '.txt': 'text/plain',
            '.docx': 'application/vnd.openxmlformats-officedocument.wordprocessingml.document'
        }
        
        return extension_mapping.get(file_path.suffix.lower(), 'application/octet-stream')
    
    async def _create_file_metadata(self, file_path: Path, validation_result: FileValidationResult) -> IngestedFile:
        """
        Create comprehensive file metadata.
        
        Args:
            file_path: Path to file
            validation_result: Validation result
            
        Returns:
            IngestedFile with complete metadata
        """
        # Generate unique IDs
        file_id = str(uuid.uuid4())
        processing_id = str(uuid.uuid4())
        
        # Calculate file checksum
        checksum = await self._calculate_checksum(file_path)
        
        return IngestedFile(
            file_id=file_id,
            file_path=file_path,
            filename=file_path.name,
            file_size=validation_result.file_size,
            file_type=validation_result.file_type,
            mime_type=validation_result.mime_type,
            document_type=validation_result.suggested_document_type,
            checksum=checksum,
            processing_id=processing_id,
            timestamp=time.time()
        )
    
    async def _calculate_checksum(self, file_path: Path) -> str:
        """
        Calculate MD5 checksum of file.
        
        Args:
            file_path: Path to file
            
        Returns:
            MD5 checksum string
        """
        hash_md5 = hashlib.md5()
        try:
            with open(file_path, "rb") as f:
                for chunk in iter(lambda: f.read(4096), b""):
                    hash_md5.update(chunk)
            return hash_md5.hexdigest()
        except Exception as error:
            self.logger.warning(
                "Failed to calculate checksum",
                file_path=str(file_path),
                error=str(error)
            )
            return "unknown"
    
    async def _send_to_kafka(self, ingested_file: IngestedFile) -> None:
        """
        Send file metadata to Kafka for processing.
        
        Args:
            ingested_file: Ingested file metadata
        """
        if not self.kafka_producer:
            raise RuntimeError("Kafka producer not initialized")
        
        # Create Kafka message
        message = {
            "file_id": ingested_file.file_id,
            "file_path": str(ingested_file.file_path),
            "filename": ingested_file.filename,
            "file_type": ingested_file.file_type,
            "mime_type": ingested_file.mime_type,
            "document_type": ingested_file.document_type,
            "file_size": ingested_file.file_size,
            "checksum": ingested_file.checksum,
            "processing_id": ingested_file.processing_id,
            "timestamp": ingested_file.timestamp,
            "ingestion_service": "file-ingestor",
            "version": "1.0.0"
        }
        
        try:
            await self.kafka_producer.send_and_wait(
                self.settings.kafka_output_topic,  # smartdoc.files.ingested
                message
            )
            
            self.logger.info(
                "File metadata sent to Kafka",
                file_id=ingested_file.file_id,
                topic=self.settings.kafka_output_topic,
                document_type=ingested_file.document_type
            )
            
        except Exception as error:
            self.logger.error(
                "Failed to send file metadata to Kafka",
                file_id=ingested_file.file_id,
                topic=self.settings.kafka_output_topic,
                error=str(error)
            )
            raise
    
    async def _handle_validation_failure(self, validation_result: FileValidationResult) -> None:
        """
        Handle file validation failure.
        
        Args:
            validation_result: Failed validation result
        """
        self.stats["files_rejected"] += 1
        
        self.logger.warning(
            "File validation failed",
            file_path=str(validation_result.file_path),
            error_message=validation_result.error_message,
            file_size=validation_result.file_size,
            mime_type=validation_result.mime_type
        )
        
        # Optionally move to rejected directory
        await self._move_to_rejected(validation_result.file_path)
    
    async def _move_to_rejected(self, file_path: Path) -> None:
        """
        Move rejected file to rejected directory.
        
        Args:
            file_path: Path to rejected file
        """
        try:
            rejected_dir = Path(self.settings.rejected_dir)
            rejected_dir.mkdir(parents=True, exist_ok=True)
            
            destination = rejected_dir / file_path.name
            # Ensure unique filename
            counter = 1
            while destination.exists():
                destination = rejected_dir / f"{file_path.stem}_{counter}{file_path.suffix}"
                counter += 1
            
            file_path.rename(destination)
            
            self.logger.debug(
                "File moved to rejected directory",
                original_path=str(file_path),
                rejected_path=str(destination)
            )
            
        except Exception as error:
            self.logger.error(
                "Failed to move file to rejected directory",
                file_path=str(file_path),
                error=str(error)
            )
    
    def _update_statistics(self, ingested_file: IngestedFile, processing_time: float) -> None:
        """
        Update service statistics.
        
        Args:
            ingested_file: Ingested file metadata
            processing_time: Processing time in seconds
        """
        self.stats["files_ingested"] += 1
        self.stats["total_processing_time"] += processing_time
        self.stats["last_processed"] = time.time()
        
        # Track files by document type
        doc_type = ingested_file.document_type
        if doc_type not in self.stats["files_by_type"]:
            self.stats["files_by_type"][doc_type] = 0
        self.stats["files_by_type"][doc_type] += 1
    
    async def get_status(self) -> Dict[str, Any]:
        """
        Get service status information.
        
        Returns:
            Dictionary with service status and statistics
        """
        total_files = self.stats["files_ingested"] + self.stats["files_rejected"]
        avg_processing_time = 0.0
        if total_files > 0:
            avg_processing_time = self.stats["total_processing_time"] / total_files
        
        return {
            "document_router": {
                "status": "running",
                "files_ingested": self.stats["files_ingested"],
                "files_rejected": self.stats["files_rejected"],
                "files_by_type": self.stats["files_by_type"],
                "total_files": total_files,
                "success_rate": (
                    self.stats["files_ingested"] / total_files * 100 
                    if total_files > 0 else 0
                ),
                "avg_processing_time": avg_processing_time,
                "last_processed": self.stats["last_processed"]
            },
            "configuration": {
                "max_file_size_mb": self.settings.max_file_size_mb,
                "supported_types": list(self.supported_types.keys()),
                "input_dir": self.settings.input_dir,
                "rejected_dir": self.settings.rejected_dir,
                "kafka_output_topic": self.settings.kafka_output_topic
            },
            "kafka_producer": {
                "connected": self.kafka_producer is not None
            }
        }


# Convenience function for easy service creation
def get_document_router() -> DocumentRouter:
    """
    Get configured Document Router instance.
    
    Returns:
        Configured DocumentRouter instance
    """
    return DocumentRouter()