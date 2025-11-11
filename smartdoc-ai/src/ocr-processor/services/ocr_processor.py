# SmartDoc-AI/src/ocr-processor/services/ocr_processor.py

"""
OCR Processor Service - Handles file processing from Kafka events.
Updated for centralized Kafka infrastructure and LLM Parser compatibility.
PEP 8 compliant with comprehensive error handling and structured logging.
"""

import asyncio
import shutil
from pathlib import Path
from typing import Dict, Any, Optional
from dataclasses import dataclass
import time

from shared_lib.custom_logging.structured_logger import get_logger
from shared_lib.error_handling.error_handler import ErrorHandler, ErrorContext
from services.kafka_consumer import KafkaConsumerService
from services.ocr_engine import OCREngine, get_ocr_engine
from config.settings import get_settings


@dataclass
class ProcessingResult:
    """Result of file processing with comprehensive metadata."""
    success: bool
    file_path: Path
    output_path: Optional[Path] = None
    text_content: Optional[str] = None
    anonymized_text: Optional[str] = None
    mapping: Optional[Dict[str, str]] = None
    error_message: Optional[str] = None
    processing_time: float = 0.0
    file_size: int = 0
    pages_processed: int = 0


class OCRProcessorService:
    """
    OCR Processor Service for handling file processing from Kafka events.
    
    Integrates with central Kafka infrastructure and produces messages
    compatible with LLM Parser service.
    """
    
    def __init__(self):
        """
        Initialize OCR Processor Service with centralized configuration.
        """
        self.settings = get_settings()
        
        self.logger = get_logger("ocr-processor")
        self.error_handler = ErrorHandler("ocr-processor", self.logger)
        
        # Initialize components
        self.kafka_service = KafkaConsumerService(
            processor_callback=self._process_message
        )
        
        # Initialize OCR Engine with settings
        self.ocr_engine = get_ocr_engine(
            enabled=self.settings.ocr_enabled,
            languages=self.settings.ocr_languages_list,
            anonymize_data=True  # Always anonymize for LLM Parser
        )
        
        self.is_running = False
        self.processed_dir = self.settings.resolved_processed_dir
        
        # Statistics
        self.stats = {
            "files_processed": 0,
            "files_failed": 0,
            "total_processing_time": 0.0,
            "last_processed": None,
            "files_by_type": {}
        }
        
        self._ensure_directories()
        self.logger.info(
            "OCR Processor Service initialized for central infrastructure",
            kafka_bootstrap_servers=self.settings.kafka_bootstrap_servers,
            input_topic=self.settings.kafka_input_topic,
            output_topic=self.settings.kafka_output_topic,
            error_topic=self.settings.kafka_error_topic,
            consumer_group=self.settings.kafka_consumer_group,
            ocr_enabled=self.settings.ocr_enabled,
            languages=self.settings.ocr_languages_list
        )
    
    def _ensure_directories(self) -> None:
        """Ensure required directories exist."""
        self.processed_dir.mkdir(parents=True, exist_ok=True)
        self.logger.debug(
            "Processed directory ensured",
            directory=str(self.processed_dir)
        )
    
    async def start(self) -> None:
        """Start the OCR processor service."""
        self.logger.info(
            "Starting OCR Processor Service",
            process="startup"
        )
        
        try:
            # Start Kafka service (consumer + producer)
            await self.kafka_service.start()
            
            self.is_running = True
            
            self.logger.info(
                "OCR Processor Service started successfully",
                process="startup",
                status="running"
            )
            
        except Exception as error:
            self.logger.error(
                "Failed to start OCR Processor Service",
                process="startup",
                error=str(error)
            )
            raise
    
    async def stop(self) -> None:
        """Stop the OCR processor service."""
        self.logger.info(
            "Stopping OCR Processor Service",
            process="shutdown"
        )
        
        self.is_running = False
        
        if self.kafka_service:
            await self.kafka_service.stop()
            
        self.logger.info(
            "OCR Processor Service stopped",
            process="shutdown",
            status="stopped",
            files_processed=self.stats["files_processed"],
            files_failed=self.stats["files_failed"]
        )
    
    async def _process_message(self, message: Dict[str, Any]) -> None:
        """
        Process a Kafka message containing file information.
        
        Args:
            message: Kafka message with file processing request
        """
        start_time = time.time()
        file_id = message.get("file_id", "unknown")
        file_path = Path(message.get("file_path", ""))
        filename = message.get("filename", "")
        
        error_context = ErrorContext(
            file_id=file_id,
            filename=filename,
            processing_stage="message_processing",
            kafka_topic=self.settings.kafka_input_topic
        )
        
        try:
            self.logger.info(
                "Processing file from Kafka event",
                process="file_processing",
                file_id=file_id,
                file_path=str(file_path),
                filename=filename
            )
            
            # Validate message structure
            if not file_path or not file_id:
                raise ValueError("Invalid message: missing file_path or file_id")
            
            # Process the file
            result = await self._process_file(file_path, file_id, filename)
            
            # Update statistics
            self._update_statistics(result, time.time() - start_time)
            
            # Send result to appropriate topic
            if result.success:
                await self._send_processing_success(result, message)
            else:
                await self._send_processing_error(result, message)
                
        except Exception as error:
            processing_time = time.time() - start_time
            self.stats["files_failed"] += 1
            
            self.logger.error(
                "Failed to process Kafka message",
                process="message_processing",
                file_id=file_id,
                error=str(error),
                processing_time=processing_time
            )
            
            # Send error to Kafka
            await self._send_error_to_kafka(
                message, str(error), processing_time
            )
            
            self.error_handler.handle_error(error, error_context)
    
    async def _process_file(
        self, 
        file_path: Path, 
        file_id: str,
        filename: str
    ) -> ProcessingResult:
        """
        Process a single file with OCR and anonymization.
        
        Args:
            file_path: Path to the file to process
            file_id: Unique identifier for the file
            filename: Original filename
            
        Returns:
            ProcessingResult with comprehensive metadata
        """
        start_time = time.time()
        
        try:
            # Validate file exists and is accessible
            if not file_path.exists():
                return ProcessingResult(
                    success=False,
                    file_path=file_path,
                    error_message=f"File not found: {file_path}",
                    processing_time=time.time() - start_time
                )
            
            file_size = file_path.stat().st_size
            
            # Determine output path
            output_filename = f"{file_path.stem}_processed{file_path.suffix}"
            output_path = self.processed_dir / output_filename
            
            self.logger.info(
                "Starting file processing",
                file_id=file_id,
                file_path=str(file_path),
                filename=filename,
                file_size=file_size,
                output_path=str(output_path)
            )
            
            # Process file with OCR Engine
            extracted_text = await self.ocr_engine.process_file(
                file_path, 
                output_path
            )
            
            # For text files, we also copy them to processed directory
            if file_path.suffix.lower() in ['.txt', '.md']:
                self._copy_text_file(file_path, output_path)
            
            processing_time = time.time() - start_time
            
            # Estimate pages processed (for PDFs)
            pages_processed = self._estimate_pages_processed(file_path, extracted_text)
            
            self.logger.info(
                "File processing completed successfully",
                file_id=file_id,
                file_path=str(file_path),
                processing_time=processing_time,
                text_length=len(extracted_text),
                anonymized_text_length=len(extracted_text),  # Already anonymized
                pages_processed=pages_processed
            )
            
            return ProcessingResult(
                success=True,
                file_path=file_path,
                output_path=output_path,
                text_content=extracted_text,
                anonymized_text=extracted_text,  # Already anonymized by OCR engine
                processing_time=processing_time,
                file_size=file_size,
                pages_processed=pages_processed
            )
            
        except Exception as error:
            processing_time = time.time() - start_time
            
            self.logger.error(
                "File processing failed",
                file_id=file_id,
                file_path=str(file_path),
                filename=filename,
                error=str(error),
                processing_time=processing_time
            )
            
            return ProcessingResult(
                success=False,
                file_path=file_path,
                error_message=str(error),
                processing_time=processing_time
            )
    
    def _copy_text_file(self, source_path: Path, dest_path: Path) -> None:
        """
        Copy text file to processed directory.
        
        Args:
            source_path: Source file path
            dest_path: Destination file path
        """
        try:
            shutil.copy2(source_path, dest_path)
            self.logger.debug(
                "Text file copied to processed directory",
                source=str(source_path),
                destination=str(dest_path)
            )
        except Exception as error:
            self.logger.warning(
                "Failed to copy text file",
                source=str(source_path),
                destination=str(dest_path),
                error=str(error)
            )
    
    def _estimate_pages_processed(self, file_path: Path, text: str) -> int:
        """
        Estimate number of pages processed based on file type and content.
        
        Args:
            file_path: Path to processed file
            text: Extracted text content
            
        Returns:
            Estimated number of pages
        """
        try:
            if file_path.suffix.lower() == '.pdf':
                # For PDFs, try to get actual page count
                from pypdf import PdfReader
                reader = PdfReader(file_path)
                return len(reader.pages)
            else:
                # For other files, estimate based on text length
                # Rough estimate: ~3000 characters per page
                return max(1, len(text) // 3000)
        except Exception:
            # Fallback estimation
            return 1
    
    def _update_statistics(self, result: ProcessingResult, processing_time: float) -> None:
        """
        Update service statistics.
        
        Args:
            result: Processing result
            processing_time: Total processing time
        """
        if result.success:
            self.stats["files_processed"] += 1
            
            # Track files by type
            file_extension = result.file_path.suffix.lower()
            if file_extension not in self.stats["files_by_type"]:
                self.stats["files_by_type"][file_extension] = 0
            self.stats["files_by_type"][file_extension] += 1
        else:
            self.stats["files_failed"] += 1
        
        self.stats["total_processing_time"] += processing_time
        self.stats["last_processed"] = time.time()
    
    async def _send_processing_success(
        self, 
        result: ProcessingResult, 
        original_message: Dict[str, Any]
    ) -> None:
        """
        Send processing success event to Kafka for LLM Parser.
        
        Args:
            result: Successful processing result
            original_message: Original Kafka message
        """
        # Create message compatible with LLM Parser expectations
        event = {
            "file_id": original_message.get("file_id"),
            "filename": original_message.get("filename"),
            "file_path": str(result.file_path),
            "anonymized_text": result.anonymized_text,  # Required by LLM Parser
            "processing_time": result.processing_time,
            "file_size": result.file_size,
            "pages_processed": result.pages_processed,
            "document_type": original_message.get("document_type", "invoice"),  # For LLM routing
            "original_message": {
                "processing_id": original_message.get("processing_id"),
                "timestamp": original_message.get("timestamp")
            },
            "ocr_metadata": {
                "engine_used": "hybrid",
                "languages_used": self.settings.ocr_languages_list,
                "anonymization_applied": True
            },
            "timestamp": asyncio.get_event_loop().time(),
            "service": "ocr-processor",
            "status": "processed"
        }
        
        try:
            await self.kafka_service.send_message(self.settings.kafka_output_topic, event)
            
            self.logger.info(
                "Processing success event sent to LLM Parser",
                process="kafka_producer",
                file_id=event["file_id"],
                topic=self.settings.kafka_output_topic,
                processing_time=result.processing_time,
                text_length=len(result.anonymized_text)
            )
            
        except Exception as error:
            self.logger.error(
                "Failed to send processing success event",
                process="kafka_producer",
                file_id=event["file_id"],
                topic=self.settings.kafka_output_topic,
                error=str(error)
            )
            raise
    
    async def _send_processing_error(
        self, 
        result: ProcessingResult, 
        original_message: Dict[str, Any]
    ) -> None:
        """
        Send processing error event to Kafka.
        
        Args:
            result: Failed processing result
            original_message: Original Kafka message
        """
        event = {
            "file_id": original_message.get("file_id"),
            "filename": original_message.get("filename"),
            "file_path": str(result.file_path),
            "error_message": result.error_message,
            "processing_time": result.processing_time,
            "status": "failed",
            "timestamp": asyncio.get_event_loop().time(),
            "service": "ocr-processor",
            "original_message": original_message
        }
        
        try:
            await self.kafka_service.send_message(self.settings.kafka_error_topic, event)
            
            self.logger.info(
                "Processing error event sent",
                process="kafka_producer",
                file_id=event["file_id"],
                topic=self.settings.kafka_error_topic
            )
            
        except Exception as error:
            self.logger.error(
                "Failed to send processing error event",
                process="kafka_producer",
                file_id=event["file_id"],
                topic=self.settings.kafka_error_topic,
                error=str(error)
            )
            # Don't raise here to avoid infinite error loops
    
    async def _send_error_to_kafka(
        self, 
        original_message: Dict[str, Any],
        error_message: str, 
        processing_time: float
    ) -> None:
        """
        Send generic error to Kafka error topic.
        
        Args:
            original_message: Original Kafka message
            error_message: Error description
            processing_time: Processing time
        """
        event = {
            "file_id": original_message.get("file_id"),
            "filename": original_message.get("filename"),
            "file_path": original_message.get("file_path", ""),
            "error_message": error_message,
            "processing_time": processing_time,
            "status": "failed",
            "timestamp": asyncio.get_event_loop().time(),
            "service": "ocr-processor",
            "original_message": original_message
        }
        
        try:
            await self.kafka_service.send_message(self.settings.kafka_error_topic, event)
        except Exception as kafka_error:
            self.logger.error(
                "Failed to send error event to Kafka",
                file_id=event["file_id"],
                kafka_error=str(kafka_error)
            )
    
    async def get_status(self) -> Dict[str, Any]:
        """
        Get comprehensive service status information.
        
        Returns:
            Dictionary with service status and statistics
        """
        kafka_status = self.kafka_service.get_status() if self.kafka_service else {}
        
        # Calculate average processing time
        avg_processing_time = 0.0
        total_files = self.stats["files_processed"] + self.stats["files_failed"]
        if total_files > 0:
            avg_processing_time = self.stats["total_processing_time"] / total_files
        
        return {
            "ocr_processor": {
                "status": "running" if self.is_running else "stopped",
                "files_processed": self.stats["files_processed"],
                "files_failed": self.stats["files_failed"],
                "files_by_type": self.stats["files_by_type"],
                "total_files": total_files,
                "success_rate": (
                    self.stats["files_processed"] / total_files * 100 
                    if total_files > 0 else 0
                ),
                "avg_processing_time": avg_processing_time,
                "last_processed": self.stats["last_processed"],
                "processed_dir": str(self.processed_dir),
                "ocr_enabled": self.settings.ocr_enabled,
                "supported_languages": self.settings.ocr_languages_list,
                "anonymization_enabled": True
            },
            "kafka_service": kafka_status,
            "infrastructure": {
                "kafka_bootstrap_servers": self.settings.kafka_bootstrap_servers,
                "input_topic": self.settings.kafka_input_topic,
                "output_topic": self.settings.kafka_output_topic,
                "error_topic": self.settings.kafka_error_topic,
                "consumer_group": self.settings.kafka_consumer_group
            },
            "overall_status": "healthy" if self.is_running else "degraded"
        }


# Convenience function for easy service creation
def get_ocr_processor_service() -> OCRProcessorService:
    """
    Get configured OCR Processor Service instance.
    
    Returns:
        Configured OCRProcessorService instance
    """
    return OCRProcessorService()