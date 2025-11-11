# SmartDoc-AI/src/llm-parser/services/llm_orchestrator.py

"""
LLM Orchestrator for SmartDoc-AI.
Routes documents to appropriate document-type-specific LLM processors.
Manages multiple document type processors dynamically.
PEP 8 compliant with proper import paths for project structure.
"""

import logging
from typing import Dict, Any, Optional, Callable, List
from datetime import datetime

# Corrected import paths for your project structure
from src.core.document_registry import document_registry
from src.core.base_document import BaseDocument
from src.core.base_parser import BaseParser
from shared_lib.custom_logging.structured_logger import get_logger
from shared_lib.error_handling.error_handler import ErrorHandler, ErrorContext


logger = get_logger("llm-orchestrator")
error_handler = ErrorHandler("llm-orchestrator", logger)


class LlmOrchestrator:
    """
    Orchestrates LLM processing for multiple document types.
    Dynamically routes documents to appropriate processors.
    """
    
    def __init__(self):
        """Initialize LLM orchestrator with document type processors."""
        # PEP 8: Verwendung von _private_attributes
        self._processors: Dict[str, BaseParser] = {}
        self._is_initialized: bool = False
        self._metrics: Dict[str, Any] = {
            "documents_processed": 0,
            "documents_failed": 0,
            "processing_times": {},
            "document_type_counts": {}
        }
    
    async def initialize(self) -> None:
        """
        Initialize orchestrator and load all available document type processors.
        """
        if self._is_initialized:
            return
        
        logger.info("Initializing LLM orchestrator...")
        
        try:
            # Get all enabled document types from registry
            enabled_types: List[str] = document_registry.get_enabled_document_types()
            
            # Initialize processors for each document type
            for doc_type in enabled_types:
                await self._initialize_processor_for_type(doc_type)
            
            self._is_initialized = True
            
            logger.info(
                "LLM orchestrator initialized successfully",
                enabled_document_types=enabled_types,
                processors_loaded=len(self._processors)
            )
            
        except Exception as error:
            logger.error(
                "Failed to initialize LLM orchestrator",
                error=str(error)
            )
            # Exceptions sollten hier nur für kritische Fehler propagiert werden
            raise
    
    async def _initialize_processor_for_type(self, document_type: str) -> None:
        """
        Initialize processor for a specific document type.
        
        Args:
            document_type: Document type to initialize processor for
        """
        try:
            # Get processor class from registry
            processor_class = document_registry.get_parser_class(document_type)
            
            if not processor_class:
                logger.warning(
                    "No processor class found for document type",
                    document_type=document_type
                )
                return
            
            # Create processor instance
            processor: BaseParser = processor_class(document_type)
            
            # Store processor
            self._processors[document_type] = processor
            
            # Initialize metrics for this document type
            self._metrics["processing_times"][document_type] = []
            self._metrics["document_type_counts"][document_type] = 0
            
            logger.debug(
                "Initialized processor for document type",
                document_type=document_type
            )
            
        except Exception as error:
            logger.error(
                "Failed to initialize processor for document type",
                document_type=document_type,
                error=str(error)
            )
    
    async def process_document(
        self, 
        document_data: Dict[str, Any],
        processor_callback: Optional[Callable] = None
    ) -> Dict[str, Any]:
        """
        Process document by routing to appropriate document type processor.
        
        Args:
            document_data: Document data including document_type and content
            processor_callback: Optional callback for processing results
            
        Returns:
            Processing results dictionary
        """
        start_time = datetime.utcnow()
        document_id = document_data.get("file_id", "unknown")  # Changed to file_id for Kafka compatibility
        document_type = document_data.get("document_type", "invoice")
        
        error_context = ErrorContext(
            file_id=document_id,
            document_type=document_type,
            processing_stage="llm_orchestration"
        )
        
        try:
            # Validate input data
            if not self._validate_document_data(document_data):
                raise ValueError("Invalid document data: Missing required fields")
            
            logger.info(
                "Processing document with LLM orchestrator",
                document_id=document_id,
                document_type=document_type
            )
            
            # Get appropriate processor
            processor = self._get_processor_for_type(document_type)
            if not processor:
                raise ValueError(f"No processor available for document type: {document_type}")
            
            # Create document instance
            document = await self._create_document_instance(document_type, document_data)
            if not document:
                raise ValueError(f"Failed to create document instance for type: {document_type}")
            
            # Extract raw text (using anonymized_text from Kafka messages)
            raw_text = document_data.get("anonymized_text", "")
            if not raw_text:
                raise ValueError("No text content provided")
            
            # Process document with type-specific processor
            processed_document = await processor.parse(document, raw_text)
            
            # Validate processing result
            is_valid = processor.validate(processed_document)
            
            # Prepare result
            processing_duration = (datetime.utcnow() - start_time).total_seconds()
            result = self._prepare_processing_result(
                document=processed_document,
                document_data=document_data,
                is_valid=is_valid,
                processing_time=processing_duration
            )
            
            # Update metrics
            self._update_metrics(document_type, True, processing_duration)
            
            # Call processor callback if provided
            if processor_callback:
                await processor_callback(result)
            
            logger.info(
                "Document processing completed successfully",
                document_id=document_id,
                document_type=document_type,
                processing_time=processing_duration,
                valid=is_valid
            )
            
            return result
            
        except Exception as error:
            # Update error metrics
            self._update_metrics(document_type, False, 0)
            
            error_handler.handle_error(error, error_context)
            
            logger.error(
                "Document processing failed",
                document_id=document_id,
                document_type=document_type,
                error=str(error)
            )
            
            # Return error result
            processing_duration = (datetime.utcnow() - start_time).total_seconds()
            return self._prepare_error_result(
                document_data=document_data,
                error_message=str(error),
                processing_time=processing_duration
            )
    
    def _validate_document_data(self, document_data: Dict[str, Any]) -> bool:
        """
        Validate document data structure.
        
        Args:
            document_data: Document data to validate
            
        Returns:
            True if valid, False otherwise
        """
        # Updated for Kafka message structure
        required_fields = ["file_id", "anonymized_text"]
        
        for field in required_fields:
            # PEP 8: E713 check for 'not in'
            if field not in document_data or not document_data.get(field):
                logger.warning(
                    "Missing or empty required field in document data",
                    missing_field=field,
                    document_id=document_data.get("file_id", "unknown")
                )
                return False
        
        return True
    
    def _get_processor_for_type(self, document_type: str) -> Optional[BaseParser]:
        """
        Get processor for specific document type.
        
        Args:
            document_type: Document type to get processor for
            
        Returns:
            Processor instance or None if not found
        """
        processor = self._processors.get(document_type)
        
        if not processor:
            logger.warning(
                "Processor not found in cache, trying dynamic load",
                document_type=document_type
            )
            
            # Try to get from registry dynamically
            processor_class = document_registry.get_parser_class(document_type)
            if processor_class:
                processor = processor_class(document_type)
                self._processors[document_type] = processor
                logger.info(
                    "Dynamically loaded and cached processor",
                    document_type=document_type
                )
        
        return processor
    
    async def _create_document_instance(
        self, 
        document_type: str, 
        document_data: Dict[str, Any]
    ) -> Optional[BaseDocument]:
        """
        Create document instance for specific document type.
        
        Args:
            document_type: Document type to create
            document_data: Document data for initialization
            
        Returns:
            Document instance or None if failed
        """
        try:
            document_class = document_registry.get_document_class(document_type)
            
            if not document_class:
                logger.error(
                    "No document class found in registry for type",
                    document_type=document_type
                )
                return None
            
            # Create document instance (snake_case in kwargs)
            document = document_class(
                document_id=document_data["file_id"],  # Using file_id from Kafka
                original_filename=document_data.get("filename", "")
            )
            
            # Add metadata if provided
            metadata = document_data.get("metadata", {})
            for key, value in metadata.items():
                document.add_metadata(key, value)
            
            return document
            
        except Exception as error:
            logger.error(
                "Failed to create document instance",
                document_type=document_type,
                document_id=document_data.get("file_id", "unknown"),
                error=str(error)
            )
            return None
    
    def _prepare_processing_result(
        self,
        document: BaseDocument,
        document_data: Dict[str, Any],
        is_valid: bool,
        processing_time: float
    ) -> Dict[str, Any]:
        """
        Prepare successful processing result dictionary.
        
        Args:
            document: Processed document
            document_data: Original document data
            is_valid: Whether processing was successful
            processing_time: Processing time in seconds
            
        Returns:
            Processing result dictionary
        """
        return {
            "success": True,
            "file_id": document.document_id,  # Using file_id for Kafka compatibility
            "document_type": document.document_type,
            "processing_time": processing_time,
            "is_valid": is_valid,
            "extracted_data": document.to_dict(),
            "validation_errors": document.validation_errors,
            "metadata": document.metadata,
            "original_data": {
                "filename": document_data.get("filename"),
                "file_path": document_data.get("file_path"),
                "received_at": document_data.get("processing_time")
            },
            "processed_at": datetime.utcnow().isoformat()
        }
    
    def _prepare_error_result(
        self,
        document_data: Dict[str, Any],
        error_message: str,
        processing_time: float
    ) -> Dict[str, Any]:
        """
        Prepare error result dictionary.
        
        Args:
            document_data: Original document data
            error_message: Error message
            processing_time: Processing time in seconds
            
        Returns:
            Error result dictionary
        """
        return {
            "success": False,
            "file_id": document_data.get("file_id", "unknown"),
            "document_type": document_data.get("document_type", "unknown"),
            "processing_time": processing_time,
            "is_valid": False,
            "error_message": error_message,
            "extracted_data": {},
            "validation_errors": [error_message],
            "original_data": {
                "filename": document_data.get("filename"),
                "file_path": document_data.get("file_path"),
                "received_at": document_data.get("processing_time")
            },
            "processed_at": datetime.utcnow().isoformat()
        }
    
    def _update_metrics(
        self, 
        document_type: str, 
        success: bool, 
        processing_time: float
    ) -> None:
        """
        Update processing metrics.
        
        Args:
            document_type: Document type processed
            success: Whether processing was successful
            processing_time: Processing time in seconds
        """
        # PEP 8: Zugriff auf interne Attribute
        self._metrics["documents_processed"] += 1
        
        if success:
            # Stelle sicher, dass der doc_type existiert, bevor Zeiten/Zähler aktualisiert werden
            self._metrics["processing_times"].setdefault(document_type, []).append(processing_time)
            
            # Keep only last 100 processing times per document type
            if len(self._metrics["processing_times"][document_type]) > 100:
                self._metrics["processing_times"][document_type] = \
                    self._metrics["processing_times"][document_type][-100:]
            
            # Update document type counts
            self._metrics["document_type_counts"][document_type] = \
                self._metrics["document_type_counts"].get(document_type, 0) + 1
        else:
            self._metrics["documents_failed"] += 1
    
    def get_metrics(self) -> Dict[str, Any]:
        """
        Get orchestrator metrics.
        
        Returns:
            Metrics dictionary
        """
        # Calculate average processing times
        avg_processing_times = {}
        for doc_type, times in self._metrics["processing_times"].items():
            if times:
                avg_processing_times[doc_type] = sum(times) / len(times)
        
        # PEP 8: Zugriff auf interne Attribute
        total_processed = self._metrics["documents_processed"]
        total_failed = self._metrics["documents_failed"]
        
        return {
            "documents_processed": total_processed,
            "documents_failed": total_failed,
            "success_rate": (
                (total_processed - total_failed) / 
                max(1, total_processed) * 100
            ),
            "document_type_counts": self._metrics["document_type_counts"],
            "average_processing_times": avg_processing_times,
            "available_processors": list(self._processors.keys()),
            "is_initialized": self._is_initialized
        }
    
    def get_available_document_types(self) -> List[str]:
        """
        Get list of available document types with processors.
        
        Returns:
            List of available document types
        """
        # PEP 8: Zugriff auf interne Attribute
        return list(self._processors.keys())
    
    def is_initialized(self) -> bool:
        """
        Check if orchestrator is initialized.
        
        Returns:
            True if initialized, False otherwise
        """
        # PEP 8: Zugriff auf interne Attribute
        return self._is_initialized


# Global orchestrator instance
llm_orchestrator = LlmOrchestrator()


async def get_llm_orchestrator() -> LlmOrchestrator:
    """
    Get or initialize global LLM orchestrator instance.
    
    Returns:
        LlmOrchestrator instance
    """
    global llm_orchestrator
    
    if not llm_orchestrator.is_initialized():
        await llm_orchestrator.initialize()
    
    return llm_orchestrator


# Kafka processor callback compatibility
async def kafka_processor_callback(message: Dict[str, Any]) -> Dict[str, Any]:
    """
    Kafka-compatible processor callback for integration with Kafka consumer.
    
    Args:
        message: Kafka message data
        
    Returns:
        Processing result compatible with Kafka consumer expectations
    """
    orchestrator = await get_llm_orchestrator()
    result = await orchestrator.process_document(message)
    
    # Convert to ExtractionResult-like structure for Kafka consumer
    return {
        "success": result["success"],
        "file_id": result["file_id"],
        "processing_time": result["processing_time"],
        "document_type": result["document_type"],
        "extracted_data": result["extracted_data"],
        "error_message": result.get("error_message", ""),
        "validation_result": {
            "is_valid": result["is_valid"],
            "summary": result["validation_errors"]
        } if result["is_valid"] else None
    }