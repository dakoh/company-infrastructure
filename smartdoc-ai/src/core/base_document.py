"""
Base document class for all document types in SmartDoc-AI.
Provides common interface and structure for document processing.
"""

from abc import ABC, abstractmethod
from typing import Dict, Any, List, Optional
from datetime import datetime
from enum import Enum


class DocumentStatus(Enum):
    """Status of document processing."""
    RECEIVED = "received"
    OCR_PROCESSED = "ocr_processed"
    PARSED = "parsed"
    VALIDATED = "validated"
    REJECTED = "rejected"
    COMPLETED = "completed"


class BaseDocument(ABC):
    """
    Abstract base class for all document types.
    Defines common interface and structure for document processing.
    """
    
    def __init__(self, document_id: str, document_type: str, original_filename: str):
        """
        Initialize base document.
        
        Args:
            document_id: Unique identifier for the document
            document_type: Type of document (invoice, purchase_order, etc.)
            original_filename: Original filename of the uploaded document
        """
        self.document_id = document_id
        self.document_type = document_type
        self.original_filename = original_filename
        self.status = DocumentStatus.RECEIVED
        self.created_at = datetime.utcnow()
        self.updated_at = datetime.utcnow()
        self.metadata: Dict[str, Any] = {}
        self.raw_content: Optional[str] = None
        self.parsed_data: Dict[str, Any] = {}
        self.validation_errors: List[str] = []
        
    @abstractmethod
    def extract_required_fields(self) -> Dict[str, Any]:
        """
        Extract required fields specific to this document type.
        Must be implemented by each document type.
        
        Returns:
            Dictionary of extracted required fields
        """
        pass
    
    @abstractmethod
    def validate_structure(self) -> bool:
        """
        Validate document structure and required fields.
        Must be implemented by each document type.
        
        Returns:
            True if document structure is valid, False otherwise
        """
        pass
    
    def update_status(self, new_status: DocumentStatus) -> None:
        """Update document status and timestamp."""
        self.status = new_status
        self.updated_at = datetime.utcnow()
    
    def add_metadata(self, key: str, value: Any) -> None:
        """Add metadata to document."""
        self.metadata[key] = value
    
    def add_validation_error(self, error: str) -> None:
        """Add validation error to document."""
        self.validation_errors.append(error)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert document to dictionary for serialization."""
        return {
            "document_id": self.document_id,
            "document_type": self.document_type,
            "original_filename": self.original_filename,
            "status": self.status.value,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
            "metadata": self.metadata,
            "raw_content": self.raw_content,
            "parsed_data": self.parsed_data,
            "validation_errors": self.validation_errors
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'BaseDocument':
        """
        Create document instance from dictionary.
        Must be implemented by specific document types.
        
        Args:
            data: Dictionary containing document data
            
        Returns:
            Document instance
        """
        raise NotImplementedError("from_dict must be implemented by specific document types")