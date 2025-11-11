"""
Base parser interface for all document type parsers.
Defines common interface for document parsing operations.
"""

from abc import ABC, abstractmethod
from typing import Dict, Any, Optional
from .base_document import BaseDocument


class BaseParser(ABC):
    """
    Abstract base parser for document processing.
    Each document type should implement its own parser.
    """
    
    def __init__(self, document_type: str):
        """
        Initialize base parser.
        
        Args:
            document_type: Type of document this parser handles
        """
        self.document_type = document_type
    
    @abstractmethod
    def parse(self, document: BaseDocument, raw_text: str) -> BaseDocument:
        """
        Parse raw text and extract structured data.
        Must be implemented by each document type parser.
        
        Args:
            document: Document instance to parse
            raw_text: Raw text content from OCR
            
        Returns:
            Updated document with parsed data
        """
        pass
    
    @abstractmethod
    def validate(self, document: BaseDocument) -> bool:
        """
        Validate parsed document data.
        Must be implemented by each document type parser.
        
        Args:
            document: Document to validate
            
        Returns:
            True if document is valid, False otherwise
        """
        pass
    
    def get_supported_extensions(self) -> list:
        """
        Get list of supported file extensions for this document type.
        
        Returns:
            List of supported file extensions
        """
        return [".pdf", ".jpg", ".jpeg", ".png", ".tiff"]
    
    def get_required_fields(self) -> list:
        """
        Get list of required fields for this document type.
        
        Returns:
            List of required field names
        """
        return []