"""
Base document type implementation for common document type functionality.
Provides utilities for creating new document types.
"""

from typing import List, Type, Dict, Any
from core.base_document import BaseDocument
from core.base_parser import BaseParser
from core.document_registry import document_registry


class BaseDocumentType:
    """
    Base class for document type implementations.
    Provides common functionality and registration helpers.
    """
    
    def __init__(
        self,
        document_type: str,
        document_class: Type[BaseDocument],
        parser_class: Type[BaseParser],
        supported_extensions: List[str]
    ):
        """
        Initialize base document type.
        
        Args:
            document_type: Unique identifier for this document type
            document_class: Document class implementation
            parser_class: Parser class implementation
            supported_extensions: List of supported file extensions
        """
        self.document_type = document_type
        self.document_class = document_class
        self.parser_class = parser_class
        self.supported_extensions = supported_extensions
    
    def register(self, enabled: bool = True) -> None:
        """
        Register this document type in the global registry.
        
        Args:
            enabled: Whether this document type is enabled by default
        """
        document_registry.register_document_type(
            document_type=self.document_type,
            document_class=self.document_class,
            parser_class=self.parser_class,
            supported_extensions=self.supported_extensions,
            enabled=enabled
        )
    
    def create_document(self, document_id: str, original_filename: str) -> BaseDocument:
        """
        Create a new document instance of this type.
        
        Args:
            document_id: Unique document identifier
            original_filename: Original filename
            
        Returns:
            Document instance
        """
        return self.document_class(
            document_id=document_id,
            document_type=self.document_type,
            original_filename=original_filename
        )
    
    def create_parser(self) -> BaseParser:
        """
        Create a new parser instance for this document type.
        
        Returns:
            Parser instance
        """
        return self.parser_class(self.document_type)
    
    def get_configuration(self) -> Dict[str, Any]:
        """
        Get configuration for this document type.
        
        Returns:
            Dictionary with document type configuration
        """
        return {
            "document_type": self.document_type,
            "document_class": self.document_class.__name__,
            "parser_class": self.parser_class.__name__,
            "supported_extensions": self.supported_extensions,
            "enabled": document_registry.is_document_type_enabled(self.document_type)
        }