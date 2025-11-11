"""
Document type registry for dynamic discovery and registration of document types.
Enables plug-and-play architecture for multiple document types.
"""

import importlib
import logging
from typing import Dict, Any, Optional, Type, List
from .base_document import BaseDocument
from .base_parser import BaseParser


logger = logging.getLogger(__name__)


class DocumentRegistry:
    """
    Registry for managing document types and their associated parsers.
    Supports dynamic discovery and registration of document types.
    """
    
    def __init__(self):
        """Initialize empty document registry."""
        self._document_types: Dict[str, Dict[str, Any]] = {}
        self._parsers: Dict[str, Type[BaseParser]] = {}
    
    def register_document_type(
        self,
        document_type: str,
        document_class: Type[BaseDocument],
        parser_class: Type[BaseParser],
        supported_extensions: List[str],
        enabled: bool = True
    ) -> None:
        """
        Register a new document type in the registry.
        
        Args:
            document_type: Unique identifier for the document type
            document_class: Document class for this type
            parser_class: Parser class for this document type
            supported_extensions: List of supported file extensions
            enabled: Whether this document type is enabled
        """
        if document_type in self._document_types:
            logger.warning(f"Document type '{document_type}' is already registered. Overwriting.")
        
        self._document_types[document_type] = {
            "document_class": document_class,
            "parser_class": parser_class,
            "supported_extensions": supported_extensions,
            "enabled": enabled
        }
        
        logger.info(f"Registered document type: {document_type}")
    
    def get_document_class(self, document_type: str) -> Optional[Type[BaseDocument]]:
        """
        Get document class for specified document type.
        
        Args:
            document_type: Document type identifier
            
        Returns:
            Document class if found, None otherwise
        """
        doc_info = self._document_types.get(document_type)
        return doc_info.get("document_class") if doc_info else None
    
    def get_parser_class(self, document_type: str) -> Optional[Type[BaseParser]]:
        """
        Get parser class for specified document type.
        
        Args:
            document_type: Document type identifier
            
        Returns:
            Parser class if found, None otherwise
        """
        doc_info = self._document_types.get(document_type)
        return doc_info.get("parser_class") if doc_info else None
    
    def create_parser_instance(self, document_type: str) -> Optional[BaseParser]:
        """
        Create parser instance for specified document type.
        
        Args:
            document_type: Document type identifier
            
        Returns:
            Parser instance if found, None otherwise
        """
        parser_class = self.get_parser_class(document_type)
        return parser_class(document_type) if parser_class else None
    
    def get_supported_extensions(self, document_type: str) -> List[str]:
        """
        Get supported file extensions for document type.
        
        Args:
            document_type: Document type identifier
            
        Returns:
            List of supported file extensions
        """
        doc_info = self._document_types.get(document_type)
        return doc_info.get("supported_extensions", []) if doc_info else []
    
    def is_document_type_enabled(self, document_type: str) -> bool:
        """
        Check if document type is enabled.
        
        Args:
            document_type: Document type identifier
            
        Returns:
            True if document type is enabled, False otherwise
        """
        doc_info = self._document_types.get(document_type)
        return doc_info.get("enabled", False) if doc_info else False
    
    def get_available_document_types(self) -> List[str]:
        """
        Get list of all available document types.
        
        Returns:
            List of document type identifiers
        """
        return list(self._document_types.keys())
    
    def get_enabled_document_types(self) -> List[str]:
        """
        Get list of enabled document types.
        
        Returns:
            List of enabled document type identifiers
        """
        return [
            doc_type for doc_type, info in self._document_types.items()
            if info.get("enabled", False)
        ]
    
    def auto_discover_document_types(self, package_path: str = "document_types") -> None:
        """
        Automatically discover and register document types from package.
        
        Args:
            package_path: Python package path to search for document types
        """
        try:
            package = importlib.import_module(package_path)
            
            if hasattr(package, 'DISCOVERABLE_DOCUMENT_TYPES'):
                for doc_type_config in package.DISCOVERABLE_DOCUMENT_TYPES:
                    self.register_document_type(**doc_type_config)
                    logger.info(f"Auto-discovered document type: {doc_type_config['document_type']}")
            else:
                logger.warning(f"No discoverable document types found in {package_path}")
                
        except ImportError as e:
            logger.error(f"Failed to auto-discover document types from {package_path}: {e}")
    
    def clear_registry(self) -> None:
        """Clear all registered document types."""
        self._document_types.clear()
        logger.info("Document registry cleared")


# Global registry instance
document_registry = DocumentRegistry()