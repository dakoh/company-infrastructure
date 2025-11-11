"""
Document types package for SmartDoc-AI.
Dynamic discovery and registration of document type plugins.
"""

import importlib
import pkgutil
import logging
from typing import List, Dict, Any
from core.document_registry import document_registry


logger = logging.getLogger(__name__)

# Configuration for discoverable document types
DISCOVERABLE_DOCUMENT_TYPES: List[Dict[str, Any]] = []


def discover_document_types() -> None:
    """
    Discover and register all available document types in this package.
    Automatically imports all submodules and registers their document types.
    """
    try:
        # Import the current package
        package = importlib.import_module(__name__)
        
        # Discover all submodules in this package
        for _, module_name, is_pkg in pkgutil.iter_modules(package.__path__):
            if is_pkg:  # Only consider subpackages (document type modules)
                try:
                    # Import the document type module
                    full_module_name = f"{__name__}.{module_name}"
                    doc_type_module = importlib.import_module(full_module_name)
                    
                    # Check if the module has registration function
                    if hasattr(doc_type_module, 'register_document_type'):
                        doc_type_module.register_document_type()
                        logger.info(f"Successfully registered document type: {module_name}")
                    else:
                        logger.warning(f"Document type module {module_name} has no registration function")
                        
                except ImportError as e:
                    logger.error(f"Failed to import document type module {module_name}: {e}")
                except Exception as e:
                    logger.error(f"Error registering document type {module_name}: {e}")
                    
    except Exception as e:
        logger.error(f"Failed to discover document types: {e}")


def initialize_document_types() -> None:
    """
    Initialize document type system.
    Should be called at application startup.
    """
    logger.info("Initializing document type system...")
    discover_document_types()
    
    enabled_types = document_registry.get_enabled_document_types()
    logger.info(f"Document types initialized. Enabled types: {enabled_types}")


# Auto-initialize on package import
try:
    initialize_document_types()
except Exception as e:
    logger.error(f"Failed to auto-initialize document types: {e}")