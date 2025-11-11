"""
Invoice document type module for SmartDoc-AI.
Registers invoice processing capabilities with the document type system.
"""

import logging
from core.document_registry import document_registry
from .invoice_document import InvoiceDocument
from .invoice_parser import InvoiceParser


logger = logging.getLogger(__name__)


def register_document_type() -> None:
    """
    Register invoice document type with the global registry.
    Called automatically during document type discovery.
    """
    document_registry.register_document_type(
        document_type="invoice",
        document_class=InvoiceDocument,
        parser_class=InvoiceParser,
        supported_extensions=[".pdf", ".jpg", ".jpeg", ".png", ".tiff"],
        enabled=True
    )
    logger.info("Invoice document type registered successfully")


# Auto-register when module is imported
try:
    register_document_type()
except Exception as e:
    logger.error(f"Failed to register invoice document type: {e}")