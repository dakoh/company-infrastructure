"""
Invoice document implementation for SmartDoc-AI.
Extends base document with invoice-specific functionality.
"""

from typing import Dict, Any, List
from datetime import datetime
from core.base_document import BaseDocument, DocumentStatus


class InvoiceDocument(BaseDocument):
    """
    Invoice-specific document implementation.
    Handles invoice data structure and validation.
    """
    
    def __init__(self, document_id: str, original_filename: str):
        """
        Initialize invoice document.
        
        Args:
            document_id: Unique document identifier
            original_filename: Original filename
        """
        super().__init__(document_id, "invoice", original_filename)
        
        # Invoice-specific fields
        self.invoice_number: str = ""
        self.invoice_date: datetime = None
        self.due_date: datetime = None
        self.vendor_name: str = ""
        self.vendor_address: str = ""
        self.customer_name: str = ""
        self.customer_address: str = ""
        self.total_amount: float = 0.0
        self.tax_amount: float = 0.0
        self.line_items: List[Dict[str, Any]] = []
        self.currency: str = "EUR"
        self.payment_terms: str = ""
    
    def extract_required_fields(self) -> Dict[str, Any]:
        """
        Extract required fields for invoice documents.
        
        Returns:
            Dictionary of extracted required fields
        """
        return {
            "invoice_number": self.invoice_number,
            "invoice_date": self.invoice_date.isoformat() if self.invoice_date else None,
            "vendor_name": self.vendor_name,
            "total_amount": self.total_amount,
            "currency": self.currency
        }
    
    def validate_structure(self) -> bool:
        """
        Validate invoice document structure and required fields.
        
        Returns:
            True if invoice structure is valid, False otherwise
        """
        self.validation_errors.clear()
        
        # Validate required fields
        if not self.invoice_number:
            self.add_validation_error("Invoice number is required")
        
        if not self.invoice_date:
            self.add_validation_error("Invoice date is required")
        
        if not self.vendor_name:
            self.add_validation_error("Vendor name is required")
        
        if self.total_amount <= 0:
            self.add_validation_error("Total amount must be positive")
        
        if not self.currency:
            self.add_validation_error("Currency is required")
        
        # Validate dates
        if self.invoice_date and self.due_date:
            if self.due_date < self.invoice_date:
                self.add_validation_error("Due date cannot be before invoice date")
        
        # Validate line items
        if self.line_items:
            for i, item in enumerate(self.line_items):
                if not item.get("description"):
                    self.add_validation_error(f"Line item {i+1} missing description")
                if not item.get("quantity"):
                    self.add_validation_error(f"Line item {i+1} missing quantity")
                if not item.get("unit_price"):
                    self.add_validation_error(f"Line item {i+1} missing unit price")
        
        return len(self.validation_errors) == 0
    
    def add_line_item(
        self,
        description: str,
        quantity: float,
        unit_price: float,
        total_price: float = None
    ) -> None:
        """
        Add a line item to the invoice.
        
        Args:
            description: Item description
            quantity: Item quantity
            unit_price: Price per unit
            total_price: Total price (calculated if not provided)
        """
        if total_price is None:
            total_price = quantity * unit_price
        
        line_item = {
            "description": description,
            "quantity": quantity,
            "unit_price": unit_price,
            "total_price": total_price
        }
        
        self.line_items.append(line_item)
    
    def calculate_totals(self) -> None:
        """Calculate total amount from line items."""
        if self.line_items:
            self.total_amount = sum(item.get("total_price", 0) for item in self.line_items)
    
    def to_dict(self) -> Dict[str, Any]:
        """
        Convert invoice document to dictionary for serialization.
        
        Returns:
            Dictionary representation of invoice document
        """
        base_dict = super().to_dict()
        
        # Add invoice-specific fields
        invoice_dict = {
            "invoice_number": self.invoice_number,
            "invoice_date": self.invoice_date.isoformat() if self.invoice_date else None,
            "due_date": self.due_date.isoformat() if self.due_date else None,
            "vendor_name": self.vendor_name,
            "vendor_address": self.vendor_address,
            "customer_name": self.customer_name,
            "customer_address": self.customer_address,
            "total_amount": self.total_amount,
            "tax_amount": self.tax_amount,
            "line_items": self.line_items,
            "currency": self.currency,
            "payment_terms": self.payment_terms
        }
        
        base_dict.update(invoice_dict)
        return base_dict
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'InvoiceDocument':
        """
        Create invoice document from dictionary.
        
        Args:
            data: Dictionary containing invoice data
            
        Returns:
            InvoiceDocument instance
        """
        document = cls(
            document_id=data["document_id"],
            original_filename=data["original_filename"]
        )
        
        # Set base document fields
        document.status = DocumentStatus(data["status"])
        document.created_at = datetime.fromisoformat(data["created_at"])
        document.updated_at = datetime.fromisoformat(data["updated_at"])
        document.metadata = data.get("metadata", {})
        document.raw_content = data.get("raw_content")
        document.parsed_data = data.get("parsed_data", {})
        document.validation_errors = data.get("validation_errors", [])
        
        # Set invoice-specific fields
        document.invoice_number = data.get("invoice_number", "")
        document.vendor_name = data.get("vendor_name", "")
        document.vendor_address = data.get("vendor_address", "")
        document.customer_name = data.get("customer_name", "")
        document.customer_address = data.get("customer_address", "")
        document.total_amount = data.get("total_amount", 0.0)
        document.tax_amount = data.get("tax_amount", 0.0)
        document.line_items = data.get("line_items", [])
        document.currency = data.get("currency", "EUR")
        document.payment_terms = data.get("payment_terms", "")
        
        # Parse dates
        if data.get("invoice_date"):
            document.invoice_date = datetime.fromisoformat(data["invoice_date"])
        if data.get("due_date"):
            document.due_date = datetime.fromisoformat(data["due_date"])
        
        return document