"""
Invoice-specific parser implementation for SmartDoc-AI.
Handles parsing and validation of invoice documents using LLM.
"""

import re
import logging
from typing import Dict, Any, Optional
from datetime import datetime

from core.base_parser import BaseParser
from core.base_document import BaseDocument
from .invoice_document import InvoiceDocument


logger = logging.getLogger(__name__)


class InvoiceParser(BaseParser):
    """
    Invoice-specific parser implementation.
    Uses LLM and rule-based parsing to extract invoice data.
    """
    
    def __init__(self, document_type: str = "invoice"):
        """
        Initialize invoice parser.
        
        Args:
            document_type: Document type (default: "invoice")
        """
        super().__init__(document_type)
        self.required_fields = [
            "invoice_number",
            "invoice_date", 
            "vendor_name",
            "total_amount",
            "currency"
        ]
    
    def parse(self, document: BaseDocument, raw_text: str) -> BaseDocument:
        """
        Parse raw text and extract invoice data.
        
        Args:
            document: Document instance to parse
            raw_text: Raw text content from OCR
            
        Returns:
            Updated document with parsed invoice data
        """
        if not isinstance(document, InvoiceDocument):
            logger.error("InvoiceParser requires InvoiceDocument instance")
            return document
        
        logger.info(f"Parsing invoice document: {document.document_id}")
        
        try:
            # Store raw content
            document.raw_content = raw_text
            
            # Apply rule-based parsing first
            self._apply_rule_based_parsing(document, raw_text)
            
            # Store parsed data for LLM processing
            document.parsed_data = {
                "raw_text": raw_text,
                "rule_based_extraction": self._extract_rule_based_data(document),
                "confidence_score": self._calculate_confidence(document, raw_text)
            }
            
            document.update_status(document.status)  # Keep current status
            logger.info(f"Invoice parsing completed for: {document.document_id}")
            
        except Exception as e:
            logger.error(f"Error parsing invoice {document.document_id}: {e}")
            document.add_validation_error(f"Parsing error: {str(e)}")
        
        return document
    
    def validate(self, document: BaseDocument) -> bool:
        """
        Validate parsed invoice data.
        
        Args:
            document: Invoice document to validate
            
        Returns:
            True if invoice is valid, False otherwise
        """
        if not isinstance(document, InvoiceDocument):
            return False
        
        # Use the document's own validation
        return document.validate_structure()
    
    def _apply_rule_based_parsing(self, document: InvoiceDocument, raw_text: str) -> None:
        """
        Apply rule-based parsing to extract basic invoice information.
        
        Args:
            document: Invoice document to update
            raw_text: Raw text content
        """
        # Extract invoice number patterns
        invoice_number = self._extract_invoice_number(raw_text)
        if invoice_number:
            document.invoice_number = invoice_number
        
        # Extract dates
        dates = self._extract_dates(raw_text)
        if dates.get("invoice_date"):
            document.invoice_date = dates["invoice_date"]
        if dates.get("due_date"):
            document.due_date = dates["due_date"]
        
        # Extract amounts
        amounts = self._extract_amounts(raw_text)
        if amounts.get("total"):
            document.total_amount = amounts["total"]
        if amounts.get("tax"):
            document.tax_amount = amounts["tax"]
        
        # Extract currency
        currency = self._extract_currency(raw_text)
        if currency:
            document.currency = currency
        
        # Extract vendor information (basic pattern matching)
        vendor_info = self._extract_vendor_info(raw_text)
        if vendor_info.get("name"):
            document.vendor_name = vendor_info["name"]
        if vendor_info.get("address"):
            document.vendor_address = vendor_info["address"]
    
    def _extract_invoice_number(self, text: str) -> Optional[str]:
        """Extract invoice number using pattern matching."""
        patterns = [
            r'Invoice\s*(?:No\.?|Number|#)\s*:?\s*([A-Z0-9\-]+)',
            r'Rechnung\s*(?:Nr\.?|Nummer)\s*:?\s*([A-Z0-9\-]+)',
            r'INV-\d+',
            r'R-\d+',
            r'\b\d{4,}-\d{2,}\b'  # Pattern like 2024-001
        ]
        
        for pattern in patterns:
            match = re.search(pattern, text, re.IGNORECASE)
            if match:
                return match.group(1).strip()
        
        return None
    
    def _extract_dates(self, text: str) -> Dict[str, Optional[datetime]]:
        """Extract invoice and due dates from text."""
        dates = {"invoice_date": None, "due_date": None}
        
        date_patterns = [
            r'(\d{1,2}[/\-\.]\d{1,2}[/\-\.]\d{2,4})',  # DD/MM/YYYY
            r'(\d{4}[/\-\.]\d{1,2}[/\-\.]\d{1,2})',    # YYYY/MM/DD
        ]
        
        # Look for date labels
        invoice_date_patterns = [
            r'Invoice\s+Date\s*:?\s*(\d{1,2}[/\-\.]\d{1,2}[/\-\.]\d{2,4})',
            r'Rechnungsdatum\s*:?\s*(\d{1,2}[/\-\.]\d{1,2}[/\-\.]\d{2,4})',
            r'Date\s*:?\s*(\d{1,2}[/\-\.]\d{1,2}[/\-\.]\d{2,4})'
        ]
        
        due_date_patterns = [
            r'Due\s+Date\s*:?\s*(\d{1,2}[/\-\.]\d{1,2}[/\-\.]\d{2,4})',
            r'Fälligkeitsdatum\s*:?\s*(\d{1,2}[/\-\.]\d{1,2}[/\-\.]\d{2,4})',
        ]
        
        # Try to find labeled dates first
        for pattern in invoice_date_patterns:
            match = re.search(pattern, text, re.IGNORECASE)
            if match:
                try:
                    dates["invoice_date"] = datetime.strptime(match.group(1), "%d/%m/%Y")
                    break
                except ValueError:
                    continue
        
        for pattern in due_date_patterns:
            match = re.search(pattern, text, re.IGNORECASE)
            if match:
                try:
                    dates["due_date"] = datetime.strptime(match.group(1), "%d/%m/%Y")
                    break
                except ValueError:
                    continue
        
        return dates
    
    def _extract_amounts(self, text: str) -> Dict[str, float]:
        """Extract total and tax amounts from text."""
        amounts = {"total": 0.0, "tax": 0.0}
        
        amount_patterns = [
            r'Total\s*:?\s*[€$]?\s*(\d+[.,]\d+)',
            r'Gesamt\s*:?\s*[€$]?\s*(\d+[.,]\d+)',
            r'Summe\s*:?\s*[€$]?\s*(\d+[.,]\d+)',
            r'Amount\s+Due\s*:?\s*[€$]?\s*(\d+[.,]\d+)'
        ]
        
        tax_patterns = [
            r'Tax\s*:?\s*[€$]?\s*(\d+[.,]\d+)',
            r'MwSt\s*:?\s*[€$]?\s*(\d+[.,]\d+)',
            r'USt\s*:?\s*[€$]?\s*(\d+[.,]\d+)',
        ]
        
        for pattern in amount_patterns:
            match = re.search(pattern, text, re.IGNORECASE)
            if match:
                try:
                    amounts["total"] = float(match.group(1).replace(',', '.'))
                    break
                except ValueError:
                    continue
        
        for pattern in tax_patterns:
            match = re.search(pattern, text, re.IGNORECASE)
            if match:
                try:
                    amounts["tax"] = float(match.group(1).replace(',', '.'))
                    break
                except ValueError:
                    continue
        
        return amounts
    
    def _extract_currency(self, text: str) -> Optional[str]:
        """Extract currency from text."""
        currency_patterns = [
            r'[€]',  # Euro symbol
            r'EUR',   # EUR code
            r'USD',   # USD code
            r'[$]',   # Dollar symbol
            r'CHF',   # Swiss Franc
            r'GBP',   # British Pound
        ]
        
        for pattern in currency_patterns:
            if re.search(pattern, text):
                if '€' in pattern or 'EUR' in pattern:
                    return "EUR"
                elif '$' in pattern or 'USD' in pattern:
                    return "USD"
                elif 'CHF' in pattern:
                    return "CHF"
                elif 'GBP' in pattern:
                    return "GBP"
        
        return "EUR"  # Default to EUR
    
    def _extract_vendor_info(self, text: str) -> Dict[str, str]:
        """Extract basic vendor information from text."""
        vendor_info = {"name": "", "address": ""}
        
        # Simple pattern for vendor name (appears early in document)
        lines = text.split('\n')
        for i, line in enumerate(lines[:10]):  # Check first 10 lines
            line = line.strip()
            if line and len(line) > 5 and len(line) < 100:
                # Basic heuristic: vendor name often appears early and is not a date/amount
                if not re.search(r'\d+[.,]\d+', line) and not re.search(r'\d{1,2}[/\-\.]\d{1,2}[/\-\.]\d{2,4}', line):
                    vendor_info["name"] = line
                    break
        
        return vendor_info
    
    def _extract_rule_based_data(self, document: InvoiceDocument) -> Dict[str, Any]:
        """Extract rule-based data for logging and analysis."""
        return {
            "invoice_number": document.invoice_number,
            "invoice_date": document.invoice_date.isoformat() if document.invoice_date else None,
            "vendor_name": document.vendor_name,
            "total_amount": document.total_amount,
            "currency": document.currency,
            "extraction_method": "rule_based"
        }
    
    def _calculate_confidence(self, document: InvoiceDocument, raw_text: str) -> float:
        """
        Calculate confidence score for the parsing results.
        
        Args:
            document: Parsed invoice document
            raw_text: Original raw text
            
        Returns:
            Confidence score between 0.0 and 1.0
        """
        confidence_factors = 0
        total_factors = 5  # Number of factors we check
        
        if document.invoice_number:
            confidence_factors += 1
        
        if document.invoice_date:
            confidence_factors += 1
        
        if document.vendor_name and len(document.vendor_name) > 2:
            confidence_factors += 1
        
        if document.total_amount > 0:
            confidence_factors += 1
        
        if document.currency:
            confidence_factors += 1
        
        return confidence_factors / total_factors
    
    def get_required_fields(self) -> list:
        """Get list of required fields for invoices."""
        return self.required_fields
    
    def get_supported_extensions(self) -> list:
        """Get list of supported file extensions for invoices."""
        return [".pdf", ".jpg", ".jpeg", ".png", ".tiff"]