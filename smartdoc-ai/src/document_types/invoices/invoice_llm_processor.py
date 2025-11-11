"""
Invoice-specific LLM processor for SmartDoc-AI.
Handles LLM-based extraction and validation of invoice data.
"""

import logging
from typing import Dict, Any, Optional
from datetime import datetime

from core.base_parser import BaseParser
from core.base_document import BaseDocument
from document_types.invoices.invoice_document import InvoiceDocument
from llm_parser.services.shared.llm_client import LLMClient
from llm_parser.services.shared.prompt_engine import PromptEngine


logger = logging.getLogger(__name__)


class InvoiceLLMProcessor(BaseParser):
    """
    Invoice-specific LLM processor.
    Uses DeepSeek API for advanced invoice data extraction and validation.
    """
    
    def __init__(self, document_type: str = "invoice"):
        """
        Initialize invoice LLM processor.
        
        Args:
            document_type: Document type (default: "invoice")
        """
        super().__init__(document_type)
        self.llm_client = LLMClient()
        self.prompt_engine = PromptEngine()
        
        # Invoice-specific configuration
        self.required_fields = [
            "invoice_number",
            "invoice_date", 
            "vendor_name",
            "total_amount",
            "currency"
        ]
        
        self.optional_fields = [
            "due_date",
            "vendor_address", 
            "customer_name",
            "customer_address",
            "tax_amount",
            "payment_terms",
            "line_items"
        ]
    
    async def parse(self, document: BaseDocument, raw_text: str) -> BaseDocument:
        """
        Parse invoice using LLM for advanced data extraction.
        
        Args:
            document: Invoice document to parse
            raw_text: Raw text content from OCR
            
        Returns:
            Updated invoice document with LLM-extracted data
        """
        if not isinstance(document, InvoiceDocument):
            logger.error("InvoiceLLMProcessor requires InvoiceDocument instance")
            return document
        
        logger.info(f"Processing invoice with LLM: {document.document_id}")
        
        try:
            # Generate invoice-specific prompt
            prompt = self._generate_invoice_prompt(raw_text)
            
            # Call LLM for structured data extraction
            llm_response = await self.llm_client.extract_structured_data(
                prompt=prompt,
                document_type="invoice",
                schema=self._get_invoice_schema()
            )
            
            # Parse LLM response and update document
            await self._update_document_from_llm_response(document, llm_response)
            
            # Validate the extracted data
            is_valid = self.validate(document)
            
            logger.info(
                f"Invoice LLM processing completed: {document.document_id}",
                valid=is_valid,
                vendor=document.vendor_name,
                amount=document.total_amount
            )
            
        except Exception as e:
            logger.error(f"LLM processing failed for invoice {document.document_id}: {e}")
            document.add_validation_error(f"LLM processing error: {str(e)}")
        
        return document
    
    def validate(self, document: BaseDocument) -> bool:
        """
        Validate LLM-extracted invoice data.
        
        Args:
            document: Invoice document to validate
            
        Returns:
            True if invoice data is valid, False otherwise
        """
        if not isinstance(document, InvoiceDocument):
            return False
        
        # Use the document's own validation
        return document.validate_structure()
    
    def _generate_invoice_prompt(self, raw_text: str) -> str:
        """
        Generate invoice-specific prompt for LLM.
        
        Args:
            raw_text: Raw OCR text content
            
        Returns:
            Formatted prompt for LLM
        """
        prompt_template = """
        You are an expert at extracting structured data from invoices. 
        Extract the following information from the invoice text below:
        
        REQUIRED FIELDS:
        - invoice_number: The unique invoice number/identifier
        - invoice_date: The date the invoice was issued (YYYY-MM-DD format)
        - vendor_name: The name of the company/person issuing the invoice
        - total_amount: The total amount to be paid (numeric value)
        - currency: The currency used (EUR, USD, etc.)
        
        OPTIONAL FIELDS:
        - due_date: Payment due date (YYYY-MM-DD format)
        - vendor_address: Complete address of the vendor
        - customer_name: Name of the customer/bill-to
        - customer_address: Address of the customer
        - tax_amount: Tax amount if separate from total
        - payment_terms: Payment terms and conditions
        - line_items: List of items with description, quantity, unit_price, total_price
        
        IMPORTANT: 
        - Return ONLY valid JSON format
        - Use null for missing values
        - Convert dates to ISO format (YYYY-MM-DD)
        - Extract numeric values as numbers, not strings
        - For line items, provide an array of objects
        
        INVOICE TEXT:
        {raw_text}
        
        Return JSON in this exact structure:
        {{
            "invoice_number": "string",
            "invoice_date": "YYYY-MM-DD",
            "due_date": "YYYY-MM-DD",
            "vendor_name": "string", 
            "vendor_address": "string",
            "customer_name": "string",
            "customer_address": "string",
            "total_amount": number,
            "tax_amount": number,
            "currency": "string",
            "payment_terms": "string",
            "line_items": [
                {{
                    "description": "string",
                    "quantity": number,
                    "unit_price": number,
                    "total_price": number
                }}
            ]
        }}
        """
        
        return prompt_template.format(raw_text=raw_text)
    
    def _get_invoice_schema(self) -> Dict[str, Any]:
        """
        Get JSON schema for invoice data validation.
        
        Returns:
            JSON schema for invoice data
        """
        return {
            "type": "object",
            "required": ["invoice_number", "invoice_date", "vendor_name", "total_amount", "currency"],
            "properties": {
                "invoice_number": {"type": "string"},
                "invoice_date": {"type": "string", "format": "date"},
                "due_date": {"type": ["string", "null"], "format": "date"},
                "vendor_name": {"type": "string"},
                "vendor_address": {"type": ["string", "null"]},
                "customer_name": {"type": ["string", "null"]},
                "customer_address": {"type": ["string", "null"]},
                "total_amount": {"type": "number", "minimum": 0},
                "tax_amount": {"type": ["number", "null"], "minimum": 0},
                "currency": {"type": "string"},
                "payment_terms": {"type": ["string", "null"]},
                "line_items": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "description": {"type": "string"},
                            "quantity": {"type": "number", "minimum": 0},
                            "unit_price": {"type": "number", "minimum": 0},
                            "total_price": {"type": "number", "minimum": 0}
                        }
                    }
                }
            }
        }
    
    async def _update_document_from_llm_response(
        self, 
        document: InvoiceDocument, 
        llm_response: Dict[str, Any]
    ) -> None:
        """
        Update invoice document with data from LLM response.
        
        Args:
            document: Invoice document to update
            llm_response: LLM response data
        """
        try:
            # Update basic fields
            document.invoice_number = llm_response.get("invoice_number", "")
            document.vendor_name = llm_response.get("vendor_name", "")
            document.vendor_address = llm_response.get("vendor_address", "")
            document.customer_name = llm_response.get("customer_name", "")
            document.customer_address = llm_response.get("customer_address", "")
            document.total_amount = llm_response.get("total_amount", 0.0)
            document.tax_amount = llm_response.get("tax_amount", 0.0)
            document.currency = llm_response.get("currency", "EUR")
            document.payment_terms = llm_response.get("payment_terms", "")
            
            # Parse dates
            if llm_response.get("invoice_date"):
                try:
                    document.invoice_date = datetime.fromisoformat(llm_response["invoice_date"])
                except ValueError:
                    logger.warning(f"Invalid invoice date format: {llm_response['invoice_date']}")
            
            if llm_response.get("due_date"):
                try:
                    document.due_date = datetime.fromisoformat(llm_response["due_date"])
                except ValueError:
                    logger.warning(f"Invalid due date format: {llm_response['due_date']}")
            
            # Process line items
            line_items = llm_response.get("line_items", [])
            document.line_items = []
            
            for item in line_items:
                document.add_line_item(
                    description=item.get("description", ""),
                    quantity=item.get("quantity", 0),
                    unit_price=item.get("unit_price", 0),
                    total_price=item.get("total_price")
                )
            
            # Update document status
            document.update_status(document.status)
            
            logger.debug(
                f"Updated invoice document from LLM response: {document.document_id}",
                fields_extracted=len([v for v in llm_response.values() if v]),
                line_items_count=len(line_items)
            )
            
        except Exception as e:
            logger.error(f"Failed to update document from LLM response: {e}")
            raise
    
    def get_required_fields(self) -> list:
        """Get list of required fields for invoices."""
        return self.required_fields
    
    def get_optional_fields(self) -> list:
        """Get list of optional fields for invoices."""
        return self.optional_fields
    
    def get_supported_extensions(self) -> list:
        """Get list of supported file extensions for invoices."""
        return [".pdf", ".jpg", ".jpeg", ".png", ".tiff"]