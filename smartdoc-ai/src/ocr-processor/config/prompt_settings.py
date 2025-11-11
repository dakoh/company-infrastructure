# SmartDoc-AI/src/shared_lib/prompt_management/prompt_settings.py

"""
Centralized prompt management for SmartDoc-AI services.
PEP 8 compliant with comprehensive type hints and documentation.
"""

from typing import Dict, Any


class PromptSettings:
    """
    Centralized prompt configuration for SmartDoc-AI.
    
    All prompts are stored as class attributes for easy access and maintenance.
    """
    
    # Base template for document extraction
    DOCUMENT_EXTRACTION_BASE: str = (
        "Du bist ein Dokumenten-Parser für die SmartDoc-AI Plattform. {anonymization_notice}\n"
        "Analysiere den folgenden rohen OCR-Text:\n\n"
        "--- START OCR TEXT ---\n"
        "{ocr_text}\n"
        "--- ENDE OCR TEXT ---\n\n"
        "Extrahiere alle relevanten Daten und gib das Ergebnis NUR als JSON zurück, "
        "das dieser Struktur folgt. Gib bei fehlenden Werten null oder einen "
        "leeren String zurück.\n\n"
        "{json_schema}\n\n"
        "WICHTIG: Gib NUR das JSON-Objekt zurück, ohne zusätzlichen Text, "
        "Kommentare oder Markdown-Formatierung wie ```json."
    )
    
    # Invoice JSON schema
    INVOICE_JSON_SCHEMA: str = """{
  "invoice_info": {
    "invoice_number": "...",
    "invoice_date": "YYYY-MM-DD",
    "due_date": "YYYY-MM-DD", 
    "currency": "CHF/EUR/USD"
  },
  "supplier": {
    "name": "...",
    "address": "...",
    "email": "...",
    "phone": "...",
    "iban": "...",
    "vat_number": "..."
  },
  "customer": {
    "name": "...",
    "address": "..."
  },
  "items": [
    {
      "description": "...",
      "quantity": 0.0,
      "unit": "Stk/H/Tag/Box/KG",
      "unit_price": 0.0,
      "total": 0.0
    }
  ],
  "amounts": {
    "net_amount": 0.0,
    "vat_rate": 0.0,
    "vat_amount": 0.0,
    "total_amount": 0.0
  },
  "plausibility_check": {
    "is_valid": true,
    "message": "...",
    "validation_errors": []
  }
}"""
    
    # Anonymization notices
    ANONYMIZATION_NOTICE_ACTIVE: str = (
        "Der Text enthält Platzhalter (z.B. COMPANY_0001, EMAIL_0001) für sensitive "
        "Daten. Extrahiere die Daten **genau in dieser Platzhalterform**."
    )
    
    ANONYMIZATION_NOTICE_INACTIVE: str = (
        "Extrahiere die Daten in ihrer Klartextform."
    )
    
    # Document type specific prompts
    DOCUMENT_TYPE_PROMPTS: Dict[str, Dict[str, str]] = {
        "invoice": {
            "instruction": "Analysiere dies als Rechnung und extrahiere Rechnungsdaten.",
            "schema": INVOICE_JSON_SCHEMA
        },
        "purchase_order": {
            "instruction": "Analysiere dies als Bestellung und extrahiere Bestelldaten.",
            "schema": """{
  "order_info": {
    "order_number": "...",
    "order_date": "YYYY-MM-DD",
    "delivery_date": "YYYY-MM-DD"
  },
  "supplier": {
    "name": "...",
    "address": "..."
  },
  "customer": {
    "name": "...", 
    "address": "..."
  },
  "items": [
    {
      "description": "...",
      "quantity": 0.0,
      "unit": "Stk/KG",
      "unit_price": 0.0,
      "total": 0.0
    }
  ],
  "amounts": {
    "total_amount": 0.0
  }
}"""
        },
        "contract": {
            "instruction": "Analysiere dies als Vertrag und extrahiere Vertragsdaten.",
            "schema": """{
  "contract_info": {
    "contract_number": "...",
    "signature_date": "YYYY-MM-DD",
    "valid_from": "YYYY-MM-DD",
    "valid_until": "YYYY-MM-DD"
  },
  "parties": [
    {
      "name": "...",
      "role": "customer/supplier",
      "address": "..."
    }
  ],
  "terms": {
    "payment_terms": "...",
    "delivery_terms": "..."
  }
}"""
        }
    }
    
    @classmethod
    def get_extraction_prompt(
        cls,
        ocr_text: str,
        document_type: str = "invoice",
        anonymized: bool = True
    ) -> str:
        """
        Get the complete document extraction prompt.
        
        Args:
            ocr_text: The OCR text to analyze
            document_type: Type of document being processed
            anonymized: Whether the text contains anonymized placeholders
            
        Returns:
            Complete formatted prompt string
        """
        # Get document type configuration
        doc_config = cls.DOCUMENT_TYPE_PROMPTS.get(
            document_type,
            cls.DOCUMENT_TYPE_PROMPTS["invoice"]
        )
        
        # Select appropriate anonymization notice
        anonymization_notice = (
            cls.ANONYMIZATION_NOTICE_ACTIVE if anonymized
            else cls.ANONYMIZATION_NOTICE_INACTIVE
        )
        
        # Truncate OCR text if too long (respect API limits)
        safe_ocr_text = ocr_text[:12000]  # Leave room for prompt template
        
        prompt = cls.DOCUMENT_EXTRACTION_BASE.format(
            anonymization_notice=anonymization_notice,
            ocr_text=safe_ocr_text,
            json_schema=doc_config["schema"]
        )
        
        # Add document type specific instructions
        prompt = f"{doc_config['instruction']}\n\n{prompt}"
        
        return prompt
    
    @classmethod
    def get_available_document_types(cls) -> list[str]:
        """
        Get list of available document types.
        
        Returns:
            List of supported document types
        """
        return list(cls.DOCUMENT_TYPE_PROMPTS.keys())


class SystemPrompts:
    """System-level prompts for different AI models."""
    
    DEEPSEEK_SYSTEM_PROMPT: str = (
        "Du bist ein spezialisierter Dokumenten-Parser für die SmartDoc-AI Plattform. "
        "Deine Aufgabe ist es, unstrukturierte OCR-Texte in strukturierte JSON-Daten "
        "zu transformieren. Sei präzise, konsistent und folge immer dem vorgegebenen "
        "JSON-Schema. Gib NUR JSON zurück, ohne Erklärungen oder zusätzlichen Text."
    )
    
    @classmethod
    def get_system_prompt(cls, model_type: str = "deepseek") -> str:
        """
        Get system prompt for specific AI model.
        
        Args:
            model_type: Type of AI model
            
        Returns:
            Appropriate system prompt string
        """
        prompts = {
            "deepseek": cls.DEEPSEEK_SYSTEM_PROMPT,
        }
        
        return prompts.get(model_type.lower(), cls.DEEPSEEK_SYSTEM_PROMPT)


# Convenience functions
def get_extraction_prompt(
    ocr_text: str,
    document_type: str = "invoice",
    anonymized: bool = True
) -> str:
    """
    Convenience function to get extraction prompt.
    
    Args:
        ocr_text: The OCR text to analyze
        document_type: Type of document being processed
        anonymized: Whether text contains anonymized placeholders
        
    Returns:
        Complete formatted prompt string
    """
    return PromptSettings.get_extraction_prompt(ocr_text, document_type, anonymized)


def get_system_prompt(model_type: str = "deepseek") -> str:
    """
    Convenience function to get system prompt.
    
    Args:
        model_type: Type of AI model
        
    Returns:
        System prompt string
    """
    return SystemPrompts.get_system_prompt(model_type)