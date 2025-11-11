# company-infrastructure/smartdoc-ai/tests/test_llm_parser.py
"""
Tests for LLM-Parser service.
"""

import pytest
import asyncio
from unittest.mock import Mock, AsyncMock, patch

from services.llm_orchestrator import LlmOrchestrator
from src.core.base_document import BaseDocument


class TestLlmOrchestrator:
    """Test LLM Orchestrator functionality."""
    
    @pytest.fixture
    def llm_orchestrator(self):
        """Create LLM orchestrator instance."""
        return LlmOrchestrator()
    
    @pytest.fixture
    def sample_document_data(self):
        """Sample document data for testing."""
        return {
            "file_id": "test-file-123",
            "document_type": "invoice",
            "anonymized_text": "RECHNUNG Rechnungsnummer: INV-2024-001",
            "filename": "test.pdf"
        }
    
    @pytest.mark.asyncio
    async def test_validate_document_data_success(self, llm_orchestrator, sample_document_data):
        """Test successful document data validation."""
        result = llm_orchestrator._validate_document_data(sample_document_data)
        
        assert result is True
    
    @pytest.mark.asyncio
    async def test_validate_document_data_missing_fields(self, llm_orchestrator):
        """Test document data validation with missing fields."""
        invalid_data = {
            "file_id": "test-123"
            # missing anonymized_text
        }
        
        result = llm_orchestrator._validate_document_data(invalid_data)
        
        assert result is False
    
    @pytest.mark.asyncio
    async def test_get_processor_for_type(self, llm_orchestrator):
        """Test getting processor for document type."""
        # Mock the document registry
        with patch('services.llm_orchestrator.document_registry') as mock_registry:
            mock_processor_class = Mock()
            mock_registry.get_parser_class.return_value = mock_processor_class
            
            processor = llm_orchestrator._get_processor_for_type("invoice")
            
            assert processor is not None
            mock_registry.get_parser_class.assert_called_with("invoice")
    
    @pytest.mark.asyncio
    async def test_prepare_processing_result(self, llm_orchestrator):
        """Test processing result preparation."""
        # Mock document
        mock_document = Mock(spec=BaseDocument)
        mock_document.document_id = "test-123"
        mock_document.document_type = "invoice"
        mock_document.to_dict.return_value = {"field": "value"}
        mock_document.validation_errors = []
        mock_document.metadata = {}
        
        document_data = {
            "filename": "test.pdf",
            "processing_time": "2024-01-15T10:00:00Z"
        }
        
        result = llm_orchestrator._prepare_processing_result(
            document=mock_document,
            document_data=document_data,
            is_valid=True,
            processing_time=1.5
        )
        
        assert result["success"] is True
        assert result["file_id"] == "test-123"
        assert result["document_type"] == "invoice"
        assert result["processing_time"] == 1.5
        assert result["is_valid"] is True
    
    @pytest.mark.asyncio
    async def test_prepare_error_result(self, llm_orchestrator, sample_document_data):
        """Test error result preparation."""
        result = llm_orchestrator._prepare_error_result(
            document_data=sample_document_data,
            error_message="Test error",
            processing_time=0.5
        )
        
        assert result["success"] is False
        assert result["error_message"] == "Test error"
        assert result["processing_time"] == 0.5
        assert result["is_valid"] is False
    
    @pytest.mark.asyncio
    async def test_update_metrics_success(self, llm_orchestrator):
        """Test metrics update for successful processing."""
        initial_processed = llm_orchestrator._metrics["documents_processed"]
        initial_counts = llm_orchestrator._metrics["document_type_counts"].get("invoice", 0)
        
        llm_orchestrator._update_metrics("invoice", True, 1.5)
        
        assert llm_orchestrator._metrics["documents_processed"] == initial_processed + 1
        assert llm_orchestrator._metrics["document_type_counts"]["invoice"] == initial_counts + 1
        assert "invoice" in llm_orchestrator._metrics["processing_times"]