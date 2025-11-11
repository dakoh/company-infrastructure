# company-infrastructure/smartdoc-ai/tests/test_ocr_processor.py
"""
Tests for OCR-Processor service.
"""

import pytest
import asyncio
from pathlib import Path
from unittest.mock import Mock, AsyncMock, patch

from services.ocr_processor import OCRProcessorService, ProcessingResult
from services.ocr_engine import OCREngine


class TestOCRProcessor:
    """Test OCR Processor functionality."""
    
    @pytest.fixture
    def ocr_processor(self):
        """Create OCR processor instance."""
        processor = OCRProcessorService()
        processor.kafka_service = Mock()
        processor.kafka_service.send_message = AsyncMock()
        return processor
    
    @pytest.fixture
    def sample_kafka_message(self):
        """Sample Kafka message for testing."""
        return {
            "file_id": "test-file-123",
            "file_path": "/data/smartdoc/input/test.pdf",
            "filename": "test.pdf",
            "file_type": "pdf",
            "document_type": "invoice"
        }
    
    @pytest.mark.asyncio
    async def test_process_file_success(self, ocr_processor, tmp_path):
        """Test successful file processing."""
        # Create test file
        test_file = tmp_path / "test.txt"
        test_file.write_text("Sample text content for testing")
        
        with patch.object(ocr_processor.ocr_engine, 'process_file', AsyncMock(return_value="processed text")):
            result = await ocr_processor._process_file(test_file, "test-123", "test.txt")
        
        assert result.success is True
        assert result.text_content == "processed text"
        assert result.anonymized_text == "processed text"
        assert result.processing_time > 0
    
    @pytest.mark.asyncio
    async def test_process_file_not_found(self, ocr_processor):
        """Test file processing with non-existent file."""
        result = await ocr_processor._process_file(Path("/nonexistent/file.pdf"), "test-123", "test.pdf")
        
        assert result.success is False
        assert "not found" in result.error_message.lower()
    
    @pytest.mark.asyncio
    async def test_process_message_success(self, ocr_processor, sample_kafka_message, tmp_path):
        """Test successful message processing."""
        # Create test file
        test_file = tmp_path / "test.pdf"
        test_file.write_bytes(b"test content")
        sample_kafka_message["file_path"] = str(test_file)
        
        with patch.object(ocr_processor, '_process_file', AsyncMock(return_value=ProcessingResult(
            success=True,
            file_path=test_file,
            text_content="processed text",
            anonymized_text="processed text",
            processing_time=1.0,
            file_size=100
        ))):
            await ocr_processor._process_message(sample_kafka_message)
        
        # Verify Kafka service was called
        assert ocr_processor.kafka_service.send_message.called
    
    @pytest.mark.asyncio
    async def test_send_processing_success(self, ocr_processor, sample_kafka_message):
        """Test sending success result to Kafka."""
        result = ProcessingResult(
            success=True,
            file_path=Path("/test/file.pdf"),
            text_content="test content",
            anonymized_text="anonymized content",
            processing_time=1.5,
            file_size=1000,
            pages_processed=1
        )
        
        await ocr_processor._send_processing_success(result, sample_kafka_message["file_id"])
        
        # Verify Kafka message was sent
        ocr_processor.kafka_service.send_message.assert_called_once()
    
    def test_update_statistics(self, ocr_processor):
        """Test statistics update."""
        initial_processed = ocr_processor.stats["files_processed"]
        
        result = ProcessingResult(
            success=True,
            file_path=Path("/test/file.pdf"),
            processing_time=1.0
        )
        
        ocr_processor._update_statistics(result, 1.0)
        
        assert ocr_processor.stats["files_processed"] == initial_processed + 1
        assert ocr_processor.stats["total_processing_time"] > 0