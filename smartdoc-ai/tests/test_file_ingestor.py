# company-infrastructure/smartdoc-ai/tests/test_file_ingestor.py
"""
Tests for File-Ingestor service.
"""

import pytest
import asyncio
from pathlib import Path
from unittest.mock import Mock, AsyncMock

from services.document_router import DocumentRouter, FileValidationResult, IngestedFile


class TestDocumentRouter:
    """Test Document Router functionality."""
    
    @pytest.fixture
    def document_router(self):
        """Create document router instance."""
        router = DocumentRouter()
        router.kafka_producer = AsyncMock()
        return router
    
    @pytest.mark.asyncio
    async def test_validate_file_success(self, document_router, tmp_path):
        """Test successful file validation."""
        # Create test file
        test_file = tmp_path / "test.pdf"
        test_file.write_bytes(b"test content")
        
        result = await document_router._validate_file(test_file)
        
        assert result.is_valid is True
        assert result.file_path == test_file
        assert result.file_size > 0
        assert "pdf" in result.mime_type.lower()
    
    @pytest.mark.asyncio
    async def test_validate_file_not_found(self, document_router):
        """Test file validation with non-existent file."""
        result = await document_router._validate_file(Path("/nonexistent/file.pdf"))
        
        assert result.is_valid is False
        assert "not found" in result.error_message.lower()
    
    @pytest.mark.asyncio
    async def test_create_file_metadata(self, document_router, tmp_path):
        """Test file metadata creation."""
        test_file = tmp_path / "test.pdf"
        test_file.write_bytes(b"test content")
        
        validation_result = FileValidationResult(
            is_valid=True,
            file_path=test_file,
            file_size=100,
            file_type="pdf",
            mime_type="application/pdf",
            suggested_document_type="invoice"
        )
        
        ingested_file = await document_router._create_file_metadata(test_file, validation_result)
        
        assert ingested_file.file_id is not None
        assert ingested_file.filename == "test.pdf"
        assert ingested_file.document_type == "invoice"
        assert ingested_file.checksum != "unknown"
        assert ingested_file.processing_id is not None
    
    @pytest.mark.asyncio
    async def test_send_to_kafka_success(self, document_router):
        """Test successful Kafka message sending."""
        ingested_file = IngestedFile(
            file_id="test-123",
            file_path=Path("/test/file.pdf"),
            filename="file.pdf",
            file_size=1000,
            file_type="pdf",
            mime_type="application/pdf",
            document_type="invoice",
            checksum="abc123",
            processing_id="proc-123",
            timestamp=1234567890.0
        )
        
        await document_router._send_to_kafka(ingested_file)
        
        # Verify Kafka producer was called
        document_router.kafka_producer.send_and_wait.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_ingest_file_success(self, document_router, tmp_path):
        """Test successful file ingestion."""
        # Create test file
        test_file = tmp_path / "test.pdf"
        test_file.write_bytes(b"test content")
        
        result = await document_router.ingest_file(test_file)
        
        assert result["success"] is True
        assert "file_id" in result
        assert "processing_id" in result
    
    @pytest.mark.asyncio
    async def test_ingest_file_invalid(self, document_router):
        """Test file ingestion with invalid file."""
        result = await document_router.ingest_file(Path("/invalid/file.pdf"))
        
        assert result["success"] is False
        assert "error" in result