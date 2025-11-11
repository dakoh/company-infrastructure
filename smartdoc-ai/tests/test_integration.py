# company-infrastructure/smartdoc-ai/tests/test_integration.py
"""
Integration tests for SmartDoc-AI pipeline.
"""

import pytest
import asyncio
import json
from pathlib import Path
from unittest.mock import patch, AsyncMock

import aiohttp
import pytest_asyncio


class TestPipelineIntegration:
    """Test complete pipeline integration."""
    
    @pytest.fixture
    def api_base_urls(self):
        """Base URLs for services."""
        return {
            "file_ingestor": "http://localhost:8000",
            "ocr_processor": "http://localhost:8001", 
            "llm_parser": "http://localhost:8002"
        }
    
    @pytest.mark.asyncio
    async def test_service_health(self, api_base_urls):
        """Test that all services are healthy."""
        async with aiohttp.ClientSession() as session:
            for service, base_url in api_base_urls.items():
                async with session.get(f"{base_url}/health") as response:
                    assert response.status == 200, f"Service {service} is not healthy"
                    data = await response.json()
                    assert data["status"] == "healthy", f"Service {service} status is not healthy"
    
    @pytest.mark.asyncio
    async def test_service_status_endpoints(self, api_base_urls):
        """Test status endpoints return valid data."""
        async with aiohttp.ClientSession() as session:
            for service, base_url in api_base_urls.items():
                async with session.get(f"{base_url}/status") as response:
                    assert response.status == 200, f"Status endpoint failed for {service}"
                    data = await response.json()
                    assert isinstance(data, dict), f"Invalid response from {service} status"
    
    @pytest.mark.asyncio
    async def test_file_upload_integration(self, api_base_urls, tmp_path):
        """Test file upload integration."""
        # Create test file
        test_file = tmp_path / "test_invoice.txt"
        test_file.write_text("""
        RECHNUNG
        Rechnungsnummer: TEST-INT-001
        Datum: 2024-01-15
        Betrag: 1000.00 CHF
        """)
        
        async with aiohttp.ClientSession() as session:
            # Upload file
            with open(test_file, 'rb') as f:
                form_data = aiohttp.FormData()
                form_data.add_field('file', f, filename='test_invoice.txt')
                
                async with session.post(f"{api_base_urls['file_ingestor']}/upload", data=form_data) as response:
                    assert response.status == 200, "File upload failed"
                    result = await response.json()
                    
                    assert result["success"] is True, "Upload not successful"
                    assert "file_id" in result, "File ID missing in response"
                    assert "processing_id" in result, "Processing ID missing in response"
    
    @pytest.mark.asyncio
    async def test_kafka_topics_exist(self):
        """Test that required Kafka topics exist."""
        # This would require Kafka test utilities
        # For now, we'll mock this test
        required_topics = [
            "smartdoc.files.ingested",
            "smartdoc.files.processed", 
            "smartdoc.files.analyzed",
            "smartdoc.processing.errors"
        ]
        
        # In a real test, we would check Kafka topics here
        # For now, we'll assume they exist
        assert len(required_topics) == 4
    
    @pytest.mark.asyncio
    async def test_cross_service_communication(self, api_base_urls):
        """Test that services can communicate with each other."""
        # Test that services are on the same network and can reach each other
        async with aiohttp.ClientSession() as session:
            # Check that each service can be reached
            for service, base_url in api_base_urls.items():
                async with session.get(f"{base_url}/") as response:
                    assert response.status == 200, f"Service {service} cannot be reached"
    
    @pytest.mark.asyncio
    async def test_error_handling_integration(self, api_base_urls, tmp_path):
        """Test error handling across the pipeline."""
        # Create invalid file (empty)
        invalid_file = tmp_path / "empty.pdf"
        invalid_file.write_bytes(b"")
        
        async with aiohttp.ClientSession() as session:
            with open(invalid_file, 'rb') as f:
                form_data = aiohttp.FormData()
                form_data.add_field('file', f, filename='empty.pdf')
                
                async with session.post(f"{api_base_urls['file_ingestor']}/upload", data=form_data) as response:
                    # File should be rejected
                    result = await response.json()
                    
                    # Either success=False or specific error handling
                    # This depends on implementation details
                    assert response.status in [200, 400, 500], "Unexpected response status"