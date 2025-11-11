# company-infrastructure/smartdoc-ai/tests/conftest.py
"""
Pytest configuration and fixtures for SmartDoc-AI tests.
"""

import asyncio
import pytest
import pytest_asyncio
from pathlib import Path
import sys

# Add src to path for imports
src_path = Path(__file__).parent.parent / "src"
sys.path.insert(0, str(src_path))

from shared_lib.custom_logging.structured_logger import get_logger


@pytest.fixture(scope="session")
def event_loop():
    """Create event loop for async tests."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()


@pytest.fixture
def logger():
    """Get test logger."""
    return get_logger("test")


@pytest.fixture
def test_data_dir():
    """Get test data directory."""
    return Path(__file__).parent / "test_data"


@pytest.fixture
def sample_invoice_text():
    """Sample invoice text for testing."""
    return """
    RECHNUNG
    
    Rechnungsnummer: INV-2024-001
    Rechnungsdatum: 2024-01-15
    Lieferant: MUSTERFIRMA GMBH
    Kunde: TESTKUNDE AG
    
    Positionen:
    1. IT-Dienstleistungen - 10 Stunden - 150.00 CHF/Stunde - 1500.00 CHF
    2. Beratung - 5 Stunden - 200.00 CHF/Stunde - 1000.00 CHF
    
    Nettobetrag: 2500.00 CHF
    MwSt (8.1%): 202.50 CHF
    Gesamtbetrag: 2702.50 CHF
    """


@pytest.fixture
def sample_kafka_message():
    """Sample Kafka message for testing."""
    return {
        "file_id": "test-file-123",
        "file_path": "/data/smartdoc/input/test.pdf",
        "filename": "test.pdf",
        "file_type": "pdf",
        "document_type": "invoice",
        "processing_id": "proc-123",
        "timestamp": "2024-01-15T10:00:00Z"
    }