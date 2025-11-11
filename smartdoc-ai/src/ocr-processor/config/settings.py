# SmartDoc-AI/src/ocr-processor/config/settings.py

"""
Configuration settings for OCR Processor service.
Updated for centralized company infrastructure and settings.conf.
PEP 8 compliant with comprehensive error handling.
"""

import os
from pathlib import Path
from typing import List, Optional, Dict, Any
from configparser import ConfigParser

from shared_lib.custom_logging.structured_logger import get_logger


logger = get_logger("ocr-processor-settings")


def _load_central_config() -> Dict[str, Any]:
    """
    Load configuration from centralized settings.conf.
    
    Returns:
        Dictionary with configuration settings
    """
    config_file = None
    config_paths = [
        "settings.conf",
        "../settings.conf",
        "../../settings.conf",
        "/etc/smartdoc-ai/settings.conf"
    ]
    
    for path in config_paths:
        if Path(path).exists():
            config_file = path
            break
    
    if not config_file:
        logger.warning("No central settings.conf found, using defaults")
        return {}
    
    try:
        config = ConfigParser()
        config.read(config_file)
        
        flat_settings = {}
        
        def map_section(section: str) -> None:
            if config.has_section(section):
                for key, value in config.items(section):
                    flat_settings[key.lower()] = value
        
        # Map all relevant sections
        map_section('server')
        map_section('kafka')
        map_section('processing')
        map_section('storage')
        map_section('file_paths')
        map_section('ocr')  # NEU: OCR-spezifische Einstellungen
        
        logger.info(
            "Central configuration loaded successfully",
            config_file=config_file,
            sections=config.sections()
        )
        
        return flat_settings
        
    except Exception as error:
        logger.error(
            "Failed to load central configuration",
            config_file=config_file,
            error=str(error)
        )
        return {}


class Settings:
    """
    OCR Processor settings with centralized configuration support.
    """
    
    def __init__(self):
        """Initialize settings with central configuration."""
        self._config = _load_central_config()
        self._apply_defaults()
        
        logger.info(
            "OCR Processor settings initialized",
            kafka_bootstrap_servers=self.kafka_bootstrap_servers,
            kafka_consumer_group=self.kafka_consumer_group,
            ocr_enabled=self.ocr_enabled,
            ocr_languages=self.ocr_languages_list
        )
    
    def _apply_defaults(self) -> None:
        """Apply default values for all settings."""
        # Server Configuration
        self.host = self._get("host", "0.0.0.0")
        self.port = self._get_int("port", 8000)
        self.log_level = self._get("log_level", "INFO")
        self.reload = self._get_bool("reload", False)
        
        # Kafka Configuration - Centralized Infrastructure
        self.kafka_bootstrap_servers = self._get(
            "bootstrap_servers", 
            "kafka-1:9092,kafka-2:9092,kafka-3:9092"
        )
        self.kafka_client_id = self._get("client_id", "smartdoc-ocr-processor")
        self.kafka_consumer_group = self._get("consumer_group_ocr", "smartdoc-ocr-processor")
        
        # Kafka Topics - Company Naming Convention
        self.kafka_input_topic = self._get("topic_file_ingested", "smartdoc.files.ingested")
        self.kafka_output_topic = self._get("topic_file_processed", "smartdoc.files.processed")
        self.kafka_error_topic = self._get("topic_processing_errors", "smartdoc.processing.errors")
        
        # Kafka Configuration
        self.kafka_security_protocol = self._get("security_protocol", "PLAINTEXT")
        self.kafka_auto_offset_reset = self._get("auto_offset_reset", "earliest")
        self.kafka_enable_auto_commit = self._get_bool("enable_auto_commit", True)
        
        # Processing Configuration
        self.max_file_size_mb = self._get_int("max_file_size_mb", 50)
        self.supported_extensions = self._get(
            "supported_extensions", 
            ".pdf,.docx,.txt,.png,.jpg,.jpeg,.tiff,.tif,.bmp"  # ERWEITERT: Weitere Bildformate
        )
        self.processing_timeout = self._get_int("processing_timeout", 300)
        
        # OCR Configuration - ZUSÄTZLICHE EINSTELLUNGEN
        self.ocr_enabled = self._get_bool("ocr_enabled", True)
        self.ocr_languages = self._get("ocr_languages", "deu,eng,fra,ita,spa")
        self.ocr_engine = self._get("ocr_engine", "tesseract")  # NEU
        self.ocr_dpi = self._get_int("ocr_dpi", 300)  # NEU
        self.ocr_psm = self._get_int("ocr_psm", 6)  # NEU: Page Segmentation Mode
        
        # Storage Configuration
        self.storage_type = self._get("type", "local")
        self.base_dir = self._get("base_path", "/data/smartdoc")
        
        # File Paths
        self.processed_dir = self._get("processed_dir", "processed")
        self.input_dir = self._get("input_dir", "input")
        self.error_dir = self._get("error_dir", "input/err")
        self.temp_dir = self._get("temp_dir", "temp")  # NEU: Temporärverzeichnis
    
    def _get(self, key: str, default: str = "") -> str:
        """Get string configuration value."""
        return self._config.get(key.lower(), default)
    
    def _get_int(self, key: str, default: int = 0) -> int:
        """Get integer configuration value."""
        try:
            value = self._get(key, str(default))
            return int(value)
        except (ValueError, TypeError) as e:  # VERBESSERT: Exception-Variable
            logger.warning(
                "Invalid integer configuration, using default",
                key=key,
                value=value,
                default=default,
                error=str(e)  # NEU: Error-Logging
            )
            return default
    
    def _get_float(self, key: str, default: float = 0.0) -> float:
        """Get float configuration value."""
        try:
            value = self._get(key, str(default))
            return float(value)
        except (ValueError, TypeError) as e:  # VERBESSERT: Exception-Variable
            logger.warning(
                "Invalid float configuration, using default",
                key=key,
                value=value,
                default=default,
                error=str(e)  # NEU: Error-Logging
            )
            return default
    
    def _get_bool(self, key: str, default: bool = False) -> bool:
        """Get boolean configuration value."""
        try:
            value = self._get(key, str(default)).lower()
            return value in ("true", "yes", "1", "on")
        except (ValueError, TypeError) as e:  # VERBESSERT: Exception-Variable
            logger.warning(
                "Invalid boolean configuration, using default",
                key=key,
                value=value,
                default=default,
                error=str(e)  # NEU: Error-Logging
            )
            return default
    
    # Property accessors with type conversion
    @property
    def kafka_bootstrap_servers_list(self) -> List[str]:
        """Get Kafka brokers as list."""
        if not self.kafka_bootstrap_servers.strip():
            return []
        return [broker.strip() for broker in self.kafka_bootstrap_servers.split(',')]
    
    @property
    def supported_extensions_list(self) -> List[str]:
        """Get supported extensions as list."""
        return [
            ext.strip().lower()  # VERBESSERT: Kleinbuchstaben für Konsistenz
            for ext in self.supported_extensions.split(",") 
            if ext.strip()
        ]
    
    @property
    def ocr_languages_list(self) -> List[str]:
        """Get OCR languages as list."""
        return [
            lang.strip().lower()  # VERBESSERT: Kleinbuchstaben für Konsistenz
            for lang in self.ocr_languages.split(",") 
            if lang.strip()
        ]
    
    @property
    def ocr_language_string(self) -> str:
        """Get OCR languages as Tesseract-compatible string."""
        return '+'.join(self.ocr_languages_list)
    
    @property
    def supported_languages_human(self) -> List[str]:
        """Get human-readable language names."""
        language_map = {
            'deu': 'German',
            'eng': 'English',
            'fra': 'French',
            'ita': 'Italian',
            'spa': 'Spanish',
            'por': 'Portuguese',  # ERWEITERT
            'nld': 'Dutch',       # ERWEITERT
            'rus': 'Russian'      # ERWEITERT
        }
        return [
            language_map.get(lang, lang) 
            for lang in self.ocr_languages_list
        ]
    
    @property
    def resolved_processed_dir(self) -> Path:
        """Get resolved absolute path for processed directory."""
        path = Path(self.processed_dir)
        
        if not path.is_absolute():
            base_dir = Path(self.base_dir)
            path = base_dir / path
        
        path.mkdir(parents=True, exist_ok=True)
        return path.resolve()
    
    @property
    def resolved_temp_dir(self) -> Path:  # NEU: Temporärverzeichnis
        """Get resolved absolute path for temporary directory."""
        path = Path(self.temp_dir)
        
        if not path.is_absolute():
            base_dir = Path(self.base_dir)
            path = base_dir / path
        
        path.mkdir(parents=True, exist_ok=True)
        return path.resolve()
    
    def get_config_summary(self) -> Dict[str, Any]:
        """Get a summary of the current configuration for logging."""
        return {
            "server": {
                "host": self.host,
                "port": self.port,
                "log_level": self.log_level
            },
            "kafka": {
                "bootstrap_servers": self.kafka_bootstrap_servers_list,
                "client_id": self.kafka_client_id,
                "consumer_group": self.kafka_consumer_group,
                "topics": {
                    "input": self.kafka_input_topic,
                    "output": self.kafka_output_topic,
                    "error": self.kafka_error_topic
                },
                "security_protocol": self.kafka_security_protocol
            },
            "processing": {
                "max_file_size_mb": self.max_file_size_mb,
                "supported_extensions": self.supported_extensions_list,
                "processing_timeout": self.processing_timeout
            },
            "ocr": {  # NEU: OCR-spezifische Einstellungen gruppiert
                "enabled": self.ocr_enabled,
                "engine": self.ocr_engine,
                "languages": self.ocr_languages_list,
                "languages_human": self.supported_languages_human,
                "dpi": self.ocr_dpi,
                "psm": self.ocr_psm
            },
            "storage": {
                "type": self.storage_type,
                "base_dir": self.base_dir,
                "processed_dir": str(self.resolved_processed_dir),
                "temp_dir": str(self.resolved_temp_dir)  # NEU
            }
        }


# Global settings instance
_settings: Optional[Settings] = None


def get_settings() -> Settings:
    """Get settings instance (singleton)."""
    global _settings
    if _settings is None:
        _settings = Settings()
        
        # Log configuration summary
        try:
            config_summary = _settings.get_config_summary()
            logger.info(
                "OCR Processor configuration loaded",
                kafka_brokers=config_summary["kafka"]["bootstrap_servers"],
                kafka_consumer_group=config_summary["kafka"]["consumer_group"],
                ocr_languages=config_summary["ocr"]["languages_human"],  # KORRIGIERT: Pfad geändert
                input_topic=config_summary["kafka"]["topics"]["input"],
                ocr_enabled=config_summary["ocr"]["enabled"]
            )
        except Exception as error:
            logger.error(
                "Failed to log configuration summary",
                error=str(error)
            )
            
    return _settings


def reload_settings() -> Settings:
    """Reload settings from environment (useful for testing)."""
    global _settings
    _settings = None
    return get_settings()


# Convenience function for quick access to common settings
def get_kafka_settings() -> Dict[str, Any]:
    """
    Get Kafka-related settings for convenience.
    
    Returns:
        Dictionary with Kafka settings
    """
    settings = get_settings()
    return {
        "bootstrap_servers": settings.kafka_bootstrap_servers,
        "client_id": settings.kafka_client_id,
        "consumer_group": settings.kafka_consumer_group,
        "input_topic": settings.kafka_input_topic,
        "output_topic": settings.kafka_output_topic,
        "error_topic": settings.kafka_error_topic,
        "security_protocol": settings.kafka_security_protocol,
        "auto_offset_reset": settings.kafka_auto_offset_reset,
        "enable_auto_commit": settings.kafka_enable_auto_commit
    }


# NEU: OCR-spezifische Einstellungen
def get_ocr_settings() -> Dict[str, Any]:
    """
    Get OCR-related settings for convenience.
    
    Returns:
        Dictionary with OCR settings
    """
    settings = get_settings()
    return {
        "enabled": settings.ocr_enabled,
        "languages": settings.ocr_languages_list,
        "language_string": settings.ocr_language_string,
        "engine": settings.ocr_engine,
        "dpi": settings.ocr_dpi,
        "psm": settings.ocr_psm
    }