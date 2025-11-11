# SmartDoc-AI/src/file-ingestor/config/settings.py

"""
Configuration settings for File Ingestor service.
Updated for centralized company infrastructure and settings.conf.
PEP 8 compliant with comprehensive error handling.
"""

import os
from pathlib import Path
from typing import List, Optional, Dict, Any
from configparser import ConfigParser

from shared_lib.custom_logging.structured_logger import get_logger


logger = get_logger("file-ingestor-settings")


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
        map_section('performance')
        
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
    File Ingestor settings with centralized configuration support.
    """
    
    def __init__(self):
        """Initialize settings with central configuration."""
        self._config = _load_central_config()
        self._apply_defaults()
        
        logger.info(
            "File Ingestor settings initialized",
            kafka_bootstrap_servers=self.kafka_bootstrap_servers,
            kafka_output_topic=self.kafka_output_topic,
            max_file_size_mb=self.max_file_size_mb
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
        self.kafka_client_id = self._get("client_id", "smartdoc-file-ingestor")
        
        # Kafka Topics - Company Naming Convention
        self.kafka_output_topic = self._get("topic_file_ingested", "smartdoc.files.ingested")
        self.kafka_error_topic = self._get("topic_processing_errors", "smartdoc.processing.errors")
        
        # Kafka Configuration
        self.kafka_security_protocol = self._get("security_protocol", "PLAINTEXT")
        
        # Processing Configuration
        self.max_file_size_mb = self._get_int("max_file_size_mb", 50)
        self.supported_extensions = self._get(
            "supported_extensions", 
            ".pdf,.docx,.txt,.png,.jpg,.jpeg"
        )
        self.processing_timeout = self._get_int("processing_timeout", 300)
        
        # Storage Configuration
        self.storage_type = self._get("type", "local")
        self.base_dir = self._get("base_path", "/data/smartdoc")
        
        # File Paths
        self.input_dir = self._get("input_dir", "input")
        self.processed_dir = self._get("processed_dir", "processed")
        self.rejected_dir = self._get("rejected_dir", "rejected")
        self.temp_dir = self._get("temp_dir", "temp")
        self.error_dir = self._get("error_dir", "input/err")
        
        # Performance Configuration
        self.max_concurrent_requests = self._get_int("max_concurrent_requests", 10)
        self.request_rate_limit = self._get_float("request_rate_limit", 10.0)
    
    def _get(self, key: str, default: str = "") -> str:
        """Get string configuration value."""
        return self._config.get(key.lower(), default)
    
    def _get_int(self, key: str, default: int = 0) -> int:
        """Get integer configuration value."""
        try:
            value = self._get(key, str(default))
            return int(value)
        except (ValueError, TypeError) as e:
            logger.warning(
                "Invalid integer configuration, using default",
                key=key,
                value=value,
                default=default,
                error=str(e)
            )
            return default
    
    def _get_float(self, key: str, default: float = 0.0) -> float:
        """Get float configuration value."""
        try:
            value = self._get(key, str(default))
            return float(value)
        except (ValueError, TypeError) as e:
            logger.warning(
                "Invalid float configuration, using default",
                key=key,
                value=value,
                default=default,
                error=str(e)
            )
            return default
    
    def _get_bool(self, key: str, default: bool = False) -> bool:
        """Get boolean configuration value."""
        try:
            value = self._get(key, str(default)).lower()
            return value in ("true", "yes", "1", "on")
        except (ValueError, TypeError) as e:
            logger.warning(
                "Invalid boolean configuration, using default",
                key=key,
                value=value,
                default=default,
                error=str(e)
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
            ext.strip() 
            for ext in self.supported_extensions.split(",") 
            if ext.strip()
        ]
    
    @property
    def resolved_input_dir(self) -> Path:
        """Get resolved absolute path for input directory."""
        path = Path(self.input_dir)
        
        if not path.is_absolute():
            base_dir = Path(self.base_dir)
            path = base_dir / path
        
        path.mkdir(parents=True, exist_ok=True)
        return path.resolve()
    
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
    def resolved_rejected_dir(self) -> Path:
        """Get resolved absolute path for rejected directory."""
        path = Path(self.rejected_dir)
        
        if not path.is_absolute():
            base_dir = Path(self.base_dir)
            path = base_dir / path
        
        path.mkdir(parents=True, exist_ok=True)
        return path.resolve()
    
    @property
    def resolved_temp_dir(self) -> Path:
        """Get resolved absolute path for temporary directory."""
        path = Path(self.temp_dir)
        
        if not path.is_absolute():
            base_dir = Path(self.base_dir)
            path = base_dir / path
        
        path.mkdir(parents=True, exist_ok=True)
        return path.resolve()
    
    @property
    def resolved_error_dir(self) -> Path:
        """Get resolved absolute path for error directory."""
        path = Path(self.error_dir)
        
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
                "log_level": self.log_level,
                "max_concurrent_requests": self.max_concurrent_requests
            },
            "kafka": {
                "bootstrap_servers": self.kafka_bootstrap_servers_list,
                "client_id": self.kafka_client_id,
                "topics": {
                    "output": self.kafka_output_topic,
                    "error": self.kafka_error_topic
                },
                "security_protocol": self.kafka_security_protocol
            },
            "processing": {
                "max_file_size_mb": self.max_file_size_mb,
                "supported_extensions": self.supported_extensions_list,
                "processing_timeout": self.processing_timeout,
                "request_rate_limit": self.request_rate_limit
            },
            "storage": {
                "type": self.storage_type,
                "base_dir": self.base_dir,
                "directories": {
                    "input": str(self.resolved_input_dir),
                    "processed": str(self.resolved_processed_dir),
                    "rejected": str(self.resolved_rejected_dir),
                    "temp": str(self.resolved_temp_dir),
                    "error": str(self.resolved_error_dir)
                }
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
                "File Ingestor configuration loaded",
                kafka_brokers=config_summary["kafka"]["bootstrap_servers"],
                kafka_output_topic=config_summary["kafka"]["topics"]["output"],
                max_file_size_mb=config_summary["processing"]["max_file_size_mb"],
                supported_extensions=config_summary["processing"]["supported_extensions"]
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
        "output_topic": settings.kafka_output_topic,
        "error_topic": settings.kafka_error_topic,
        "security_protocol": settings.kafka_security_protocol
    }