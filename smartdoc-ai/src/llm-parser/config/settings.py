# company-infrastructure/smartdoc-ai/src/llm-parser/config/settings.py

import os
from pathlib import Path
from typing import List, Optional, Dict, Any
from configparser import ConfigParser

from shared_lib.custom_logging.structured_logger import get_logger

logger = get_logger("llm-parser-settings")

def _load_central_config() -> Dict[str, Any]:
    """
    Load configuration from centralized settings.conf.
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
        
        map_section('server')
        map_section('kafka')
        map_section('llm')
        map_section('performance')
        map_section('circuit_breaker')
        map_section('rate_limiting')
        map_section('monitoring')
        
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
    LLM Parser settings with centralized configuration support.
    """
    
    def __init__(self):
        """Initialize settings with central configuration."""
        self._config = _load_central_config()
        self._apply_defaults()
        
        logger.info(
            "LLM Parser settings initialized",
            kafka_bootstrap_servers=self.kafka_bootstrap_servers,
            kafka_input_topic=self.kafka_input_topic,
            kafka_output_topic=self.kafka_output_topic,
            deepseek_model=self.deepseek_model
        )
    
    def _apply_defaults(self) -> None:
        """Apply default values for all settings."""
        # Server Configuration
        self.host = self._get("host", "0.0.0.0")
        self.port = self._get_int("port", 8001)  # Different port for LLM-Parser
        self.log_level = self._get("log_level", "INFO")
        self.reload = self._get_bool("reload", False)
        
        # Kafka Configuration - Centralized Infrastructure
        self.kafka_bootstrap_servers = self._get(
            "bootstrap_servers", 
            "kafka-1:9092,kafka-2:9092,kafka-3:9092"
        )
        self.kafka_client_id = self._get("client_id", "smartdoc-llm-parser")
        self.kafka_consumer_group = self._get("consumer_group_llm", "smartdoc-llm-parser")
        
        # Kafka Topics - Company Naming Convention
        self.kafka_input_topic = self._get("topic_file_processed", "smartdoc.files.processed")
        self.kafka_output_topic = self._get("topic_file_analyzed", "smartdoc.files.analyzed")
        self.kafka_error_topic = self._get("topic_processing_errors", "smartdoc.processing.errors")
        
        # Kafka Configuration
        self.kafka_security_protocol = self._get("security_protocol", "PLAINTEXT")
        self.kafka_auto_offset_reset = self._get("auto_offset_reset", "earliest")
        self.kafka_enable_auto_commit = self._get_bool("enable_auto_commit", True)
        
        # DeepSeek LLM Configuration
        self.deepseek_api_key = os.getenv("DEEPSEEK_API_KEY", "")
        self.deepseek_base_url = self._get("base_url", "https://api.deepseek.com")
        self.deepseek_model = self._get("model", "deepseek-chat")
        self.deepseek_max_tokens = self._get_int("max_tokens", 4096)
        self.deepseek_temperature = self._get_float("temperature", 0.1)
        self.deepseek_timeout = self._get_int("timeout", 30)
        self.deepseek_max_retries = self._get_int("max_retries", 3)
        
        # Performance Configuration
        self.max_concurrent_requests = self._get_int("max_concurrent_requests", 5)
        
        # Circuit Breaker Configuration
        self.circuit_breaker_failure_threshold = self._get_int("failure_threshold", 5)
        self.circuit_breaker_recovery_timeout = self._get_int("recovery_timeout", 60)
        
        # Rate Limiting Configuration
        self.rate_limiting_calls = self._get_int("calls", 10)
        self.rate_limiting_period = self._get_int("period", 60)
        
        # Monitoring Configuration
        self.enable_metrics = self._get_bool("enable_metrics", True)
    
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
    
    # Property accessors
    @property
    def kafka_bootstrap_servers_list(self) -> List[str]:
        """Get Kafka brokers as list."""
        if not self.kafka_bootstrap_servers.strip():
            return []
        return [broker.strip() for broker in self.kafka_bootstrap_servers.split(',')]

# Global settings instance
_settings: Optional[Settings] = None

def get_settings() -> Settings:
    """Get settings instance (singleton)."""
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings