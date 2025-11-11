# company-infrastructure/smartdoc-ai/src/shared_lib/monitoring/metrics_collector.py
"""
Metrics collection library for SmartDoc-AI services.
Provides standardized metrics collection and export.
PEP 8 compliant with Prometheus compatibility.
"""

import time
from typing import Dict, Any, List, Optional
from dataclasses import dataclass
from threading import Lock
from enum import Enum

from shared_lib.custom_logging.structured_logger import get_logger


logger = get_logger("metrics-collector")


class MetricType(Enum):
    """Metric type enumeration."""
    COUNTER = "counter"
    GAUGE = "gauge"
    HISTOGRAM = "histogram"
    SUMMARY = "summary"


@dataclass
class Metric:
    """Base metric class."""
    name: str
    type: MetricType
    description: str
    value: Any
    labels: Dict[str, str]
    timestamp: float


class MetricsCollector:
    """
    Metrics collector for SmartDoc-AI services.
    
    Collects and manages metrics in Prometheus-compatible format.
    Thread-safe for concurrent access.
    """
    
    def __init__(self, service_name: str):
        """
        Initialize metrics collector.
        
        Args:
            service_name: Name of the service
        """
        self.service_name = service_name
        self.metrics: Dict[str, Metric] = {}
        self.lock = Lock()
        self.logger = get_logger(f"metrics-{service_name}")
        
        # Initialize default metrics
        self._initialize_default_metrics()
    
    def _initialize_default_metrics(self) -> None:
        """Initialize default metrics for the service."""
        self.register_counter(
            name="requests_total",
            description="Total number of requests",
            labels={"method": "", "status": ""}
        )
        
        self.register_counter(
            name="errors_total", 
            description="Total number of errors",
            labels={"type": ""}
        )
        
        self.register_gauge(
            name="processing_duration_seconds",
            description="Processing duration in seconds",
            labels={"stage": ""}
        )
        
        self.register_gauge(
            name="active_connections",
            description="Number of active connections"
        )
    
    def register_counter(self, name: str, description: str, labels: Dict[str, str] = None) -> None:
        """
        Register a counter metric.
        
        Args:
            name: Metric name
            description: Metric description
            labels: Label names
        """
        with self.lock:
            full_name = f"{self.service_name}_{name}"
            self.metrics[full_name] = Metric(
                name=full_name,
                type=MetricType.COUNTER,
                description=description,
                value=0,
                labels=labels or {},
                timestamp=time.time()
            )
    
    def register_gauge(self, name: str, description: str, labels: Dict[str, str] = None) -> None:
        """
        Register a gauge metric.
        
        Args:
            name: Metric name
            description: Metric description
            labels: Label names
        """
        with self.lock:
            full_name = f"{self.service_name}_{name}"
            self.metrics[full_name] = Metric(
                name=full_name,
                type=MetricType.GAUGE,
                description=description,
                value=0,
                labels=labels or {},
                timestamp=time.time()
            )
    
    def increment_counter(self, name: str, value: int = 1, labels: Dict[str, str] = None) -> None:
        """
        Increment a counter metric.
        
        Args:
            name: Metric name
            value: Value to increment by
            labels: Label values
        """
        with self.lock:
            full_name = f"{self.service_name}_{name}"
            if full_name in self.metrics:
                self.metrics[full_name].value += value
                self.metrics[full_name].timestamp = time.time()
                
                if labels:
                    self.metrics[full_name].labels.update(labels)
            else:
                self.logger.warning(
                    "Attempted to increment unknown metric",
                    metric_name=full_name
                )
    
    def set_gauge(self, name: str, value: float, labels: Dict[str, str] = None) -> None:
        """
        Set a gauge metric value.
        
        Args:
            name: Metric name
            value: Value to set
            labels: Label values
        """
        with self.lock:
            full_name = f"{self.service_name}_{name}"
            if full_name in self.metrics:
                self.metrics[full_name].value = value
                self.metrics[full_name].timestamp = time.time()
                
                if labels:
                    self.metrics[full_name].labels.update(labels)
            else:
                self.logger.warning(
                    "Attempted to set unknown metric",
                    metric_name=full_name
                )
    
    def observe_histogram(self, name: str, value: float, labels: Dict[str, str] = None) -> None:
        """
        Observe a histogram value.
        
        Args:
            name: Metric name
            value: Value to observe
            labels: Label values
        """
        # Simplified histogram implementation
        # In production, you might want to use a proper histogram library
        histogram_name = f"{name}_bucket"
        self.increment_counter(histogram_name, 1, labels)
    
    def record_processing_time(self, stage: str, duration: float) -> None:
        """
        Record processing time for a stage.
        
        Args:
            stage: Processing stage name
            duration: Duration in seconds
        """
        self.set_gauge(
            "processing_duration_seconds",
            duration,
            labels={"stage": stage}
        )
    
    def record_error(self, error_type: str) -> None:
        """
        Record an error.
        
        Args:
            error_type: Type of error
        """
        self.increment_counter(
            "errors_total",
            labels={"type": error_type}
        )
    
    def record_request(self, method: str, status: str) -> None:
        """
        Record a request.
        
        Args:
            method: HTTP method
            status: HTTP status code
        """
        self.increment_counter(
            "requests_total", 
            labels={"method": method, "status": status}
        )
    
    def get_metrics(self) -> Dict[str, Any]:
        """
        Get all metrics in Prometheus format.
        
        Returns:
            Dictionary with metrics data
        """
        with self.lock:
            metrics_data = {}
            
            for metric_name, metric in self.metrics.items():
                metrics_data[metric_name] = {
                    "type": metric.type.value,
                    "description": metric.description,
                    "value": metric.value,
                    "labels": metric.labels,
                    "timestamp": metric.timestamp
                }
            
            return metrics_data
    
    def get_prometheus_format(self) -> str:
        """
        Get metrics in Prometheus text format.
        
        Returns:
            Metrics in Prometheus exposition format
        """
        prometheus_lines = []
        
        with self.lock:
            for metric_name, metric in self.metrics.items():
                # HELP line
                prometheus_lines.append(f"# HELP {metric_name} {metric.description}")
                
                # TYPE line
                prometheus_lines.append(f"# TYPE {metric_name} {metric.type.value}")
                
                # Metric line
                labels_str = ""
                if metric.labels:
                    label_pairs = [f'{k}="{v}"' for k, v in metric.labels.items() if v]
                    if label_pairs:
                        labels_str = "{" + ",".join(label_pairs) + "}"
                
                prometheus_lines.append(f"{metric_name}{labels_str} {metric.value}")
        
        return "\n".join(prometheus_lines)


# Global metrics collectors for each service
_file_ingestor_metrics: Optional[MetricsCollector] = None
_ocr_processor_metrics: Optional[MetricsCollector] = None
_llm_parser_metrics: Optional[MetricsCollector] = None


def get_file_ingestor_metrics() -> MetricsCollector:
    """Get metrics collector for File-Ingestor service."""
    global _file_ingestor_metrics
    if _file_ingestor_metrics is None:
        _file_ingestor_metrics = MetricsCollector("file_ingestor")
    return _file_ingestor_metrics


def get_ocr_processor_metrics() -> MetricsCollector:
    """Get metrics collector for OCR-Processor service."""
    global _ocr_processor_metrics
    if _ocr_processor_metrics is None:
        _ocr_processor_metrics = MetricsCollector("ocr_processor")
    return _ocr_processor_metrics


def get_llm_parser_metrics() -> MetricsCollector:
    """Get metrics collector for LLM-Parser service."""
    global _llm_parser_metrics
    if _llm_parser_metrics is None:
        _llm_parser_metrics = MetricsCollector("llm_parser")
    return _llm_parser_metrics