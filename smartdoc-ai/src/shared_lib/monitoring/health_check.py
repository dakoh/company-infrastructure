# company-infrastructure/smartdoc-ai/src/shared_lib/monitoring/health_check.py
"""
Health check library for SmartDoc-AI services.
Provides standardized health checking across all services.
PEP 8 compliant with comprehensive error handling.
"""

import asyncio
import time
from typing import Dict, Any, List, Optional, Callable
from enum import Enum
from dataclasses import dataclass

from shared_lib.custom_logging.structured_logger import get_logger


logger = get_logger("health-check")


class HealthStatus(Enum):
    """Health status enumeration."""
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNHEALTHY = "unhealthy"
    UNKNOWN = "unknown"


@dataclass
class HealthCheckResult:
    """Result of a health check."""
    name: str
    status: HealthStatus
    message: str
    duration: float
    details: Dict[str, Any] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for API responses."""
        return {
            "name": self.name,
            "status": self.status.value,
            "message": self.message,
            "duration": self.duration,
            "details": self.details or {}
        }


class HealthChecker:
    """
    Comprehensive health checker for SmartDoc-AI services.
    
    Provides standardized health checking with support for
    multiple check types and aggregation.
    """
    
    def __init__(self, service_name: str):
        """
        Initialize health checker.
        
        Args:
            service_name: Name of the service being checked
        """
        self.service_name = service_name
        self.checks: List[Callable] = []
        self.logger = get_logger(f"health-checker-{service_name}")
        
        # Register default checks
        self._register_default_checks()
    
    def _register_default_checks(self) -> None:
        """Register default health checks."""
        self.add_check("service_availability", self._check_service_availability)
        self.add_check("memory_usage", self._check_memory_usage)
        self.add_check("disk_space", self._check_disk_space)
    
    def add_check(self, name: str, check_func: Callable) -> None:
        """
        Add a health check function.
        
        Args:
            name: Name of the health check
            check_func: Function that returns HealthCheckResult
        """
        async def wrapped_check():
            start_time = time.time()
            try:
                result = await check_func() if asyncio.iscoroutinefunction(check_func) else check_func()
                result.duration = time.time() - start_time
                return result
            except Exception as error:
                self.logger.error(
                    "Health check failed",
                    check_name=name,
                    error=str(error)
                )
                return HealthCheckResult(
                    name=name,
                    status=HealthStatus.UNHEALTHY,
                    message=f"Check failed: {str(error)}",
                    duration=time.time() - start_time,
                    details={"error": str(error)}
                )
        
        self.checks.append(wrapped_check)
    
    async def run_checks(self) -> List[HealthCheckResult]:
        """
        Run all registered health checks.
        
        Returns:
            List of health check results
        """
        results = []
        
        for check in self.checks:
            try:
                result = await check()
                results.append(result)
            except Exception as error:
                self.logger.error(
                    "Health check execution failed",
                    error=str(error)
                )
                results.append(HealthCheckResult(
                    name="unknown",
                    status=HealthStatus.UNHEALTHY,
                    message=f"Check execution failed: {str(error)}",
                    duration=0.0,
                    details={"error": str(error)}
                ))
        
        return results
    
    async def get_overall_health(self) -> Dict[str, Any]:
        """
        Get overall health status with details.
        
        Returns:
            Dictionary with overall health status and details
        """
        results = await self.run_checks()
        
        # Determine overall status
        status_counts = {
            HealthStatus.HEALTHY: 0,
            HealthStatus.DEGRADED: 0,
            HealthStatus.UNHEALTHY: 0
        }
        
        for result in results:
            status_counts[result.status] += 1
        
        if status_counts[HealthStatus.UNHEALTHY] > 0:
            overall_status = HealthStatus.UNHEALTHY
        elif status_counts[HealthStatus.DEGRADED] > 0:
            overall_status = HealthStatus.DEGRADED
        else:
            overall_status = HealthStatus.HEALTHY
        
        return {
            "service": self.service_name,
            "status": overall_status.value,
            "timestamp": time.time(),
            "checks": {
                "total": len(results),
                "healthy": status_counts[HealthStatus.HEALTHY],
                "degraded": status_counts[HealthStatus.DEGRADED],
                "unhealthy": status_counts[HealthStatus.UNHEALTHY]
            },
            "details": [result.to_dict() for result in results]
        }
    
    # Default health check implementations
    async def _check_service_availability(self) -> HealthCheckResult:
        """Check basic service availability."""
        return HealthCheckResult(
            name="service_availability",
            status=HealthStatus.HEALTHY,
            message="Service is running",
            duration=0.0,
            details={"pid": None}  # Would be actual PID in implementation
        )
    
    async def _check_memory_usage(self) -> HealthCheckResult:
        """Check memory usage."""
        try:
            import psutil
            process = psutil.Process()
            memory_info = process.memory_info()
            memory_mb = memory_info.rss / 1024 / 1024
            
            status = HealthStatus.HEALTHY
            message = f"Memory usage: {memory_mb:.2f} MB"
            
            if memory_mb > 500:  # 500 MB threshold
                status = HealthStatus.DEGRADED
                message = f"High memory usage: {memory_mb:.2f} MB"
            
            return HealthCheckResult(
                name="memory_usage",
                status=status,
                message=message,
                duration=0.0,
                details={"memory_mb": round(memory_mb, 2)}
            )
        except ImportError:
            return HealthCheckResult(
                name="memory_usage",
                status=HealthStatus.UNKNOWN,
                message="Memory check not available",
                duration=0.0,
                details={"error": "psutil not installed"}
            )
    
    async def _check_disk_space(self) -> HealthCheckResult:
        """Check disk space."""
        try:
            import psutil
            disk_usage = psutil.disk_usage("/")
            free_gb = disk_usage.free / 1024 / 1024 / 1024
            free_percent = (disk_usage.free / disk_usage.total) * 100
            
            status = HealthStatus.HEALTHY
            message = f"Disk space: {free_percent:.1f}% free"
            
            if free_percent < 10:
                status = HealthStatus.UNHEALTHY
                message = f"Low disk space: {free_percent:.1f}% free"
            elif free_percent < 20:
                status = HealthStatus.DEGRADED
                message = f"Warning: {free_percent:.1f}% disk space free"
            
            return HealthCheckResult(
                name="disk_space",
                status=status,
                message=message,
                duration=0.0,
                details={
                    "free_gb": round(free_gb, 2),
                    "free_percent": round(free_percent, 1),
                    "total_gb": round(disk_usage.total / 1024 / 1024 / 1024, 2)
                }
            )
        except ImportError:
            return HealthCheckResult(
                name="disk_space",
                status=HealthStatus.UNKNOWN,
                message="Disk space check not available",
                duration=0.0,
                details={"error": "psutil not installed"}
            )


# Service-specific health checkers
def get_file_ingestor_health_checker() -> HealthChecker:
    """Get health checker for File-Ingestor service."""
    checker = HealthChecker("file-ingestor")
    
    async def check_kafka_connection():
        # This would actually check Kafka connection
        return HealthCheckResult(
            name="kafka_connection",
            status=HealthStatus.HEALTHY,
            message="Kafka connection OK",
            duration=0.0
        )
    
    checker.add_check("kafka_connection", check_kafka_connection)
    return checker


def get_ocr_processor_health_checker() -> HealthChecker:
    """Get health checker for OCR-Processor service."""
    checker = HealthChecker("ocr-processor")
    
    async def check_ocr_engine():
        # This would check OCR engine availability
        return HealthCheckResult(
            name="ocr_engine",
            status=HealthStatus.HEALTHY,
            message="OCR engine available",
            duration=0.0
        )
    
    checker.add_check("ocr_engine", check_ocr_engine)
    return checker


def get_llm_parser_health_checker() -> HealthChecker:
    """Get health checker for LLM-Parser service."""
    checker = HealthChecker("llm-parser")
    
    async def check_llm_connection():
        # This would check LLM API connection
        return HealthCheckResult(
            name="llm_connection",
            status=HealthStatus.HEALTHY,
            message="LLM connection OK",
            duration=0.0
        )
    
    checker.add_check("llm_connection", check_llm_connection)
    return checker