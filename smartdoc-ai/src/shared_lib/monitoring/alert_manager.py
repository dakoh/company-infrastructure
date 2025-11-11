# company-infrastructure/smartdoc-ai/src/shared_lib/monitoring/alert_manager.py
"""
Alert management library for SmartDoc-AI services.
Provides standardized alerting and notification system.
PEP 8 compliant with multiple notification channels.
"""

import smtplib
import requests
from typing import Dict, Any, List, Optional
from dataclasses import dataclass
from enum import Enum
import json

from shared_lib.custom_logging.structured_logger import get_logger


logger = get_logger("alert-manager")


class AlertSeverity(Enum):
    """Alert severity levels."""
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


class NotificationChannel(Enum):
    """Notification channels."""
    SLACK = "slack"
    EMAIL = "email"
    WEBHOOK = "webhook"
    LOG = "log"


@dataclass
class Alert:
    """Alert representation."""
    id: str
    title: str
    message: str
    severity: AlertSeverity
    source: str
    timestamp: float
    labels: Dict[str, str]
    resolved: bool = False


class AlertManager:
    """
    Alert manager for SmartDoc-AI services.
    
    Manages alerts and sends notifications through configured channels.
    """
    
    def __init__(self):
        """Initialize alert manager."""
        self.alerts: Dict[str, Alert] = {}
        self.notification_channels: List[NotificationChannel] = [NotificationChannel.LOG]
        self.logger = get_logger("alert-manager")
        
        # Configuration
        self.slack_webhook_url: Optional[str] = None
        self.email_config: Optional[Dict[str, str]] = None
        self.webhook_urls: List[str] = []
    
    def configure_slack(self, webhook_url: str) -> None:
        """
        Configure Slack notifications.
        
        Args:
            webhook_url: Slack webhook URL
        """
        self.slack_webhook_url = webhook_url
        if NotificationChannel.SLACK not in self.notification_channels:
            self.notification_channels.append(NotificationChannel.SLACK)
        
        self.logger.info("Slack notifications configured")
    
    def configure_email(self, smtp_server: str, smtp_port: int, 
                       username: str, password: str, 
                       from_addr: str, to_addrs: List[str]) -> None:
        """
        Configure email notifications.
        
        Args:
            smtp_server: SMTP server hostname
            smtp_port: SMTP server port
            username: SMTP username
            password: SMTP password
            from_addr: From email address
            to_addrs: List of recipient email addresses
        """
        self.email_config = {
            "smtp_server": smtp_server,
            "smtp_port": smtp_port,
            "username": username,
            "password": password,
            "from_addr": from_addr,
            "to_addrs": to_addrs
        }
        
        if NotificationChannel.EMAIL not in self.notification_channels:
            self.notification_channels.append(NotificationChannel.EMAIL)
        
        self.logger.info("Email notifications configured")
    
    def add_webhook(self, webhook_url: str) -> None:
        """
        Add webhook notification channel.
        
        Args:
            webhook_url: Webhook URL
        """
        self.webhook_urls.append(webhook_url)
        if NotificationChannel.WEBHOOK not in self.notification_channels:
            self.notification_channels.append(NotificationChannel.WEBHOOK)
    
    def create_alert(self, title: str, message: str, severity: AlertSeverity, 
                    source: str, labels: Dict[str, str] = None) -> str:
        """
        Create a new alert.
        
        Args:
            title: Alert title
            message: Alert message
            severity: Alert severity
            source: Alert source (service name)
            labels: Additional labels
            
        Returns:
            Alert ID
        """
        import uuid
        import time
        
        alert_id = str(uuid.uuid4())
        alert = Alert(
            id=alert_id,
            title=title,
            message=message,
            severity=severity,
            source=source,
            timestamp=time.time(),
            labels=labels or {}
        )
        
        self.alerts[alert_id] = alert
        
        # Send notifications
        self._send_notifications(alert)
        
        self.logger.warning(
            "Alert created",
            alert_id=alert_id,
            title=title,
            severity=severity.value,
            source=source
        )
        
        return alert_id
    
    def resolve_alert(self, alert_id: str) -> bool:
        """
        Resolve an alert.
        
        Args:
            alert_id: ID of alert to resolve
            
        Returns:
            True if alert was resolved, False if not found
        """
        if alert_id in self.alerts:
            self.alerts[alert_id].resolved = True
            
            # Send resolution notification
            self._send_resolution_notification(self.alerts[alert_id])
            
            self.logger.info(
                "Alert resolved",
                alert_id=alert_id
            )
            
            return True
        
        return False
    
    def _send_notifications(self, alert: Alert) -> None:
        """
        Send notifications for an alert.
        
        Args:
            alert: Alert to notify about
        """
        for channel in self.notification_channels:
            try:
                if channel == NotificationChannel.SLACK:
                    self._send_slack_notification(alert)
                elif channel == NotificationChannel.EMAIL:
                    self._send_email_notification(alert)
                elif channel == NotificationChannel.WEBHOOK:
                    self._send_webhook_notification(alert)
                elif channel == NotificationChannel.LOG:
                    self._send_log_notification(alert)
            except Exception as error:
                self.logger.error(
                    "Failed to send notification",
                    channel=channel.value,
                    error=str(error)
                )
    
    def _send_resolution_notification(self, alert: Alert) -> None:
        """
        Send resolution notification.
        
        Args:
            alert: Resolved alert
        """
        resolution_message = f"✅ RESOLVED: {alert.title}"
        
        for channel in self.notification_channels:
            try:
                if channel == NotificationChannel.SLACK:
                    self._send_slack_message(resolution_message)
                elif channel == NotificationChannel.LOG:
                    self.logger.info(resolution_message)
            except Exception as error:
                self.logger.error(
                    "Failed to send resolution notification",
                    channel=channel.value,
                    error=str(error)
                )
    
    def _send_slack_notification(self, alert: Alert) -> None:
        """Send Slack notification."""
        if not self.slack_webhook_url:
            return
        
        # Determine color based on severity
        color_map = {
            AlertSeverity.INFO: "#36a64f",
            AlertSeverity.WARNING: "#ffcc00", 
            AlertSeverity.ERROR: "#ff6600",
            AlertSeverity.CRITICAL: "#cc0000"
        }
        
        payload = {
            "attachments": [
                {
                    "color": color_map.get(alert.severity, "#cccccc"),
                    "title": f"🚨 {alert.title}",
                    "text": alert.message,
                    "fields": [
                        {
                            "title": "Severity",
                            "value": alert.severity.value.upper(),
                            "short": True
                        },
                        {
                            "title": "Source", 
                            "value": alert.source,
                            "short": True
                        },
                        {
                            "title": "Timestamp",
                            "value": f"<!date^{int(alert.timestamp)}^{{date_num}} {{time_secs}}|{alert.timestamp}>",
                            "short": False
                        }
                    ],
                    "footer": "SmartDoc-AI Monitoring",
                    "ts": alert.timestamp
                }
            ]
        }
        
        response = requests.post(
            self.slack_webhook_url,
            json=payload,
            timeout=10
        )
        response.raise_for_status()
    
    def _send_slack_message(self, message: str) -> None:
        """Send simple Slack message."""
        if not self.slack_webhook_url:
            return
        
        payload = {"text": message}
        requests.post(self.slack_webhook_url, json=payload, timeout=10)
    
    def _send_email_notification(self, alert: Alert) -> None:
        """Send email notification."""
        if not self.email_config:
            return
        
        # Email implementation would go here
        # This is a simplified version
        subject = f"[{alert.severity.value.upper()}] {alert.title}"
        body = f"""
        Alert Details:
        
        Title: {alert.title}
        Message: {alert.message}
        Severity: {alert.severity.value}
        Source: {alert.source}
        Timestamp: {alert.timestamp}
        
        Labels: {json.dumps(alert.labels, indent=2)}
        """
        
        # In production, you would use smtplib to send the email
        self.logger.info(
            "Would send email notification",
            subject=subject,
            to_addrs=self.email_config["to_addrs"]
        )
    
    def _send_webhook_notification(self, alert: Alert) -> None:
        """Send webhook notification."""
        payload = {
            "alert_id": alert.id,
            "title": alert.title,
            "message": alert.message,
            "severity": alert.severity.value,
            "source": alert.source,
            "timestamp": alert.timestamp,
            "labels": alert.labels
        }
        
        for webhook_url in self.webhook_urls:
            try:
                response = requests.post(
                    webhook_url,
                    json=payload,
                    timeout=10
                )
                response.raise_for_status()
            except Exception as error:
                self.logger.error(
                    "Webhook notification failed",
                    webhook_url=webhook_url,
                    error=str(error)
                )
    
    def _send_log_notification(self, alert: Alert) -> None:
        """Send log notification."""
        log_method = {
            AlertSeverity.INFO: self.logger.info,
            AlertSeverity.WARNING: self.logger.warning,
            AlertSeverity.ERROR: self.logger.error,
            AlertSeverity.CRITICAL: self.logger.critical
        }
        
        log_message = f"ALERT [{alert.severity.value}]: {alert.title} - {alert.message}"
        log_method[alert.severity](
            log_message,
            alert_id=alert.id,
            source=alert.source
        )
    
    def get_active_alerts(self) -> List[Alert]:
        """Get all active (unresolved) alerts."""
        return [alert for alert in self.alerts.values() if not alert.resolved]
    
    def get_alert_stats(self) -> Dict[str, Any]:
        """Get alert statistics."""
        total_alerts = len(self.alerts)
        active_alerts = len(self.get_active_alerts())
        resolved_alerts = total_alerts - active_alerts
        
        severity_counts = {}
        for alert in self.alerts.values():
            severity = alert.severity.value
            severity_counts[severity] = severity_counts.get(severity, 0) + 1
        
        return {
            "total_alerts": total_alerts,
            "active_alerts": active_alerts,
            "resolved_alerts": resolved_alerts,
            "severity_breakdown": severity_counts
        }


# Global alert manager instance
_alert_manager: Optional[AlertManager] = None


def get_alert_manager() -> AlertManager:
    """Get global alert manager instance."""
    global _alert_manager
    if _alert_manager is None:
        _alert_manager = AlertManager()
    return _alert_manager


# Convenience functions for common alert types
def alert_service_down(service_name: str, error_message: str) -> str:
    """
    Create service down alert.
    
    Args:
        service_name: Name of the service
        error_message: Error message
        
    Returns:
        Alert ID
    """
    alert_manager = get_alert_manager()
    return alert_manager.create_alert(
        title=f"Service {service_name} is down",
        message=f"Service {service_name} is not responding: {error_message}",
        severity=AlertSeverity.CRITICAL,
        source=service_name,
        labels={"alert_type": "service_down"}
    )


def alert_high_error_rate(service_name: str, error_rate: float) -> str:
    """
    Create high error rate alert.
    
    Args:
        service_name: Name of the service
        error_rate: Current error rate
        
    Returns:
        Alert ID
    """
    alert_manager = get_alert_manager()
    return alert_manager.create_alert(
        title=f"High error rate in {service_name}",
        message=f"Error rate is {error_rate:.1%} in service {service_name}",
        severity=AlertSeverity.ERROR,
        source=service_name,
        labels={"alert_type": "high_error_rate", "error_rate": str(error_rate)}
    )


def alert_resource_usage(service_name: str, resource_type: str, usage: float) -> str:
    """
    Create resource usage alert.
    
    Args:
        service_name: Name of the service
        resource_type: Type of resource (cpu, memory, disk)
        usage: Usage percentage
        
    Returns:
        Alert ID
    """
    severity = AlertSeverity.WARNING if usage > 80 else AlertSeverity.INFO
    
    alert_manager = get_alert_manager()
    return alert_manager.create_alert(
        title=f"High {resource_type} usage in {service_name}",
        message=f"{resource_type.upper()} usage is {usage:.1%} in service {service_name}",
        severity=severity,
        source=service_name,
        labels={
            "alert_type": "resource_usage",
            "resource": resource_type,
            "usage": str(usage)
        }
    )