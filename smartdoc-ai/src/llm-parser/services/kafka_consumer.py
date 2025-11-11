# SmartDoc-AI/src/llm-parser/services/kafka_consumer.py

"""
Production-ready Kafka consumer and producer for LLM Parser Service.

Handles message consumption from OCR processor and sends results to next services.
PEP 8 compliant with comprehensive error handling and structured logging.
Updated for centralized company Kafka infrastructure.
"""

import asyncio
import json
import logging
from typing import Dict, Any, Optional, Callable

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError

from shared_lib.custom_logging.structured_logger import get_logger
from shared_lib.error_handling.error_handler import ErrorHandler, ErrorContext
from services.json_extractor import JSONExtractor, ExtractionResult
from config.settings import get_settings


class KafkaConsumerService:
    """
    Production-ready Kafka service for LLM Parser.
    
    Handles both consumption of processed files from OCR processor
    and production of analyzed results to next services.
    Updated for company-wide centralized Kafka infrastructure.
    """
    
    def __init__(self, processor_callback: Callable):
        """
        Initialize Kafka consumer service.
        
        Args:
            processor_callback: Callback function for processing messages
        """
        self.settings = get_settings()
        self.processor_callback = processor_callback
        
        self.logger = get_logger("llm-parser-kafka")
        self.error_handler = ErrorHandler("llm-parser-kafka", self.logger)
        
        # Kafka components
        self.consumer: Optional[AIOKafkaConsumer] = None
        self.producer: Optional[AIOKafkaProducer] = None
        
        # Service state
        self.is_connected = False
        self.is_running = False
        
        # Statistics
        self.metrics = {
            "messages_processed": 0,
            "messages_failed": 0,
            "messages_by_type": {},
            "last_processed": None,
            "consumer_lag": 0
        }
        
        self.logger.info(
            "Kafka consumer service initialized for company infrastructure",
            bootstrap_servers=self.settings.kafka_bootstrap_servers,
            input_topic=self.settings.kafka_input_topic,
            output_topic=self.settings.kafka_output_topic,
            error_topic=self.settings.kafka_error_topic,
            group_id=self.settings.kafka_consumer_group,
            client_id=self.settings.kafka_client_id
        )
    
    async def start(self) -> None:
        """Start Kafka consumer and producer."""
        try:
            self.logger.info(
                "Starting Kafka consumer service",
                process="startup"
            )
            
            # Start consumer with centralized configuration
            self.consumer = AIOKafkaConsumer(
                self.settings.kafka_input_topic,
                bootstrap_servers=self.settings.kafka_bootstrap_servers,
                group_id=self.settings.kafka_consumer_group,
                client_id=self.settings.kafka_client_id,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset=self.settings.kafka_auto_offset_reset,
                enable_auto_commit=self.settings.kafka_enable_auto_commit,
                session_timeout_ms=self.settings.kafka_session_timeout_ms
            )
            
            # Start producer with centralized configuration
            self.producer = AIOKafkaProducer(
                bootstrap_servers=self.settings.kafka_bootstrap_servers,
                client_id=f"{self.settings.kafka_client_id}-producer",
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                security_protocol=self.settings.kafka_security_protocol
            )
            
            await self.consumer.start()
            await self.producer.start()
            
            self.is_connected = True
            self.is_running = True
            
            self.logger.info(
                "Kafka consumer service started successfully",
                process="startup",
                status="running",
                topics={
                    "input": self.settings.kafka_input_topic,
                    "output": self.settings.kafka_output_topic,
                    "error": self.settings.kafka_error_topic
                }
            )
            
            # Start message processing loop
            asyncio.create_task(self._process_messages())
            
        except Exception as error:
            self.logger.error(
                "Failed to start Kafka consumer service",
                process="startup",
                error=str(error)
            )
            raise
    
    async def stop(self) -> None:
        """Stop Kafka consumer and producer."""
        self.logger.info(
            "Stopping Kafka consumer service",
            process="shutdown"
        )
        
        self.is_running = False
        self.is_connected = False
        
        if self.consumer:
            await self.consumer.stop()
        if self.producer:
            await self.producer.stop()
        
        self.logger.info(
            "Kafka consumer service stopped",
            process="shutdown",
            status="stopped",
            messages_processed=self.metrics["messages_processed"],
            messages_failed=self.metrics["messages_failed"],
            messages_by_type=self.metrics["messages_by_type"]
        )
    
    async def _process_messages(self) -> None:
        """Main message processing loop."""
        self.logger.info("Starting Kafka message processing loop")
        
        try:
            async for message in self.consumer:
                if not self.is_running:
                    break
                
                await self._handle_message(message)
                
        except Exception as error:
            self.logger.error(
                "Error in Kafka message processing loop",
                error=str(error)
            )
            self.is_connected = False
    
    async def _handle_message(self, message: Any) -> None:
        """
        Handle individual Kafka message.
        
        Args:
            message: Kafka message object
        """
        message_info = {
            "topic": message.topic,
            "partition": message.partition,
            "offset": message.offset,
            "timestamp": message.timestamp
        }
        
        try:
            self.logger.info(
                "Received Kafka message",
                **message_info
            )
            
            # Validate message structure for multiple document types
            validation_result = self._validate_message(message.value)
            if not validation_result["valid"]:
                self.logger.warning(
                    "Invalid message structure, skipping",
                    **message_info,
                    message_value=message.value,
                    validation_errors=validation_result["errors"]
                )
                return
            
            # Extract document type for metrics and routing
            document_type = message.value.get("document_type", "unknown")
            
            # Process message via callback (LLM orchestrator)
            result = await self.processor_callback(message.value)
            
            # Update metrics by document type
            self._update_metrics(document_type, result.success)
            
            # Send result to appropriate topic based on centralized naming
            if result.success:
                await self._send_success_result(result, message.value, document_type)
            else:
                await self._send_error_result(result, message.value, document_type)
            
            # Update general metrics
            self.metrics["messages_processed"] += 1
            self.metrics["last_processed"] = asyncio.get_event_loop().time()
            
            self.logger.info(
                "Message processed successfully",
                **message_info,
                file_id=message.value.get("file_id", "unknown"),
                document_type=document_type
            )
            
        except Exception as error:
            document_type = message.value.get("document_type", "unknown")
            self.metrics["messages_failed"] += 1
            self._update_document_type_metrics(document_type, "failed")
            
            error_context = ErrorContext(
                file_id=message.value.get("file_id", "unknown"),
                document_type=document_type,
                processing_stage="kafka_message_handling",
                kafka_topic=message.topic,
                additional_data=message_info
            )
            
            self.logger.error(
                "Failed to process Kafka message",
                **message_info,
                document_type=document_type,
                error=str(error)
            )
            
            # Send to centralized error topic
            await self._send_to_error_topic(message.value, str(error), document_type)
            
            self.error_handler.handle_error(error, error_context)
    
    def _validate_message(self, message: Dict[str, Any]) -> Dict[str, Any]:
        """
        Validate Kafka message structure for multiple document types.
        
        Args:
            message: Message to validate
            
        Returns:
            Dictionary with validation result and errors
        """
        errors = []
        
        # Required fields for all document types
        required_fields = ["file_id", "anonymized_text"]
        
        for field in required_fields:
            if field not in message:
                errors.append(f"missing_required_field_{field}")
        
        # Validate text content
        anonymized_text = message.get("anonymized_text", "")
        if not anonymized_text or len(anonymized_text.strip()) < 10:
            errors.append("invalid_or_too_short_text")
        
        # Validate document type if provided
        document_type = message.get("document_type")
        if document_type and not isinstance(document_type, str):
            errors.append("invalid_document_type_format")
        
        return {
            "valid": len(errors) == 0,
            "errors": errors,
            "document_type": document_type or "unknown"
        }
    
    def _update_metrics(self, document_type: str, success: bool) -> None:
        """
        Update metrics by document type.
        
        Args:
            document_type: Type of document processed
            success: Whether processing was successful
        """
        if document_type not in self.metrics["messages_by_type"]:
            self.metrics["messages_by_type"][document_type] = {
                "processed": 0,
                "successful": 0,
                "failed": 0
            }
        
        self.metrics["messages_by_type"][document_type]["processed"] += 1
        
        if success:
            self.metrics["messages_by_type"][document_type]["successful"] += 1
        else:
            self.metrics["messages_by_type"][document_type]["failed"] += 1
    
    def _update_document_type_metrics(self, document_type: str, status: str) -> None:
        """
        Update document type metrics for error cases.
        
        Args:
            document_type: Type of document
            status: Status to update (failed)
        """
        if document_type not in self.metrics["messages_by_type"]:
            self.metrics["messages_by_type"][document_type] = {
                "processed": 0,
                "successful": 0,
                "failed": 0
            }
        
        if status == "failed":
            self.metrics["messages_by_type"][document_type]["failed"] += 1
    
    async def _send_success_result(
        self, 
        result: ExtractionResult, 
        original_message: Dict[str, Any],
        document_type: str
    ) -> None:
        """
        Send successful processing result to centralized output topic.
        
        Args:
            result: Successful extraction result
            original_message: Original Kafka message
            document_type: Type of document processed
        """
        event = {
            "file_id": result.file_id,
            "document_type": document_type,
            "original_message": {
                "file_path": original_message.get("file_path"),
                "filename": original_message.get("filename"),
                "processing_time": original_message.get("processing_time"),
                "detected_document_type": original_message.get("document_type")
            },
            "extraction_result": {
                "success": result.success,
                "processing_time": result.processing_time,
                "document_type": result.document_type,
                "validation_passed": (
                    result.validation_result.is_valid 
                    if result.validation_result else None
                ),
                "deepseek_metrics": {
                    "response_time": (
                        result.deepseek_response.response_time 
                        if result.deepseek_response else None
                    ),
                    "tokens_used": (
                        result.deepseek_response.tokens_used 
                        if result.deepseek_response else None
                    )
                } if result.deepseek_response else None
            },
            "validation_summary": (
                result.validation_result.summary 
                if result.validation_result else None
            ),
            "extracted_data": result.extracted_data,
            "timestamp": asyncio.get_event_loop().time(),
            "service": "llm-parser",
            "version": "1.0.0"
        }
        
        try:
            await self.producer.send_and_wait(self.settings.kafka_output_topic, event)
            
            self.logger.info(
                "Success result sent to centralized output topic",
                file_id=result.file_id,
                document_type=document_type,
                topic=self.settings.kafka_output_topic,
                processing_time=result.processing_time
            )
            
        except Exception as error:
            self.logger.error(
                "Failed to send success result",
                file_id=result.file_id,
                document_type=document_type,
                topic=self.settings.kafka_output_topic,
                error=str(error)
            )
            raise
    
    async def _send_error_result(
        self, 
        result: ExtractionResult, 
        original_message: Dict[str, Any],
        document_type: str
    ) -> None:
        """
        Send processing error to centralized error topic.
        
        Args:
            result: Failed extraction result
            original_message: Original Kafka message
            document_type: Type of document that failed
        """
        event = {
            "file_id": result.file_id,
            "document_type": document_type,
            "original_message": {
                "file_path": original_message.get("file_path"),
                "filename": original_message.get("filename"),
                "detected_document_type": original_message.get("document_type")
            },
            "error_result": {
                "success": result.success,
                "error_message": result.error_message,
                "processing_time": result.processing_time,
                "document_type": result.document_type
            },
            "timestamp": asyncio.get_event_loop().time(),
            "service": "llm-parser",
            "error_type": "processing_error"
        }
        
        try:
            await self.producer.send_and_wait(self.settings.kafka_error_topic, event)
            
            self.logger.info(
                "Error result sent to centralized error topic",
                file_id=result.file_id,
                document_type=document_type,
                topic=self.settings.kafka_error_topic,
                error_message=result.error_message
            )
            
        except Exception as error:
            self.logger.error(
                "Failed to send error result",
                file_id=result.file_id,
                document_type=document_type,
                topic=self.settings.kafka_error_topic,
                error=str(error)
            )
            # Don't raise to avoid infinite error loops
    
    async def _send_to_error_topic(
        self, 
        message: Dict[str, Any], 
        error_message: str,
        document_type: str
    ) -> None:
        """
        Send message to centralized error topic for manual processing.
        
        Args:
            message: Original message that failed
            error_message: Error description
            document_type: Type of document that failed
        """
        error_event = {
            "original_message": message,
            "error_message": error_message,
            "document_type": document_type,
            "timestamp": asyncio.get_event_loop().time(),
            "service": "llm-parser",
            "error_type": "processing_failed"
        }
        
        try:
            await self.producer.send_and_wait(
                self.settings.kafka_error_topic, 
                error_event
            )
            
            self.logger.warning(
                "Message sent to centralized error topic",
                file_id=message.get("file_id", "unknown"),
                document_type=document_type,
                topic=self.settings.kafka_error_topic,
                error_message=error_message
            )
            
        except Exception as error:
            self.logger.error(
                "Failed to send to error topic",
                file_id=message.get("file_id", "unknown"),
                document_type=document_type,
                topic=self.settings.kafka_error_topic,
                error=str(error)
            )
    
    async def send_message(self, topic: str, message: Dict[str, Any]) -> None:
        """
        Send message to Kafka topic.
        
        Args:
            topic: Target topic
            message: Message to send
        """
        try:
            await self.producer.send_and_wait(topic, message)
            
            self.logger.debug(
                "Message sent successfully",
                topic=topic,
                message_keys=list(message.keys())
            )
            
        except Exception as error:
            self.logger.error(
                "Failed to send message",
                topic=topic,
                error=str(error)
            )
            raise
    
    async def send_metrics(self, metrics: Dict[str, Any]) -> None:
        """
        Send service metrics to metrics topic.
        
        Args:
            metrics: Metrics data to send
        """
        if not self.settings.enable_metrics:
            return
        
        # Include document type metrics
        enhanced_metrics = {
            **metrics,
            "messages_by_type": self.metrics["messages_by_type"]
        }
        
        metrics_event = {
            "service": "llm-parser",
            "metrics": enhanced_metrics,
            "timestamp": asyncio.get_event_loop().time()
        }
        
        try:
            await self.producer.send_and_wait(
                self.settings.kafka_metrics_topic, 
                metrics_event
            )
            
            self.logger.debug("Metrics sent successfully")
            
        except Exception as error:
            self.logger.warning(
                "Failed to send metrics",
                error=str(error)
            )
    
    def get_status(self) -> Dict[str, Any]:
        """Get current service status and metrics."""
        consumer_status = {}
        if self.consumer:
            try:
                # Get consumer assignment and position for lag calculation
                assignment = self.consumer.assignment()
                positions = {}
                for tp in assignment:
                    position = self.consumer.position(tp)
                    positions[str(tp)] = position
                
                consumer_status = {
                    "assignment": positions,
                    "connected": True
                }
            except Exception as error:
                consumer_status = {
                    "connected": False,
                    "error": str(error)
                }
        
        return {
            "kafka_consumer": {
                "connected": self.is_connected,
                "running": self.is_running,
                "status": "healthy" if self.is_connected else "degraded",
                **consumer_status
            },
            "kafka_producer": {
                "connected": self.is_connected,
                "status": "healthy" if self.is_connected else "degraded"
            },
            "metrics": self.metrics,
            "document_types_processed": list(self.metrics["messages_by_type"].keys()),
            "centralized_topics": {
                "input": self.settings.kafka_input_topic,
                "output": self.settings.kafka_output_topic,
                "error": self.settings.kafka_error_topic
            },
            "infrastructure": {
                "bootstrap_servers": self.settings.kafka_bootstrap_servers,
                "consumer_group": self.settings.kafka_consumer_group,
                "client_id": self.settings.kafka_client_id
            }
        }


# Convenience function for easy service creation
def get_kafka_consumer_service(processor_callback: Callable) -> KafkaConsumerService:
    """
    Get configured Kafka consumer service instance.
    
    Args:
        processor_callback: Callback function for processing messages
        
    Returns:
        Configured KafkaConsumerService instance
    """
    return KafkaConsumerService(processor_callback)


# Example usage with centralized configuration
if __name__ == "__main__":
    async def example_processor(message: Dict[str, Any]) -> Dict[str, Any]:
        """Example processor callback with document type support."""
        document_type = message.get("document_type", "invoice")
        print(f"Processing {document_type} message: {message.get('file_id')}")
        return {"success": True, "processed": True, "document_type": document_type}
    
    async def example_usage():
        """Example usage of Kafka consumer service with centralized config."""
        service = get_kafka_consumer_service(example_processor)
        
        try:
            await service.start()
            print("Kafka service started with centralized configuration. Press Ctrl+C to stop.")
            
            # Keep running
            while True:
                await asyncio.sleep(1)
                
        except KeyboardInterrupt:
            print("Stopping...")
        finally:
            await service.stop()
    
    # Run example
    asyncio.run(example_usage())