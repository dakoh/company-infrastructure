# SmartDoc-AI/src/ocr-processor/services/kafka_consumer.py

"""
Kafka consumer and producer service for OCR Processor.
Updated for centralized company Kafka infrastructure.
PEP 8 compliant with comprehensive error handling.
"""

import asyncio
import json
import logging
from typing import Callable, Optional, Dict, Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from config.settings import get_settings
from shared_lib.custom_logging.structured_logger import get_logger


logger = get_logger("ocr-processor-kafka")


class KafkaConsumerService:
    """Service to consume and produce Kafka messages for OCR Processor."""
    
    def __init__(self, processor_callback: Callable):
        self.settings = get_settings()
        self.processor_callback = processor_callback
        self.consumer: Optional[AIOKafkaConsumer] = None
        self.producer: Optional[AIOKafkaProducer] = None
        self.is_connected = False
        
    async def start(self):
        """Start Kafka consumer and producer with central cluster config."""
        try:
            # Start consumer with centralized configuration
            self.consumer = AIOKafkaConsumer(
                self.settings.kafka_input_topic,  # smartdoc.files.received
                bootstrap_servers=self.settings.kafka_bootstrap_servers,  # kafka-1:9092,kafka-2:9092,kafka-3:9092
                group_id=self.settings.kafka_consumer_group,  # smartdoc-ocr-processor
                client_id=self.settings.kafka_client_id,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset=self.settings.kafka_auto_offset_reset,
                enable_auto_commit=self.settings.kafka_enable_auto_commit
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
            
            logger.info(
                "Kafka consumer and producer started successfully for central cluster",
                process="startup",
                bootstrap_servers=self.settings.kafka_bootstrap_servers,
                input_topic=self.settings.kafka_input_topic,
                consumer_group=self.settings.kafka_consumer_group
            )
            
            # Start message processing
            asyncio.create_task(self._process_messages())
            
        except Exception as error:
            logger.error(
                "Failed to start Kafka consumer/producer", 
                process='startup', 
                error=str(error)
            )
            raise
    
    async def stop(self):
        """Stop Kafka consumer and producer."""
        if self.consumer:
            await self.consumer.stop()
        if self.producer:
            await self.producer.stop()
            
        self.is_connected = False
        logger.info(
            "Kafka consumer and producer stopped",
            process="shutdown"
        )
    
    async def send_message(self, topic: str, message: Dict[str, Any]):
        """Send message to Kafka topic."""
        try:
            await self.producer.send_and_wait(topic, message)
            logger.debug(
                "Message sent successfully",
                process="kafka_producer",
                topic=topic
            )
        except Exception as error:
            logger.error(
                "Failed to send message",
                process="kafka_producer",
                topic=topic,
                error=str(error)
            )
            raise
    
    async def _process_messages(self):
        """Process incoming Kafka messages."""
        try:
            async for message in self.consumer:
                logger.info(
                    "Received message from Kafka",
                    process="kafka_consumer",
                    topic=message.topic,
                    partition=message.partition,
                    offset=message.offset
                )
                
                try:
                    # Process message via callback
                    await self.processor_callback(message.value)
                    
                    logger.debug(
                        "Successfully processed Kafka message",
                        process="message_processing",
                        file_id=message.value.get("file_id", "unknown")
                    )
                    
                except Exception as error:
                    logger.error(
                        "Error processing Kafka message",
                        process="message_processing",
                        file_id=message.value.get("file_id", "unknown"),
                        error=str(error)
                    )
                    # Error handling will be done in processor callback
                    
        except Exception as error:
            logger.error(
                "Error in Kafka message processing loop",
                process="kafka_consumer",
                error=str(error)
            )
            self.is_connected = False
    
    def get_status(self) -> Dict[str, Any]:
        """Get Kafka service status."""
        return {
            "kafka_consumer": {
                "connected": self.is_connected,
                "status": "running" if self.is_connected else "stopped",
                "input_topic": self.settings.kafka_input_topic,
                "consumer_group": self.settings.kafka_consumer_group
            },
            "kafka_producer": {
                "connected": self.is_connected,
                "status": "running" if self.is_connected else "stopped"
            },
            "infrastructure": {
                "bootstrap_servers": self.settings.kafka_bootstrap_servers,
                "security_protocol": self.settings.kafka_security_protocol
            }
        }