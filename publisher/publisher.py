"""
Publisher Service - Event Generator dengan Duplikasi
Mensimulasikan publisher yang mengirim events ke aggregator
Termasuk intentional duplicates untuk testing idempotency
"""
import asyncio
import httpx
import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Any

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class EventPublisher:
    """
    Publisher yang mengirim events ke aggregator dengan duplikasi
    """
    
    def __init__(
        self,
        aggregator_url: str,
        total_events: int = 20000,
        duplicate_rate: float = 0.30,
        batch_size: int = 100
    ):
        self.aggregator_url = aggregator_url.rstrip('/')
        self.total_events = total_events
        self.duplicate_rate = duplicate_rate
        self.batch_size = batch_size
        
        # Topics untuk variasi
        self.topics = [
            "user.login",
            "user.logout",
            "user.signup",
            "order.created",
            "order.completed",
            "order.cancelled",
            "payment.processed",
            "payment.failed",
            "inventory.updated",
            "notification.sent"
        ]
        
        # Sources
        self.sources = [
            "auth-service",
            "order-service",
            "payment-service",
            "inventory-service",
            "notification-service"
        ]
        
        # Statistics
        self.stats = {
            "total_sent": 0,
            "unique_sent": 0,
            "duplicates_sent": 0,
            "batches_sent": 0,
            "errors": 0,
            "start_time": None,
            "end_time": None
        }
        
        # Store event IDs for duplication
        self.event_pool: List[Dict[str, Any]] = []
    
    def generate_event(self) -> Dict[str, Any]:
        """
        Generate random event
        """
        event_id = str(uuid.uuid4())
        topic = random.choice(self.topics)
        source = random.choice(self.sources)
        
        # Random timestamp dalam 24 jam terakhir
        timestamp = datetime.now(timezone.utc) - timedelta(
            seconds=random.randint(0, 86400)
        )
        
        # Generate payload berdasarkan topic
        payload = self._generate_payload(topic)
        
        event = {
            "topic": topic,
            "event_id": event_id,
            "timestamp": timestamp.isoformat(),
            "source": source,
            "payload": payload
        }
        
        return event
    
    def _generate_payload(self, topic: str) -> Dict[str, Any]:
        """
        Generate payload berdasarkan topic type
        """
        if "user" in topic:
            return {
                "user_id": f"user_{random.randint(1000, 9999)}",
                "ip_address": f"192.168.{random.randint(1, 255)}.{random.randint(1, 255)}",
                "user_agent": "Mozilla/5.0",
                "success": random.choice([True, False])
            }
        elif "order" in topic:
            return {
                "order_id": f"order_{random.randint(10000, 99999)}",
                "user_id": f"user_{random.randint(1000, 9999)}",
                "amount": round(random.uniform(10.0, 1000.0), 2),
                "currency": "USD",
                "items_count": random.randint(1, 10)
            }
        elif "payment" in topic:
            return {
                "payment_id": f"pay_{random.randint(10000, 99999)}",
                "order_id": f"order_{random.randint(10000, 99999)}",
                "amount": round(random.uniform(10.0, 1000.0), 2),
                "method": random.choice(["credit_card", "debit_card", "paypal"]),
                "status": random.choice(["success", "failed", "pending"])
            }
        elif "inventory" in topic:
            return {
                "product_id": f"prod_{random.randint(100, 999)}",
                "quantity": random.randint(0, 1000),
                "warehouse": f"WH{random.randint(1, 5)}",
                "action": random.choice(["stock_in", "stock_out", "adjustment"])
            }
        else:
            return {
                "notification_id": f"notif_{random.randint(10000, 99999)}",
                "user_id": f"user_{random.randint(1000, 9999)}",
                "type": random.choice(["email", "sms", "push"]),
                "status": random.choice(["sent", "failed", "queued"])
            }
    
    def should_duplicate(self) -> bool:
        """
        Determine jika event harus di-duplicate berdasarkan duplicate_rate
        """
        return random.random() < self.duplicate_rate
    
    async def send_batch(self, client: httpx.AsyncClient, events: List[Dict[str, Any]]) -> bool:
        """
        Send batch events ke aggregator
        """
        try:
            response = await client.post(
                f"{self.aggregator_url}/publish/batch",
                json={"events": events},
                timeout=30.0
            )
            
            if response.status_code == 200:
                result = response.json()
                logger.info(
                    f"Batch sent successfully: {result['unique_processed']} unique, "
                    f"{result['duplicates_dropped']} duplicates"
                )
                return True
            else:
                logger.error(f"Failed to send batch: {response.status_code} - {response.text}")
                self.stats["errors"] += 1
                return False
                
        except Exception as e:
            logger.error(f"Error sending batch: {e}")
            self.stats["errors"] += 1
            return False
    
    async def publish_events(self):
        """
        Main method untuk publish events dengan duplikasi
        """
        logger.info(f"Starting to publish {self.total_events} events...")
        logger.info(f"Duplicate rate: {self.duplicate_rate * 100}%")
        logger.info(f"Batch size: {self.batch_size}")
        
        self.stats["start_time"] = time.time()
        
        async with httpx.AsyncClient() as client:
            batch = []
            
            # Generate unique events terlebih dahulu
            unique_events_needed = int(self.total_events * (1 - self.duplicate_rate))
            logger.info(f"Generating {unique_events_needed} unique events...")
            
            for i in range(unique_events_needed):
                event = self.generate_event()
                self.event_pool.append(event)
                batch.append(event)
                self.stats["unique_sent"] += 1
                self.stats["total_sent"] += 1
                
                # Send batch jika sudah penuh
                if len(batch) >= self.batch_size:
                    await self.send_batch(client, batch)
                    self.stats["batches_sent"] += 1
                    batch = []
                    
                    # Small delay untuk tidak overwhelm server
                    await asyncio.sleep(0.1)
                
                # Progress log
                if (i + 1) % 1000 == 0:
                    logger.info(f"Generated {i + 1}/{unique_events_needed} unique events")
            
            # Send remaining batch
            if batch:
                await self.send_batch(client, batch)
                self.stats["batches_sent"] += 1
                batch = []
            
            # Generate duplicate events
            duplicates_needed = self.total_events - unique_events_needed
            logger.info(f"Generating {duplicates_needed} duplicate events...")
            
            for i in range(duplicates_needed):
                # Pilih random event dari pool untuk di-duplicate
                if self.event_pool:
                    event = random.choice(self.event_pool).copy()
                    batch.append(event)
                    self.stats["duplicates_sent"] += 1
                    self.stats["total_sent"] += 1
                    
                    # Send batch jika sudah penuh
                    if len(batch) >= self.batch_size:
                        await self.send_batch(client, batch)
                        self.stats["batches_sent"] += 1
                        batch = []
                        await asyncio.sleep(0.1)
                    
                    # Progress log
                    if (i + 1) % 1000 == 0:
                        logger.info(f"Generated {i + 1}/{duplicates_needed} duplicate events")
            
            # Send remaining batch
            if batch:
                await self.send_batch(client, batch)
                self.stats["batches_sent"] += 1
        
        self.stats["end_time"] = time.time()
        self._print_summary()
    
    def _print_summary(self):
        """
        Print summary statistics
        """
        duration = self.stats["end_time"] - self.stats["start_time"]
        throughput = self.stats["total_sent"] / duration if duration > 0 else 0
        
        logger.info("=" * 60)
        logger.info("PUBLISHING SUMMARY")
        logger.info("=" * 60)
        logger.info(f"Total events sent: {self.stats['total_sent']}")
        logger.info(f"Unique events: {self.stats['unique_sent']}")
        logger.info(f"Duplicate events: {self.stats['duplicates_sent']}")
        logger.info(f"Batches sent: {self.stats['batches_sent']}")
        logger.info(f"Errors: {self.stats['errors']}")
        logger.info(f"Duration: {duration:.2f} seconds")
        logger.info(f"Throughput: {throughput:.2f} events/second")
        logger.info(f"Duplicate rate: {(self.stats['duplicates_sent'] / self.stats['total_sent'] * 100):.2f}%")
        logger.info("=" * 60)
    
    async def verify_aggregator_stats(self):
        """
        Verify statistics dari aggregator setelah publishing
        """
        logger.info("Verifying aggregator statistics...")
        
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(
                    f"{self.aggregator_url}/stats",
                    timeout=10.0
                )
                
                if response.status_code == 200:
                    stats = response.json()
                    logger.info("=" * 60)
                    logger.info("AGGREGATOR STATISTICS")
                    logger.info("=" * 60)
                    logger.info(f"Total received: {stats['total_received']}")
                    logger.info(f"Unique processed: {stats['unique_processed']}")
                    logger.info(f"Duplicates dropped: {stats['duplicate_dropped']}")
                    logger.info(f"Topics count: {stats['topics_count']}")
                    logger.info("=" * 60)
                    
                    # Validation
                    if stats['total_received'] == self.stats['total_sent']:
                        logger.info("✓ Total received matches total sent")
                    else:
                        logger.warning(
                            f"✗ Mismatch: sent {self.stats['total_sent']}, "
                            f"received {stats['total_received']}"
                        )
                    
                    if stats['unique_processed'] == self.stats['unique_sent']:
                        logger.info("✓ Unique processed matches unique sent")
                    else:
                        logger.warning(
                            f"✗ Mismatch: sent {self.stats['unique_sent']} unique, "
                            f"processed {stats['unique_processed']}"
                        )
                    
                    if stats['duplicate_dropped'] == self.stats['duplicates_sent']:
                        logger.info("✓ Duplicates dropped matches duplicates sent")
                    else:
                        logger.warning(
                            f"✗ Mismatch: sent {self.stats['duplicates_sent']} duplicates, "
                            f"dropped {stats['duplicate_dropped']}"
                        )
                else:
                    logger.error(f"Failed to get stats: {response.status_code}")
        
        except Exception as e:
            logger.error(f"Error verifying stats: {e}")


async def wait_for_aggregator(url: str, max_retries: int = 30):
    """
    Wait untuk aggregator service ready
    """
    logger.info("Waiting for aggregator service...")
    
    for i in range(max_retries):
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(f"{url}/health", timeout=5.0)
                if response.status_code == 200:
                    logger.info("Aggregator service is ready!")
                    return True
        except Exception as e:
            logger.debug(f"Aggregator not ready (attempt {i+1}/{max_retries}): {e}")
        
        await asyncio.sleep(2)
    
    logger.error("Aggregator service not ready after maximum retries")
    return False


async def main():
    """
    Main entry point
    """
    # Get configuration from environment
    aggregator_url = os.getenv("AGGREGATOR_URL", "http://localhost:8080")
    total_events = int(os.getenv("TOTAL_EVENTS", "20000"))
    duplicate_rate = float(os.getenv("DUPLICATE_RATE", "0.30"))
    batch_size = int(os.getenv("BATCH_SIZE", "100"))
    
    logger.info("Publisher Service Starting...")
    logger.info(f"Aggregator URL: {aggregator_url}")
    logger.info(f"Total events: {total_events}")
    logger.info(f"Duplicate rate: {duplicate_rate}")
    logger.info(f"Batch size: {batch_size}")
    
    # Wait for aggregator
    if not await wait_for_aggregator(aggregator_url):
        logger.error("Cannot connect to aggregator. Exiting...")
        return
    
    # Create publisher dan mulai publish
    publisher = EventPublisher(
        aggregator_url=aggregator_url,
        total_events=total_events,
        duplicate_rate=duplicate_rate,
        batch_size=batch_size
    )
    
    await publisher.publish_events()
    
    # Wait sebentar untuk processing selesai
    await asyncio.sleep(5)
    
    # Verify statistics
    await publisher.verify_aggregator_stats()
    
    logger.info("Publisher service completed!")


if __name__ == "__main__":
    asyncio.run(main())
