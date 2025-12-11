"""
Redis client untuk message broker
"""
import json
import logging
from typing import Optional, Dict, Any
import redis.asyncio as aioredis
from config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()


class RedisClient:
    """
    Async Redis client untuk pub/sub messaging
    """
    
    def __init__(self):
        self.redis_url = settings.REDIS_URL
        self.client: Optional[aioredis.Redis] = None
        self.pubsub = None
    
    async def connect(self):
        """
        Establish Redis connection
        """
        try:
            self.client = await aioredis.from_url(
                self.redis_url,
                encoding="utf-8",
                decode_responses=True
            )
            await self.client.ping()
            logger.info("Redis client connected successfully")
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise
    
    async def disconnect(self):
        """
        Close Redis connection
        """
        if self.client:
            await self.client.close()
            logger.info("Redis client disconnected")
    
    async def ping(self) -> bool:
        """
        Check Redis connection
        """
        try:
            if self.client:
                return await self.client.ping()
            return False
        except Exception:
            return False
    
    async def publish(self, channel: str, message: Dict[str, Any]):
        """
        Publish message to Redis channel
        """
        try:
            if self.client:
                await self.client.publish(channel, json.dumps(message))
                logger.debug(f"Published message to channel {channel}")
        except Exception as e:
            logger.error(f"Failed to publish to Redis: {e}")
            raise
    
    async def subscribe(self, *channels: str):
        """
        Subscribe to Redis channels
        """
        try:
            if self.client:
                self.pubsub = self.client.pubsub()
                await self.pubsub.subscribe(*channels)
                logger.info(f"Subscribed to channels: {channels}")
        except Exception as e:
            logger.error(f"Failed to subscribe to Redis: {e}")
            raise
    
    async def get_message(self):
        """
        Get message from subscribed channels
        """
        try:
            if self.pubsub:
                return await self.pubsub.get_message(ignore_subscribe_messages=True)
            return None
        except Exception as e:
            logger.error(f"Failed to get message from Redis: {e}")
            return None
    
    async def set(self, key: str, value: str, expire: Optional[int] = None):
        """
        Set key-value in Redis
        """
        try:
            if self.client:
                await self.client.set(key, value, ex=expire)
        except Exception as e:
            logger.error(f"Failed to set key in Redis: {e}")
            raise
    
    async def get(self, key: str) -> Optional[str]:
        """
        Get value from Redis
        """
        try:
            if self.client:
                return await self.client.get(key)
            return None
        except Exception as e:
            logger.error(f"Failed to get key from Redis: {e}")
            return None
