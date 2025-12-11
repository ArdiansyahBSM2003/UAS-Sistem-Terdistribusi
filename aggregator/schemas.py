"""
Pydantic schemas untuk validasi request/response
"""
from pydantic import BaseModel, Field, field_validator, ConfigDict
from datetime import datetime
from typing import Dict, Any, Optional, List
import re


class EventPayload(BaseModel):
    """
    Schema untuk event yang diterima
    Validasi ketat untuk memastikan data integrity
    """
    topic: str = Field(..., min_length=1, max_length=255, description="Topic/kategori event")
    event_id: str = Field(..., min_length=1, max_length=255, description="Unique identifier untuk event")
    timestamp: datetime = Field(..., description="Waktu event terjadi (ISO 8601)")
    source: str = Field(..., min_length=1, max_length=255, description="Sumber/origin event")
    payload: Dict[str, Any] = Field(..., description="Data payload event")
    
    @field_validator('topic')
    @classmethod
    def validate_topic(cls, v):
        """Validasi format topic - hanya alphanumeric, dash, underscore, dot"""
        if not re.match(r'^[a-zA-Z0-9._-]+$', v):
            raise ValueError('Topic hanya boleh mengandung alphanumeric, dash, underscore, atau dot')
        return v
    
    @field_validator('event_id')
    @classmethod
    def validate_event_id(cls, v):
        """Validasi event_id tidak kosong setelah strip"""
        if not v.strip():
            raise ValueError('event_id tidak boleh kosong')
        return v.strip()
    
    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "topic": "user.login",
                "event_id": "evt-123e4567-e89b-12d3-a456-426614174000",
                "timestamp": "2025-12-09T10:30:00Z",
                "source": "auth-service",
                "payload": {
                    "user_id": "user123",
                    "ip_address": "192.168.1.1",
                    "success": True
                }
            }
        }
    )


class BatchEventsRequest(BaseModel):
    """
    Schema untuk batch publishing
    """
    events: List[EventPayload] = Field(..., min_items=1, max_items=1000)
    
    class Config:
        json_schema_extra = {
            "example": {
                "events": [
                    {
                        "topic": "user.login",
                        "event_id": "evt-001",
                        "timestamp": "2025-12-09T10:30:00Z",
                        "source": "auth-service",
                        "payload": {"user_id": "user123"}
                    }
                ]
            }
        }


class EventResponse(BaseModel):
    """
    Response untuk single event
    """
    success: bool
    message: str
    event_id: str
    duplicate: bool = False
    

class BatchEventsResponse(BaseModel):
    """
    Response untuk batch events
    """
    success: bool
    total_received: int
    unique_processed: int
    duplicates_dropped: int
    message: str


class StatsResponse(BaseModel):
    """
    Response untuk system statistics
    """
    total_received: int
    unique_processed: int
    duplicate_dropped: int
    topics_count: int
    uptime_seconds: float
    last_updated: datetime


class EventListItem(BaseModel):
    """
    Item dalam list events
    """
    id: int
    topic: str
    event_id: str
    timestamp: datetime
    source: str
    payload: Dict[str, Any]
    processed_at: datetime
    
    class Config:
        from_attributes = True


class EventsListResponse(BaseModel):
    """
    Response untuk list events dengan pagination
    """
    total: int
    page: int
    page_size: int
    events: List[EventListItem]


class HealthResponse(BaseModel):
    """
    Response untuk health check
    """
    status: str
    database: str
    redis: str
    uptime_seconds: float
