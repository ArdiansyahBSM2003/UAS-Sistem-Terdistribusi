"""
FastAPI application - Main API endpoints
"""
import logging
import time
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, Depends, HTTPException, Query
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session
from sqlalchemy import text

from database import get_db, init_db, engine
from schemas import (
    EventPayload, BatchEventsRequest, EventResponse, BatchEventsResponse,
    StatsResponse, EventsListResponse, HealthResponse, EventListItem
)
from service import EventService
from redis_client import RedisClient
from config import get_settings

# Setup logging
settings = get_settings()
logging.basicConfig(
    level=settings.LOG_LEVEL,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Application startup time untuk uptime calculation
START_TIME = time.time()

# Redis client untuk message broker
redis_client = RedisClient()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Lifespan context manager for startup and shutdown events
    """
    # Startup
    logger.info("Starting Aggregator Service...")
    
    # Wait untuk database ready (untuk docker compose)
    max_retries = 30
    retry_count = 0
    
    while retry_count < max_retries:
        try:
            init_db()
            logger.info("Database initialized successfully")
            break
        except Exception as e:
            retry_count += 1
            logger.warning(f"Database not ready (attempt {retry_count}/{max_retries}): {e}")
            time.sleep(2)
    
    if retry_count >= max_retries:
        logger.error("Failed to initialize database after maximum retries")
        raise Exception("Database initialization failed")
    
    # Initialize Redis connection
    try:
        await redis_client.connect()
        logger.info("Redis connected successfully")
    except Exception as e:
        logger.error(f"Failed to connect to Redis: {e}")
        # Continue without Redis - optional dependency

    yield

    # Shutdown
    logger.info("Shutting down Aggregator Service...")
    
    # Close Redis connection
    await redis_client.disconnect()
    
    # Dispose database engine
    engine.dispose()
    logger.info("Resources cleaned up successfully")


# Create FastAPI app
app = FastAPI(
    title=settings.APP_NAME,
    description="Pub-Sub Log Aggregator dengan Idempotent Consumer dan Deduplication",
    version=settings.APP_VERSION,
    lifespan=lifespan
)



@app.get("/", tags=["General"])
async def root():
    """
    Root endpoint
    """
    return {
        "service": "Distributed Log Aggregator",
        "version": "1.0.0",
        "status": "running",
        "uptime_seconds": time.time() - START_TIME
    }


@app.get("/health", response_model=HealthResponse, tags=["General"])
async def health_check(db: Session = Depends(get_db)):
    """
    Health check endpoint untuk container orchestration
    Memeriksa status database dan Redis
    """
    uptime = time.time() - START_TIME
    
    # Check database
    try:
        db.execute(text("SELECT 1"))
        db_status = "healthy"
    except Exception as e:
        logger.error(f"Database health check failed: {e}")
        db_status = "unhealthy"
    
    # Check Redis
    try:
        redis_status = "healthy" if await redis_client.ping() else "unhealthy"
    except Exception:
        redis_status = "disconnected"
    
    overall_status = "healthy" if db_status == "healthy" else "degraded"
    
    return HealthResponse(
        status=overall_status,
        database=db_status,
        redis=redis_status,
        uptime_seconds=uptime
    )


@app.post("/publish", response_model=EventResponse, tags=["Events"])
async def publish_event(
    event: EventPayload,
    db: Session = Depends(get_db)
):
    """
    Publish single event
    
    Endpoint ini menerapkan idempotent consumer pattern:
    - Event dengan (topic, event_id) yang sama hanya diproses sekali
    - Menggunakan database constraint untuk deduplication
    - Response menunjukkan apakah event adalah duplicate atau tidak
    """
    try:
        is_duplicate, message = EventService.process_single_event(db, event)
        
        # Publish ke Redis untuk consumers lain (optional)
        if not is_duplicate:
            try:
                await redis_client.publish(event.topic, event.dict())
            except Exception as e:
                logger.warning(f"Failed to publish to Redis: {e}")
        
        return EventResponse(
            success=True,
            message=message,
            event_id=event.event_id,
            duplicate=is_duplicate
        )
        
    except Exception as e:
        logger.error(f"Failed to publish event: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/publish/batch", response_model=BatchEventsResponse, tags=["Events"])
async def publish_batch_events(
    batch: BatchEventsRequest,
    db: Session = Depends(get_db)
):
    """
    Publish batch events
    
    Memproses multiple events dalam satu request
    Best-effort processing: skip duplicates, continue dengan events lainnya
    """
    try:
        results = EventService.process_batch_events(db, batch.events)
        
        return BatchEventsResponse(
            success=True,
            total_received=results["total_received"],
            unique_processed=results["unique_processed"],
            duplicates_dropped=results["duplicates_dropped"],
            message=f"Processed {results['unique_processed']} unique events, dropped {results['duplicates_dropped']} duplicates"
        )
        
    except Exception as e:
        logger.error(f"Failed to publish batch events: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/events", response_model=EventsListResponse, tags=["Events"])
async def get_events(
    topic: Optional[str] = Query(None, description="Filter by topic"),
    page: int = Query(1, ge=1, description="Page number"),
    page_size: int = Query(100, ge=1, le=1000, description="Items per page"),
    db: Session = Depends(get_db)
):
    """
    Retrieve processed events dengan pagination
    
    Query parameters:
    - topic: Filter by specific topic (optional)
    - page: Page number (default: 1)
    - page_size: Items per page (default: 100, max: 1000)
    """
    try:
        offset = (page - 1) * page_size
        events, total = EventService.get_events(db, topic, page_size, offset)
        
        return EventsListResponse(
            total=total,
            page=page,
            page_size=page_size,
            events=[EventListItem.from_orm(e) for e in events]
        )
        
    except Exception as e:
        logger.error(f"Failed to get events: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/stats", response_model=StatsResponse, tags=["Statistics"])
async def get_statistics(db: Session = Depends(get_db)):
    """
    Get system statistics
    
    Returns:
    - total_received: Total events yang diterima (termasuk duplicates)
    - unique_processed: Events unik yang diproses
    - duplicate_dropped: Events duplicate yang ditolak
    - topics_count: Jumlah unique topics
    - uptime_seconds: Waktu aplikasi berjalan
    """
    try:
        stats = EventService.get_stats(db)
        uptime = time.time() - START_TIME
        
        return StatsResponse(
            total_received=stats["total_received"],
            unique_processed=stats["unique_processed"],
            duplicate_dropped=stats["duplicate_dropped"],
            topics_count=stats["topics_count"],
            uptime_seconds=uptime,
            last_updated=stats["last_updated"]
        )
        
    except Exception as e:
        logger.error(f"Failed to get statistics: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/topics", tags=["Statistics"])
async def get_topics(db: Session = Depends(get_db)):
    """
    Get list of all unique topics
    """
    try:
        from sqlalchemy import distinct
        from models import ProcessedEvent
        
        topics = db.query(distinct(ProcessedEvent.topic)).all()
        topic_list = [t[0] for t in topics]
        
        return {
            "total": len(topic_list),
            "topics": topic_list
        }
        
    except Exception as e:
        logger.error(f"Failed to get topics: {e}")
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    import uvicorn
    
    logger.info(f"Starting server on port 8080 with {settings.WORKERS} workers")
    
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8080,
        workers=settings.WORKERS,
        log_level=settings.LOG_LEVEL.lower()
    )
