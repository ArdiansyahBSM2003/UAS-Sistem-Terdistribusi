"""
Service layer untuk business logic
Menangani idempotency, deduplication, dan transaksi
"""
import logging
from datetime import datetime, timezone
from typing import List, Tuple, Optional
from sqlalchemy.orm import Session
from sqlalchemy.exc import IntegrityError
from sqlalchemy import func, text

from models import ProcessedEvent, DuplicateLog, SystemStats, OutboxEvent
from schemas import EventPayload

logger = logging.getLogger(__name__)


class EventService:
    """
    Service untuk menangani event processing dengan idempotency dan deduplication
    """
    
    @staticmethod
    def process_single_event(db: Session, event: EventPayload) -> Tuple[bool, str]:
        """
        Process single event dengan idempotency guarantee
        
        Menggunakan transaksi database untuk memastikan atomicity:
        1. Insert ke processed_events (akan gagal jika duplikat karena unique constraint)
        2. Update system stats
        3. Log duplikat jika terjadi
        
        Returns:
            Tuple[bool, str]: (is_duplicate, message)
        """
        try:
            # BEGIN TRANSACTION (implicit dengan db session)
            
            # Coba insert event baru
            new_event = ProcessedEvent(
                topic=event.topic,
                event_id=event.event_id,
                timestamp=event.timestamp,
                source=event.source,
                payload=event.payload
            )
            
            db.add(new_event)
            
            # Update stats - menggunakan SQL UPDATE untuk atomic increment
            # Ini mencegah lost update anomaly
            db.execute(
                text("""
                    UPDATE system_stats 
                    SET total_received = total_received + 1,
                        unique_processed = unique_processed + 1,
                        last_updated = :now
                    WHERE id = 1
                """),
                {"now": datetime.now(timezone.utc)}
            )
            
            # COMMIT TRANSACTION
            db.commit()
            
            logger.info(f"Event processed successfully: {event.topic}/{event.event_id}")
            return False, "Event processed successfully"
            
        except IntegrityError as e:
            # Rollback otomatis oleh SQLAlchemy
            db.rollback()
            
            # Duplicate detected - unique constraint violation
            logger.warning(f"Duplicate event detected: {event.topic}/{event.event_id}")
            
            # Log duplicate dalam transaksi terpisah
            try:
                duplicate_log = DuplicateLog(
                    topic=event.topic,
                    event_id=event.event_id,
                    source=event.source
                )
                db.add(duplicate_log)
                
                # Update duplicate counter
                db.execute(
                    text("""
                        UPDATE system_stats 
                        SET total_received = total_received + 1,
                            duplicate_dropped = duplicate_dropped + 1,
                            last_updated = :now
                        WHERE id = 1
                    """),
                    {"now": datetime.now(timezone.utc)}
                )
                
                db.commit()
            except Exception as log_error:
                logger.error(f"Failed to log duplicate: {log_error}")
                db.rollback()
            
            return True, "Duplicate event - already processed"
        
        except Exception as e:
            db.rollback()
            logger.error(f"Failed to process event: {e}")
            raise
    
    @staticmethod
    def process_batch_events(db: Session, events: List[EventPayload]) -> dict:
        """
        Process batch events dengan atomic transaction
        
        Dua strategi:
        1. All-or-nothing: Semua event berhasil atau semua rollback
        2. Best-effort: Process sebanyak mungkin, skip duplicates
        
        Implementasi menggunakan strategi #2 (best-effort) karena lebih praktis
        untuk log aggregation use case
        """
        results = {
            "total_received": len(events),
            "unique_processed": 0,
            "duplicates_dropped": 0,
            "errors": []
        }
        
        for event in events:
            try:
                is_duplicate, message = EventService.process_single_event(db, event)
                
                if not is_duplicate:
                    results["unique_processed"] += 1
                else:
                    results["duplicates_dropped"] += 1
                    
            except Exception as e:
                logger.error(f"Failed to process event {event.event_id}: {e}")
                results["errors"].append({
                    "event_id": event.event_id,
                    "error": str(e)
                })
        
        return results
    
    @staticmethod
    def get_events(
        db: Session,
        topic: Optional[str] = None,
        limit: int = 100,
        offset: int = 0
    ) -> Tuple[List[ProcessedEvent], int]:
        """
        Retrieve processed events dengan pagination
        """
        query = db.query(ProcessedEvent)
        
        if topic:
            query = query.filter(ProcessedEvent.topic == topic)
        
        total = query.count()
        
        events = query.order_by(
            ProcessedEvent.processed_at.desc()
        ).limit(limit).offset(offset).all()
        
        return events, total
    
    @staticmethod
    def get_stats(db: Session) -> dict:
        """
        Get system statistics
        """
        stats = db.query(SystemStats).filter(SystemStats.id == 1).first()
        
        if not stats:
            return {
                "total_received": 0,
                "unique_processed": 0,
                "duplicate_dropped": 0,
                "last_updated": datetime.utcnow()
            }
        
        # Get topics count
        topics_count = db.query(func.count(func.distinct(ProcessedEvent.topic))).scalar()
        
        return {
            "total_received": stats.total_received,
            "unique_processed": stats.unique_processed,
            "duplicate_dropped": stats.duplicate_dropped,
            "topics_count": topics_count or 0,
            "last_updated": stats.last_updated
        }
    
    @staticmethod
    def test_concurrent_insert(db: Session, event: EventPayload, worker_id: int) -> bool:
        """
        Method untuk testing konkurensi
        Mensimulasikan multiple workers yang mencoba process event yang sama
        
        Returns True jika berhasil insert (bukan duplicate)
        """
        try:
            logger.info(f"Worker {worker_id} attempting to process {event.event_id}")
            
            new_event = ProcessedEvent(
                topic=event.topic,
                event_id=event.event_id,
                timestamp=event.timestamp,
                source=event.source,
                payload=event.payload
            )
            
            db.add(new_event)
            db.commit()
            
            logger.info(f"Worker {worker_id} successfully processed {event.event_id}")
            return True
            
        except IntegrityError:
            db.rollback()
            logger.info(f"Worker {worker_id} detected duplicate for {event.event_id}")
            return False
        except Exception as e:
            db.rollback()
            logger.error(f"Worker {worker_id} failed: {e}")
            raise
