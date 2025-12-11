"""
Database models untuk Aggregator Service
Menerapkan constraint unik untuk deduplication dan tabel audit untuk traceability
"""
from sqlalchemy import Column, String, DateTime, Integer, Text, Index, UniqueConstraint, JSON
from sqlalchemy.orm import declarative_base
from sqlalchemy.sql import func
from datetime import datetime

Base = declarative_base()


class ProcessedEvent(Base):
    """
    Tabel untuk menyimpan event yang telah diproses
    Constraint unik (topic, event_id) mencegah duplikasi pada level database
    Ini adalah implementasi idempotent consumer pattern
    """
    __tablename__ = "processed_events"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    topic = Column(String(255), nullable=False, index=True)
    event_id = Column(String(255), nullable=False, index=True)
    timestamp = Column(DateTime, nullable=False)
    source = Column(String(255), nullable=False)
    payload = Column(JSON, nullable=False)
    
    # Timestamp untuk audit trail
    processed_at = Column(DateTime, server_default=func.now(), nullable=False)
    
    # Unique constraint untuk deduplication - mencegah insert duplikat
    __table_args__ = (
        UniqueConstraint('topic', 'event_id', name='uq_topic_event_id'),
        Index('idx_topic_timestamp', 'topic', 'timestamp'),
        Index('idx_processed_at', 'processed_at'),
    )


class DuplicateLog(Base):
    """
    Tabel untuk mencatat event duplikat yang ditolak
    Berguna untuk audit dan analisis
    """
    __tablename__ = "duplicate_logs"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    topic = Column(String(255), nullable=False, index=True)
    event_id = Column(String(255), nullable=False, index=True)
    detected_at = Column(DateTime, server_default=func.now(), nullable=False)
    source = Column(String(255), nullable=False)
    
    __table_args__ = (
        Index('idx_detected_at', 'detected_at'),
    )


class SystemStats(Base):
    """
    Tabel untuk menyimpan statistik sistem
    Update dilakukan secara transaksional untuk menghindari race condition
    """
    __tablename__ = "system_stats"
    
    id = Column(Integer, primary_key=True, default=1)
    total_received = Column(Integer, default=0, nullable=False)
    unique_processed = Column(Integer, default=0, nullable=False)
    duplicate_dropped = Column(Integer, default=0, nullable=False)
    last_updated = Column(DateTime, server_default=func.now(), onupdate=func.now(), nullable=False)
    
    __table_args__ = (
        # Hanya ada 1 row untuk stats global
        # Implementasi menggunakan upsert pattern
    )


class OutboxEvent(Base):
    """
    Tabel outbox pattern untuk reliable message publishing
    Event disimpan atomically dengan processing, kemudian di-publish secara async
    """
    __tablename__ = "outbox_events"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    event_id = Column(String(255), nullable=False, unique=True)
    topic = Column(String(255), nullable=False)
    payload = Column(JSON, nullable=False)
    status = Column(String(50), default='pending', nullable=False)  # pending, published, failed
    created_at = Column(DateTime, server_default=func.now(), nullable=False)
    published_at = Column(DateTime, nullable=True)
    retry_count = Column(Integer, default=0, nullable=False)
    
    __table_args__ = (
        Index('idx_status_created', 'status', 'created_at'),
    )
