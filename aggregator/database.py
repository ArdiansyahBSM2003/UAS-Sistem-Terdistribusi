"""
Database configuration dan connection management
"""
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.pool import QueuePool
from contextlib import contextmanager
import logging

from models import Base
from config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()

# Create engine dengan connection pooling
# Menggunakan QueuePool untuk concurrent connections
engine = create_engine(
    settings.DATABASE_URL,
    poolclass=QueuePool,
    pool_size=10,  # Jumlah koneksi persistent
    max_overflow=20,  # Jumlah koneksi tambahan saat peak load
    pool_pre_ping=True,  # Verify connections sebelum digunakan
    echo=settings.DEBUG,  # Set True untuk debug SQL queries
    isolation_level="READ COMMITTED",  # Isolation level default
)

# Session factory
SessionLocal = sessionmaker(
    autocommit=False,
    autoflush=False,
    bind=engine
)


def init_db():
    """
    Initialize database: create tables dan setup initial data
    """
    try:
        # Create all tables
        Base.metadata.create_all(bind=engine)
        logger.info("Database tables created successfully")
        
        # Initialize system stats jika belum ada
        with get_db_session() as db:
            from models import SystemStats
            stats = db.query(SystemStats).filter(SystemStats.id == 1).first()
            if not stats:
                stats = SystemStats(
                    id=1,
                    total_received=0,
                    unique_processed=0,
                    duplicate_dropped=0
                )
                db.add(stats)
                db.commit()
                logger.info("System stats initialized")
    except Exception as e:
        logger.error(f"Failed to initialize database: {e}")
        raise


@contextmanager
def get_db_session() -> Session:
    """
    Context manager untuk database session
    Memastikan session di-close setelah digunakan
    """
    session = SessionLocal()
    try:
        yield session
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def get_db():
    """
    Dependency untuk FastAPI
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# Event listeners untuk logging (optional, untuk debugging)
@event.listens_for(engine, "connect")
def receive_connect(dbapi_conn, connection_record):
    logger.debug("Database connection established")


@event.listens_for(engine, "close")
def receive_close(dbapi_conn, connection_record):
    logger.debug("Database connection closed")
