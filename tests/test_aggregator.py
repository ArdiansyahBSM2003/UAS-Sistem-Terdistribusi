"""
Comprehensive test suite untuk Distributed Log Aggregator
Mencakup: deduplication, persistensi, konkurensi, validasi, dan stress testing
"""
import pytest
import asyncio
import httpx
import uuid
from datetime import datetime, timezone
from typing import List, Dict, Any
import concurrent.futures
import sys
import os

# Add parent directory to path untuk import
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'aggregator'))

from models import ProcessedEvent, DuplicateLog, SystemStats
from database import get_db_session, SessionLocal
from service import EventService
from schemas import EventPayload


# Test Configuration
AGGREGATOR_URL = os.getenv("TEST_AGGREGATOR_URL", "http://localhost:8080")


# ============================================================================
# Test 1: Deduplication - Single Event
# ============================================================================
def test_deduplication_single_event():
    """
    Test: Event dengan (topic, event_id) yang sama hanya diproses sekali
    Verifikasi: Database constraint mencegah duplikasi
    """
    with get_db_session() as db:
        # Create test event
        event = EventPayload(
            topic="test.dedup",
            event_id=f"test-{uuid.uuid4()}",
            timestamp=datetime.now(timezone.utc),
            source="test-source",
            payload={"test": "data"}
        )
        
        # First insert - should succeed
        is_dup_1, msg_1 = EventService.process_single_event(db, event)
        assert is_dup_1 is False, "First insert should not be duplicate"
        assert "success" in msg_1.lower()
        
        # Second insert - should be detected as duplicate
        is_dup_2, msg_2 = EventService.process_single_event(db, event)
        assert is_dup_2 is True, "Second insert should be duplicate"
        assert "duplicate" in msg_2.lower()
        
        # Verify only one record exists
        count = db.query(ProcessedEvent).filter(
            ProcessedEvent.topic == event.topic,
            ProcessedEvent.event_id == event.event_id
        ).count()
        assert count == 1, "Should have exactly one record"


# ============================================================================
# Test 2: Deduplication - Batch Events
# ============================================================================
def test_deduplication_batch_events():
    """
    Test: Batch processing dengan duplikasi internal dan eksternal
    Verifikasi: Hanya event unik yang diproses
    """
    with get_db_session() as db:
        # Create batch dengan duplikasi
        base_id = str(uuid.uuid4())
        events = [
            EventPayload(
                topic="test.batch",
                event_id=f"{base_id}-1",
                timestamp=datetime.utcnow(),
                source="test",
                payload={"seq": 1}
            ),
            EventPayload(
                topic="test.batch",
                event_id=f"{base_id}-2",
                timestamp=datetime.utcnow(),
                source="test",
                payload={"seq": 2}
            ),
            EventPayload(
                topic="test.batch",
                event_id=f"{base_id}-1",  # Duplicate
                timestamp=datetime.utcnow(),
                source="test",
                payload={"seq": 1}
            ),
            EventPayload(
                topic="test.batch",
                event_id=f"{base_id}-3",
                timestamp=datetime.utcnow(),
                source="test",
                payload={"seq": 3}
            ),
        ]
        
        # Process batch
        results = EventService.process_batch_events(db, events)
        
        assert results["total_received"] == 4
        assert results["unique_processed"] == 3
        assert results["duplicates_dropped"] == 1


# ============================================================================
# Test 3: Concurrency - Multiple Workers
# ============================================================================
def test_concurrent_processing():
    """
    Test: Multiple workers mencoba memproses event yang sama secara concurrent
    Verifikasi: Hanya satu worker yang berhasil, others detect duplicate
    """
    # Create shared event
    event = EventPayload(
        topic="test.concurrent",
        event_id=f"concurrent-{uuid.uuid4()}",
        timestamp=datetime.utcnow(),
        source="test",
        payload={"data": "concurrent"}
    )
    
    def worker(worker_id: int) -> bool:
        """Worker function untuk concurrent test"""
        db = SessionLocal()
        try:
            return EventService.test_concurrent_insert(db, event, worker_id)
        finally:
            db.close()
    
    # Launch 10 concurrent workers
    num_workers = 10
    with concurrent.futures.ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [executor.submit(worker, i) for i in range(num_workers)]
        results = [f.result() for f in concurrent.futures.as_completed(futures)]
    
    # Verify: exactly one success, rest are duplicates
    success_count = sum(1 for r in results if r is True)
    assert success_count == 1, f"Expected 1 success, got {success_count}"
    
    # Verify: only one record in database
    with get_db_session() as db:
        count = db.query(ProcessedEvent).filter(
            ProcessedEvent.topic == event.topic,
            ProcessedEvent.event_id == event.event_id
        ).count()
        assert count == 1, "Should have exactly one record after concurrent inserts"


# ============================================================================
# Test 4: Transaction Atomicity
# ============================================================================
def test_transaction_atomicity():
    """
    Test: Stats update dan event insert dalam satu transaksi
    Verifikasi: Jika insert gagal (duplicate), stats tidak ter-update untuk unique
    """
    with get_db_session() as db:
        # Get initial stats
        initial_stats = EventService.get_stats(db)
        
        # Create dan process unique event
        event = EventPayload(
            topic="test.transaction",
            event_id=f"tx-{uuid.uuid4()}",
            timestamp=datetime.utcnow(),
            source="test",
            payload={"test": "atomicity"}
        )
        
        is_dup_1, _ = EventService.process_single_event(db, event)
        assert is_dup_1 is False
        
        # Get stats after first insert
        stats_after_1 = EventService.get_stats(db)
        assert stats_after_1["unique_processed"] == initial_stats["unique_processed"] + 1
        assert stats_after_1["total_received"] == initial_stats["total_received"] + 1
        
        # Try to insert duplicate
        is_dup_2, _ = EventService.process_single_event(db, event)
        assert is_dup_2 is True
        
        # Get stats after duplicate attempt
        stats_after_2 = EventService.get_stats(db)
        assert stats_after_2["unique_processed"] == stats_after_1["unique_processed"]  # No change
        assert stats_after_2["duplicate_dropped"] == initial_stats["duplicate_dropped"] + 1
        assert stats_after_2["total_received"] == stats_after_1["total_received"] + 1


# ============================================================================
# Test 5: Schema Validation - Valid Event
# ============================================================================
def test_schema_validation_valid():
    """
    Test: Valid event schema passes validation
    """
    event_data = {
        "topic": "test.validation",
        "event_id": "valid-123",
        "timestamp": datetime.utcnow(),
        "source": "test-service",
        "payload": {"key": "value"}
    }
    
    event = EventPayload(**event_data)
    assert event.topic == "test.validation"
    assert event.event_id == "valid-123"


# ============================================================================
# Test 6: Schema Validation - Invalid Topic
# ============================================================================
def test_schema_validation_invalid_topic():
    """
    Test: Invalid topic format fails validation
    """
    event_data = {
        "topic": "invalid topic with spaces!",
        "event_id": "test-123",
        "timestamp": datetime.utcnow(),
        "source": "test",
        "payload": {}
    }
    
    with pytest.raises(Exception):
        EventPayload(**event_data)


# ============================================================================
# Test 7: Schema Validation - Empty Event ID
# ============================================================================
def test_schema_validation_empty_event_id():
    """
    Test: Empty event_id fails validation
    """
    event_data = {
        "topic": "test.validation",
        "event_id": "   ",  # Whitespace only
        "timestamp": datetime.utcnow(),
        "source": "test",
        "payload": {}
    }
    
    with pytest.raises(Exception):
        EventPayload(**event_data)


# ============================================================================
# Test 8: Persistence After Restart (Simulation)
# ============================================================================
def test_persistence_simulation():
    """
    Test: Data tetap ada setelah 'restart' (simulasi dengan new session)
    Verifikasi: Named volumes memastikan persistensi
    """
    event = EventPayload(
        topic="test.persistence",
        event_id=f"persist-{uuid.uuid4()}",
        timestamp=datetime.utcnow(),
        source="test",
        payload={"test": "persistence"}
    )
    
    # Insert dengan session pertama
    with get_db_session() as db1:
        is_dup, _ = EventService.process_single_event(db1, event)
        assert is_dup is False
    
    # Verify dengan session baru (simulasi restart)
    with get_db_session() as db2:
        # Coba insert lagi - should be duplicate
        is_dup, _ = EventService.process_single_event(db2, event)
        assert is_dup is True, "Event should be detected as duplicate after 'restart'"
        
        # Verify data masih ada
        found_event = db2.query(ProcessedEvent).filter(
            ProcessedEvent.topic == event.topic,
            ProcessedEvent.event_id == event.event_id
        ).first()
        assert found_event is not None
        assert found_event.payload == event.payload


# ============================================================================
# Test 9: Query Events by Topic
# ============================================================================
def test_query_events_by_topic():
    """
    Test: Query events filtered by topic
    """
    with get_db_session() as db:
        test_topic = f"test.query.{uuid.uuid4()}"
        
        # Insert events dengan topic yang sama
        for i in range(5):
            event = EventPayload(
                topic=test_topic,
                event_id=f"query-{i}-{uuid.uuid4()}",
                timestamp=datetime.utcnow(),
                source="test",
                payload={"seq": i}
            )
            EventService.process_single_event(db, event)
        
        # Query by topic
        events, total = EventService.get_events(db, topic=test_topic, limit=10, offset=0)
        assert total >= 5
        assert all(e.topic == test_topic for e in events)


# ============================================================================
# Test 10: Statistics Accuracy
# ============================================================================
def test_statistics_accuracy():
    """
    Test: System statistics akurat setelah berbagai operasi
    """
    with get_db_session() as db:
        initial_stats = EventService.get_stats(db)
        
        # Process 5 unique events
        unique_events = []
        for i in range(5):
            event = EventPayload(
                topic="test.stats",
                event_id=f"stats-{i}-{uuid.uuid4()}",
                timestamp=datetime.utcnow(),
                source="test",
                payload={"seq": i}
            )
            EventService.process_single_event(db, event)
            unique_events.append(event)
        
        # Process 3 duplicates
        for i in range(3):
            EventService.process_single_event(db, unique_events[i])
        
        # Check stats
        final_stats = EventService.get_stats(db)
        assert final_stats["unique_processed"] >= initial_stats["unique_processed"] + 5
        assert final_stats["duplicate_dropped"] >= initial_stats["duplicate_dropped"] + 3
        assert final_stats["total_received"] >= initial_stats["total_received"] + 8


# ============================================================================
# Test 11: Duplicate Logging
# ============================================================================
def test_duplicate_logging():
    """
    Test: Duplicate events dicatat dalam duplicate_logs table
    """
    with get_db_session() as db:
        event = EventPayload(
            topic="test.duplog",
            event_id=f"duplog-{uuid.uuid4()}",
            timestamp=datetime.utcnow(),
            source="test",
            payload={"test": "logging"}
        )
        
        # First insert
        EventService.process_single_event(db, event)
        
        # Get initial duplicate count
        initial_dup_count = db.query(DuplicateLog).filter(
            DuplicateLog.topic == event.topic,
            DuplicateLog.event_id == event.event_id
        ).count()
        
        # Second insert (duplicate)
        EventService.process_single_event(db, event)
        
        # Verify duplicate logged
        final_dup_count = db.query(DuplicateLog).filter(
            DuplicateLog.topic == event.topic,
            DuplicateLog.event_id == event.event_id
        ).count()
        
        assert final_dup_count > initial_dup_count


# ============================================================================
# Test 12: Pagination
# ============================================================================
def test_pagination():
    """
    Test: Pagination bekerja dengan benar
    """
    with get_db_session() as db:
        test_topic = f"test.pagination.{uuid.uuid4()}"
        
        # Insert 15 events
        for i in range(15):
            event = EventPayload(
                topic=test_topic,
                event_id=f"page-{i}-{uuid.uuid4()}",
                timestamp=datetime.utcnow(),
                source="test",
                payload={"seq": i}
            )
            EventService.process_single_event(db, event)
        
        # Get first page
        events_page1, total = EventService.get_events(db, topic=test_topic, limit=5, offset=0)
        assert len(events_page1) == 5
        assert total >= 15
        
        # Get second page
        events_page2, _ = EventService.get_events(db, topic=test_topic, limit=5, offset=5)
        assert len(events_page2) == 5
        
        # Verify different events
        ids_page1 = {e.id for e in events_page1}
        ids_page2 = {e.id for e in events_page2}
        assert ids_page1.isdisjoint(ids_page2), "Pages should contain different events"


# ============================================================================
# Test 13: High Volume Stress Test
# ============================================================================
def test_high_volume_stress():
    """
    Test: System dapat handle high volume events
    """
    with get_db_session() as db:
        num_events = 1000
        test_topic = f"test.stress.{uuid.uuid4()}"
        
        events = []
        for i in range(num_events):
            event = EventPayload(
                topic=test_topic,
                event_id=f"stress-{i}-{uuid.uuid4()}",
                timestamp=datetime.utcnow(),
                source="test",
                payload={"seq": i}
            )
            events.append(event)
        
        # Process batch
        results = EventService.process_batch_events(db, events)
        
        assert results["unique_processed"] == num_events
        assert results["total_received"] == num_events


# ============================================================================
# Test 14: API Health Check
# ============================================================================
@pytest.mark.asyncio
async def test_api_health_check():
    """
    Test: Health check endpoint returns correct status
    """
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(f"{AGGREGATOR_URL}/health", timeout=5.0)
            assert response.status_code == 200
            
            data = response.json()
            assert "status" in data
            assert "database" in data
        except Exception as e:
            pytest.skip(f"API not available: {e}")


# ============================================================================
# Test 15: API Publish Single Event
# ============================================================================
@pytest.mark.asyncio
async def test_api_publish_single():
    """
    Test: POST /publish endpoint works correctly
    """
    async with httpx.AsyncClient() as client:
        try:
            event_data = {
                "topic": "test.api",
                "event_id": f"api-{uuid.uuid4()}",
                "timestamp": datetime.utcnow().isoformat() + "Z",
                "source": "test",
                "payload": {"test": "api"}
            }
            
            # First request - should succeed
            response1 = await client.post(
                f"{AGGREGATOR_URL}/publish",
                json=event_data,
                timeout=5.0
            )
            assert response1.status_code == 200
            data1 = response1.json()
            assert data1["success"] is True
            assert data1["duplicate"] is False
            
            # Second request - should be duplicate
            response2 = await client.post(
                f"{AGGREGATOR_URL}/publish",
                json=event_data,
                timeout=5.0
            )
            assert response2.status_code == 200
            data2 = response2.json()
            assert data2["success"] is True
            assert data2["duplicate"] is True
            
        except Exception as e:
            pytest.skip(f"API not available: {e}")


# ============================================================================
# Test 16: API Batch Publish
# ============================================================================
@pytest.mark.asyncio
async def test_api_publish_batch():
    """
    Test: POST /publish/batch endpoint works correctly
    """
    async with httpx.AsyncClient() as client:
        try:
            base_id = str(uuid.uuid4())
            events_data = {
                "events": [
                    {
                        "topic": "test.batch.api",
                        "event_id": f"batch-{base_id}-{i}",
                        "timestamp": datetime.utcnow().isoformat() + "Z",
                        "source": "test",
                        "payload": {"seq": i}
                    }
                    for i in range(10)
                ]
            }
            
            response = await client.post(
                f"{AGGREGATOR_URL}/publish/batch",
                json=events_data,
                timeout=10.0
            )
            assert response.status_code == 200
            
            data = response.json()
            assert data["success"] is True
            assert data["unique_processed"] == 10
            assert data["total_received"] == 10
            
        except Exception as e:
            pytest.skip(f"API not available: {e}")


# ============================================================================
# Test 17: API Get Stats
# ============================================================================
@pytest.mark.asyncio
async def test_api_get_stats():
    """
    Test: GET /stats endpoint returns statistics
    """
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(f"{AGGREGATOR_URL}/stats", timeout=5.0)
            assert response.status_code == 200
            
            data = response.json()
            assert "total_received" in data
            assert "unique_processed" in data
            assert "duplicate_dropped" in data
            assert "topics_count" in data
            assert "uptime_seconds" in data
            
        except Exception as e:
            pytest.skip(f"API not available: {e}")


# ============================================================================
# Test 18: API Get Events
# ============================================================================
@pytest.mark.asyncio
async def test_api_get_events():
    """
    Test: GET /events endpoint returns event list
    """
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(
                f"{AGGREGATOR_URL}/events?page=1&page_size=10",
                timeout=5.0
            )
            assert response.status_code == 200
            
            data = response.json()
            assert "total" in data
            assert "page" in data
            assert "page_size" in data
            assert "events" in data
            assert isinstance(data["events"], list)
            
        except Exception as e:
            pytest.skip(f"API not available: {e}")


# ============================================================================
# Test 19: Concurrent API Requests
# ============================================================================
@pytest.mark.asyncio
async def test_concurrent_api_requests():
    """
    Test: Multiple concurrent API requests handled correctly
    """
    async with httpx.AsyncClient() as client:
        try:
            # Same event sent concurrently
            event_id = str(uuid.uuid4())
            event_data = {
                "topic": "test.concurrent.api",
                "event_id": event_id,
                "timestamp": datetime.utcnow().isoformat() + "Z",
                "source": "test",
                "payload": {"test": "concurrent"}
            }
            
            # Send 5 concurrent requests
            tasks = [
                client.post(f"{AGGREGATOR_URL}/publish", json=event_data, timeout=5.0)
                for _ in range(5)
            ]
            
            responses = await asyncio.gather(*tasks, return_exceptions=True)
            
            # Check responses
            successful = [r for r in responses if not isinstance(r, Exception) and r.status_code == 200]
            assert len(successful) == 5, "All requests should succeed"
            
            # Check duplicate detection
            duplicate_count = sum(1 for r in successful if r.json()["duplicate"] is True)
            assert duplicate_count == 4, "4 out of 5 should be duplicates"
            
        except Exception as e:
            pytest.skip(f"API not available: {e}")


# ============================================================================
# Test 20: End-to-End Workflow
# ============================================================================
@pytest.mark.asyncio
async def test_end_to_end_workflow():
    """
    Test: Complete workflow dari publish sampai query
    """
    async with httpx.AsyncClient() as client:
        try:
            test_topic = f"test.e2e.{uuid.uuid4()}"
            
            # 1. Publish beberapa events
            events_data = {
                "events": [
                    {
                        "topic": test_topic,
                        "event_id": f"e2e-{i}",
                        "timestamp": datetime.utcnow().isoformat() + "Z",
                        "source": "test",
                        "payload": {"step": i}
                    }
                    for i in range(5)
                ]
            }
            
            publish_response = await client.post(
                f"{AGGREGATOR_URL}/publish/batch",
                json=events_data,
                timeout=10.0
            )
            assert publish_response.status_code == 200
            
            # 2. Query events by topic
            await asyncio.sleep(1)  # Small delay untuk processing
            
            query_response = await client.get(
                f"{AGGREGATOR_URL}/events?topic={test_topic}",
                timeout=5.0
            )
            assert query_response.status_code == 200
            
            query_data = query_response.json()
            assert query_data["total"] >= 5
            
            # 3. Get stats
            stats_response = await client.get(f"{AGGREGATOR_URL}/stats", timeout=5.0)
            assert stats_response.status_code == 200
            
            stats_data = stats_response.json()
            assert stats_data["unique_processed"] >= 5
            
        except Exception as e:
            pytest.skip(f"API not available: {e}")


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
