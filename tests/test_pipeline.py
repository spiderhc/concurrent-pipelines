"""
Simple tests for the Memory-Efficient Data Pipeline.
Focus on core requirements: generators, transformers, memory efficiency.
"""
import pytest
import tracemalloc
from pipeline.stream_generator import StreamDataGenerator
from pipeline.stream_processor import StreamProcessor, StreamAggregator
from pipeline.database import DatabaseHandler
from pipeline.queue_handler import QueueHandler
from pipeline.pipeline import MemoryEfficientPipeline


class TestDataGenerator:
    """Test the data generator."""
    
    def test_generate_sample_data(self):
        generator = StreamDataGenerator()
        data = generator.generate_sample_data()
        
        assert "id" in data
        assert "timestamp" in data
        assert "user_id" in data
        assert "action" in data
        assert "value" in data
        assert "category" in data
    
    @pytest.mark.asyncio
    async def test_data_stream(self):
        generator = StreamDataGenerator(base_delay=0.001)
        items = []
        
        async for data in generator.generate_data_stream(5):
            items.append(data)
        
        assert len(items) == 5
        for item in items:
            assert isinstance(item, dict)


class TestStreamProcessor:
    """Test the core stream processor with generators."""
    
    def setup_method(self):
        self.processor = StreamProcessor()
    
    @pytest.mark.asyncio
    async def test_transform_stream(self):
        async def test_stream():
            for i in range(3):
                yield {"id": i, "value": 10.0, "category": "electronics"}
        
        results = []
        async for processed in self.processor.transform_stream(test_stream()):
            results.append(processed)
        
        assert len(results) == 3
        assert results[0].processed_data["normalized_value"] == 10.0
        assert results[0].processed_data["category_code"] == "ELEC"


class TestStreamAggregator:
    """Test aggregation with memory efficiency."""
    
    def setup_method(self):
        self.aggregator = StreamAggregator(window_size=2)
    
    @pytest.mark.asyncio
    async def test_aggregate_stream(self):
        from pipeline.models import ProcessedItem
        from datetime import datetime
        
        async def test_processed_stream():
            for i in range(3):
                yield ProcessedItem(
                    original_id=f"test-{i}",
                    processed_data={"normalized_value": 100.0, "category": "electronics"},
                    transformation="test",
                    processed_at=datetime.utcnow()
                )
        
        results = []
        async for agg_result in self.aggregator.aggregate_stream(test_processed_stream()):
            results.append(agg_result)
        
        assert len(results) >= 1
        assert results[0].count == 2
        assert results[0].total_value == 200.0


class TestDatabaseHandler:
    """Test basic database operations."""
    
    def setup_method(self):
        self.db = DatabaseHandler(":memory:")
    
    def test_store_processed_item(self):
        from pipeline.models import ProcessedItem
        from datetime import datetime
        
        item = ProcessedItem(
            original_id="test-123",
            processed_data={"value": 42},
            transformation="test_transform",
            processed_at=datetime.utcnow()
        )
        
        success = self.db.store_processed_item(item)
        assert success
        assert self.db.get_processed_count() == 1


class TestQueueHandler:
    """Test basic message queue operations."""
    
    def setup_method(self):
        self.queue = QueueHandler(maxsize=10)
    
    @pytest.mark.asyncio
    async def test_publish_processed_item(self):
        from pipeline.models import ProcessedItem
        from datetime import datetime
        
        item = ProcessedItem(
            original_id="test-123",
            processed_data={"value": 42},
            transformation="test_transform",
            processed_at=datetime.utcnow()
        )
        
        success = await self.queue.publish_processed_item(item)
        assert success
        
        stats = self.queue.get_queue_sizes()
        assert stats["processed_queue"] == 1
        assert stats["total_published"] == 1


class TestMemoryEfficiency:
    """Test the core requirement: constant memory usage."""
    
    @pytest.mark.asyncio
    async def test_constant_memory_usage(self):
        """Test that memory usage remains constant regardless of input size."""
        pipeline = MemoryEfficientPipeline()
        
        tracemalloc.start()
        await pipeline.run_pipeline(50)
        small_memory = tracemalloc.get_traced_memory()[0]
        tracemalloc.stop()
        
        tracemalloc.start()
        await pipeline.run_pipeline(200)
        large_memory = tracemalloc.get_traced_memory()[0]
        tracemalloc.stop()
        
        memory_ratio = large_memory / small_memory if small_memory > 0 else 1
        assert memory_ratio < 2.0, f"Memory grew by {memory_ratio:.2f}x - not constant!"


@pytest.mark.asyncio
async def test_full_pipeline_integration():
    """Integration test of the complete pipeline."""
    pipeline = MemoryEfficientPipeline()
    results = await pipeline.run_pipeline(20)
    
    assert results["processed_items"] == 20
    assert results["database_items"] >= 20
    assert results["queue_stats"]["total_published"] >= 20
    assert results["memory_efficiency"]["memory_growth_ratio"] > 0


if __name__ == "__main__":
    pytest.main([__file__, "-v"])