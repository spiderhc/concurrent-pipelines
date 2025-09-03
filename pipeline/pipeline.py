"""
Memory-efficient data processing pipeline using generators.
Focuses on stream processing with constant memory usage and dual output.
"""
import asyncio
import tracemalloc
from typing import Dict, Any

from .stream_generator import StreamDataGenerator
from .stream_processor import StreamProcessor, StreamAggregator
from .database import DatabaseHandler
from .queue_handler import QueueHandler


class MemoryEfficientPipeline:
    """
    Main pipeline that demonstrates memory-efficient processing using generators.
    Processes data streams with constant memory usage.
    """
    
    def __init__(self):
        self.stream_generator = StreamDataGenerator()
        self.stream_processor = StreamProcessor()
        self.stream_aggregator = StreamAggregator(window_size=50)
        self.database = DatabaseHandler()
        self.queue_handler = QueueHandler()
    
    async def run_pipeline(self, data_count: int) -> Dict[str, Any]:
        """
        Run the complete pipeline with memory tracking.
        Processes data with constant memory usage.
        """
        print(f"\n[PIPELINE] Processing {data_count} items with constant memory...")
        
        tracemalloc.start()
        start_memory = tracemalloc.get_traced_memory()[0]
        
        data_stream = self.stream_generator.generate_data_stream(data_count)
        processed_stream = self.stream_processor.transform_stream(data_stream)
        
        processed_count = 0
        async for processed_item in processed_stream:
            self.database.store_processed_item(processed_item)
            await self.queue_handler.publish_processed_item(processed_item)
            processed_count += 1
            
            if processed_count % 100 == 0:
                current_memory = tracemalloc.get_traced_memory()[0]
                print(f"  Processed {processed_count} items, Memory: {current_memory / 1024 / 1024:.2f} MB")
        
        aggregated_count = await self._run_aggregation(data_count)
        
        end_memory = tracemalloc.get_traced_memory()[0]
        tracemalloc.stop()
        
        memory_growth = end_memory / start_memory if start_memory > 0 else 1.0
        
        results = {
            "processed_items": processed_count,
            "aggregated_batches": aggregated_count,
            "database_items": self.database.get_processed_count(),
            "queue_stats": self.queue_handler.get_queue_sizes(),
            "memory_efficiency": {
                "start_memory_mb": start_memory / 1024 / 1024,
                "end_memory_mb": end_memory / 1024 / 1024,
                "memory_growth_ratio": memory_growth
            }
        }
        
        return results
    
    async def _run_aggregation(self, data_count: int) -> int:
        """Run aggregation on a separate data stream."""
        print("  Running aggregation...")
        
        agg_data_stream = self.stream_generator.generate_data_stream(data_count)
        processed_stream = self.stream_processor.transform_stream(agg_data_stream)
        
        aggregated_count = 0
        async for agg_result in self.stream_aggregator.aggregate_stream(processed_stream):
            self.database.store_aggregated_result(agg_result)
            await self.queue_handler.publish_aggregated_result(agg_result)
            aggregated_count += 1
        
        return aggregated_count
    
    async def demonstrate_memory_efficiency(self):
        """
        Demonstrate constant memory usage with different data sizes.
        Proves memory efficiency regardless of input size.
        """
        print("\n" + "="*60)
        print("MEMORY-EFFICIENT DATA PIPELINE")
        print("="*60)
        print("Demonstrating constant memory usage with generators/iterators")
        
        test_sizes = [100, 1000]
        results = {}
        
        for size in test_sizes:
            print(f"\n--- Testing with {size} items ---")
            result = await self.run_pipeline(size)
            results[f"{size}_items"] = result
            
            print(f"[OK] Processed: {result['processed_items']} items")
            print(f"[OK] Database: {result['database_items']} items stored")
            print(f"[OK] Queue: {result['queue_stats']['total_published']} messages published")
            print(f"[OK] Memory growth: {result['memory_efficiency']['memory_growth_ratio']:.3f}x")
        
        small_memory = results["100_items"]["memory_efficiency"]["memory_growth_ratio"]
        large_memory = results["1000_items"]["memory_efficiency"]["memory_growth_ratio"]
        efficiency_ratio = large_memory / small_memory if small_memory > 0 else 1.0
        
        print("\n" + "="*60)
        print("MEMORY EFFICIENCY RESULTS:")
        print("="*60)
        print(f"100 items memory growth:  {small_memory:.3f}x")
        print(f"1000 items memory growth: {large_memory:.3f}x")
        print(f"Efficiency ratio: {efficiency_ratio:.3f}")
        
        if efficiency_ratio < 2.0:
            print("[SUCCESS] Constant memory usage achieved!")
            print("The pipeline maintains memory efficiency regardless of input size.")
        else:
            print("[WARNING] Memory usage not constant - needs optimization.")
        
        print("="*60)
        
        return results


async def main():
    """Main entry point for the pipeline demonstration."""
    pipeline = MemoryEfficientPipeline()
    await pipeline.demonstrate_memory_efficiency()
    return 0


if __name__ == "__main__":
    exit_code = asyncio.run(main())
    exit(exit_code)