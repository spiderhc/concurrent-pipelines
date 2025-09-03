"""
Memory-efficient data transformers using generators and iterators.
Core stream processing with constant memory usage demonstration.
"""
from typing import AsyncGenerator, Dict, Any
from datetime import datetime
from collections import defaultdict

from .models import DataItem, ProcessedItem, AggregatedResult


class StreamProcessor:
    """
    Core stream processor using generators for memory efficiency.
    Processes one item at a time to maintain constant memory usage.
    """
    
    async def transform_stream(self, data_stream: AsyncGenerator[Dict[str, Any], None]) -> AsyncGenerator[ProcessedItem, None]:
        """
        Transform data stream using generators - ONE ITEM AT A TIME.
        This ensures constant memory usage regardless of input size.
        """
        async for json_data in data_stream:
            data_item = DataItem.from_json(json_data)
            transformed_data = self._transform_single_item(data_item.data)
            
            processed_item = ProcessedItem(
                original_id=data_item.id,
                processed_data=transformed_data,
                transformation="normalize_and_enrich",
                processed_at=datetime.utcnow()
            )
            
            yield processed_item
    
    def _transform_single_item(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Simple transformation of a single data item."""
        transformed = data.copy()
        
        if "value" in transformed:
            transformed["normalized_value"] = float(transformed["value"])
        
        if "category" in transformed:
            transformed["category_code"] = self._get_category_code(transformed["category"])
        
        transformed["processed_at"] = datetime.utcnow().isoformat()
        
        return transformed
    
    def _get_category_code(self, category: str) -> str:
        """Simple category mapping."""
        mapping = {
            "electronics": "ELEC",
            "books": "BOOK", 
            "clothing": "CLTH",
            "food": "FOOD"
        }
        return mapping.get(category, "UNKN")


class StreamAggregator:
    """
    Memory-efficient aggregator using iterators.
    Aggregates data without storing all items in memory.
    """
    
    def __init__(self, window_size: int = 100):
        self.window_size = window_size
    
    async def aggregate_stream(self, processed_stream: AsyncGenerator[ProcessedItem, None]) -> AsyncGenerator[AggregatedResult, None]:
        """
        Aggregate processed data in batches to maintain memory efficiency.
        Yields aggregated results periodically.
        """
        batch_count = 0
        total_value = 0.0
        categories = defaultdict(int)
        
        async for item in processed_stream:
            data = item.processed_data
            
            if "normalized_value" in data:
                total_value += data["normalized_value"]
            
            if "category" in data:
                categories[data["category"]] += 1
            
            batch_count += 1
            
            if batch_count >= self.window_size:
                result = AggregatedResult(
                    count=batch_count,
                    total_value=total_value,
                    categories=dict(categories),
                    window=f"{self.window_size}_items"
                )
                
                yield result
                
                batch_count = 0
                total_value = 0.0
                categories.clear()
        
        if batch_count > 0:
            result = AggregatedResult(
                count=batch_count,
                total_value=total_value,
                categories=dict(categories),
                window=f"final_{batch_count}_items"
            )
            yield result