"""
Simple in-memory message queue for the data pipeline.
Basic queue operations only - no complex message routing.
"""
import asyncio
from typing import Dict
from datetime import datetime

from .models import ProcessedItem, AggregatedResult


class QueueHandler:
    """Simple message queue handler using asyncio.Queue."""
    
    def __init__(self, maxsize: int = 1000):
        self.processed_queue = asyncio.Queue(maxsize=maxsize)
        self.aggregated_queue = asyncio.Queue(maxsize=maxsize)
        self.published_count = 0
    
    async def publish_processed_item(self, item: ProcessedItem) -> bool:
        """Publish a processed item to the queue."""
        try:
            message = {
                "type": "processed",
                "original_id": item.original_id,
                "data": item.processed_data,
                "transformation": item.transformation,
                "timestamp": item.processed_at.isoformat()
            }
            
            await self.processed_queue.put(message)
            self.published_count += 1
            return True
        except asyncio.QueueFull:
            return False
    
    async def publish_aggregated_result(self, result: AggregatedResult) -> bool:
        """Publish aggregated results to the queue."""
        try:
            message = {
                "type": "aggregated",
                "count": result.count,
                "total_value": result.total_value,
                "categories": result.categories,
                "window": result.window,
                "timestamp": datetime.utcnow().isoformat()
            }
            
            await self.aggregated_queue.put(message)
            self.published_count += 1
            return True
        except asyncio.QueueFull:
            return False
    
    
    def get_queue_sizes(self) -> Dict[str, int]:
        """Get current queue sizes."""
        return {
            "processed_queue": self.processed_queue.qsize(),
            "aggregated_queue": self.aggregated_queue.qsize(),
            "total_published": self.published_count
        }