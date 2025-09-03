"""
Simple data models for the memory-efficient data pipeline.
"""
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Any
import uuid


@dataclass
class DataItem:
    """Simple data item from JSON stream."""
    id: str
    data: Dict[str, Any]
    timestamp: datetime
    
    @classmethod
    def from_json(cls, json_data: Dict[str, Any]) -> 'DataItem':
        return cls(
            id=str(uuid.uuid4()),
            data=json_data,
            timestamp=datetime.utcnow()
        )


@dataclass
class ProcessedItem:
    """Transformed data item."""
    original_id: str
    processed_data: Dict[str, Any]
    transformation: str
    processed_at: datetime


@dataclass
class AggregatedResult:
    """Simple aggregation result."""
    count: int
    total_value: float
    categories: Dict[str, int]
    window: str