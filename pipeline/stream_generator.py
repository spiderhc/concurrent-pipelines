"""
Simple data generator to simulate JSON webhook data stream.
This replaces the complex HTTP webhook receiver.
"""
import random
from datetime import datetime
from typing import Dict, Any, AsyncGenerator
import asyncio


class StreamDataGenerator:
    """Generates simulated JSON webhook data streams for testing."""
    
    def __init__(self, base_delay: float = 0.01):
        self.base_delay = base_delay
    
    def generate_sample_data(self) -> Dict[str, Any]:
        """Generate a single sample JSON record."""
        return {
            "id": random.randint(1000, 9999),
            "timestamp": datetime.utcnow().isoformat(),
            "user_id": random.randint(1, 100),
            "action": random.choice(["click", "view", "purchase", "signup"]),
            "value": round(random.uniform(10.0, 500.0), 2),
            "category": random.choice(["electronics", "books", "clothing", "food"])
        }
    
    async def generate_data_stream(self, count: int) -> AsyncGenerator[Dict[str, Any], None]:
        """Generate a stream of JSON data with variable timing."""
        for i in range(count):
            delay = self.base_delay * random.uniform(0.5, 2.0)
            await asyncio.sleep(delay)
            yield self.generate_sample_data()
    
