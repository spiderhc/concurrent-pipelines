"""
Simple database handler for storing processed data.
Basic SQLite operations only - no complex optimizations.
"""
import sqlite3
import json

from .models import ProcessedItem, AggregatedResult


class DatabaseHandler:
    """Simple database operations for the data pipeline."""
    
    def __init__(self, db_path: str = "pipeline.db"):
        self.db_path = db_path
        self._connection = None
        if db_path == ":memory:":
            self._connection = sqlite3.connect(db_path)
        self.init_database()
    
    def _get_connection(self):
        """Get database connection."""
        if self._connection:
            return self._connection
        return sqlite3.connect(self.db_path)
    
    def init_database(self):
        """Create simple tables."""
        conn = self._get_connection()
        conn.execute("""
            CREATE TABLE IF NOT EXISTS processed_data (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                original_id TEXT,
                data TEXT,
                transformation TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        conn.execute("""
            CREATE TABLE IF NOT EXISTS aggregated_data (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                count INTEGER,
                total_value REAL,
                categories TEXT,
                window_name TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.commit()
        
        if not self._connection:
            conn.close()
    
    def store_processed_item(self, item: ProcessedItem) -> bool:
        """Store a single processed item."""
        try:
            conn = self._get_connection()
            conn.execute("""
                INSERT INTO processed_data (original_id, data, transformation)
                VALUES (?, ?, ?)
            """, (
                item.original_id,
                json.dumps(item.processed_data),
                item.transformation
            ))
            conn.commit()
            
            if not self._connection:
                conn.close()
            return True
        except Exception as e:
            print(f"Database error: {e}")  # For debugging
            return False
    
    def store_aggregated_result(self, result: AggregatedResult) -> bool:
        """Store aggregated results."""
        try:
            conn = self._get_connection()
            conn.execute("""
                INSERT INTO aggregated_data (count, total_value, categories, window_name)
                VALUES (?, ?, ?, ?)
            """, (
                result.count,
                result.total_value,
                json.dumps(result.categories),
                result.window
            ))
            conn.commit()
            
            if not self._connection:
                conn.close()
            return True
        except Exception as e:
            print(f"Database error: {e}")  # For debugging
            return False
    
    def get_processed_count(self) -> int:
        """Get count of processed items."""
        conn = self._get_connection()
        cursor = conn.execute("SELECT COUNT(*) FROM processed_data")
        result = cursor.fetchone()[0]
        
        if not self._connection:
            conn.close()
        return result
    
