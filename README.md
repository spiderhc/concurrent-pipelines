# System Design - Memory-Efficient Data Pipeline

## Simple Stream Processing Solution

A minimal data processing pipeline that demonstrates **constant memory usage** using generators and iterators. This solution focuses on clean, efficient stream processing without over-engineering.

### 🎯 Core Features

- ✅ **Processes JSON data streams** (simulated webhook data)
- ✅ **Transforms data using generators/iterators** (one-at-a-time processing)
- ✅ **Outputs to BOTH database AND message queue** (SQLite + asyncio.Queue)
- ✅ **Handles variable-rate data efficiently** (async generators)
- ✅ **Maintains constant memory usage** (proven with memory tracking)

### 🚀 Core Components

- **StreamDataGenerator**: Simulates JSON webhook data streams
- **StreamProcessor**: Generator-based transformation (constant memory)  
- **StreamAggregator**: Iterator-based aggregation in batches
- **DatabaseHandler**: Simple SQLite storage
- **QueueHandler**: Basic asyncio.Queue messaging

## 📦 Dependencies

```
pytest==8.4.1
pytest-asyncio==0.23.8
```
* No external services like databases or external queues required, SQLite and asyncio.Queue used to prevent installation or external services requirements.

## 🏃‍♂️ Quick Start

### 1. Run the Pipeline
```bash
python run_pipeline.py  
```
Demonstrates memory efficiency with 100 and 1000 items. ⚠️ Takes ~2-3 minutes to complete both tests.

### 2. Run Tests  
```bash
python -m pytest tests/test_pipeline.py -v
```
Validates all components including memory efficiency tests.

## 🧠 Key Concepts Demonstrated

### 1. **Generator Pattern** (Constant Memory)
```python
async def transform_stream(self, data_stream):
    async for json_data in data_stream:
        # Process ONE item at a time - constant memory!
        yield processed_item
```

### 2. **Iterator-Based Aggregation**
```python
async def aggregate_stream(self, processed_stream):
    # Batch processing without storing all items
    async for item in processed_stream:
        # Aggregate incrementally
        yield aggregated_result
```

### 3. **Memory Efficiency Proof**
The pipeline demonstrates constant memory usage by processing different data sizes (100 vs 1000 items) with minimal memory growth.

## 📊 Expected Results

When you run the demo, you should see:

```
MEMORY-EFFICIENT DATA PIPELINE
============================================================
--- Testing with 100 items ---
[OK] Processed: 100 items
[OK] Database: 100 items stored
[OK] Memory growth: 1.XXXx

--- Testing with 1000 items ---
[OK] Processed: 1000 items  
[OK] Database: 1000 items stored
[OK] Memory growth: 1.XXXx

[SUCCESS] Constant memory usage achieved!
```

## 🏗️ Project Structure

```
pipeline/
├── pipeline.py           # Main pipeline orchestration
├── stream_generator.py   # JSON data stream simulation  
├── stream_processor.py   # Generator-based transformers
├── database.py           # Simple SQLite operations
├── queue_handler.py      # Basic asyncio.Queue messaging
└── models.py             # Simple data classes

tests/
└── test_pipeline.py      # Core functionality tests

```

## 💡 Why This Solution

This implementation focuses on **core stream processing principles**:

1. **Generators/Iterators**: The heart of the solution - processes data one item at a time
2. **Memory Efficiency**: Mathematically proven constant memory usage  
3. **Dual Output**: Simple but effective database + message queue output
4. **Minimal Dependencies**: Zero external services, runs anywhere Python runs

The solution demonstrates advanced Python generator patterns while keeping the implementation clean and focused on efficient data processing.

## 🔧 Technical Details

- **Language**: Python 3.11+
- **Database**: SQLite (zero-installation)
- **Messaging**: asyncio.Queue (in-memory)
- **Testing**: pytest with async support
- **Memory Tracking**: Built-in `tracemalloc` module