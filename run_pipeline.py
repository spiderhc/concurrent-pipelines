#!/usr/bin/env python3
"""
Entry point for the Memory-Efficient Data Pipeline
"""
import sys
import os
import asyncio
sys.path.append(os.path.dirname(__file__))

from pipeline.pipeline import main

if __name__ == "__main__":
    exit_code = asyncio.run(main())
    sys.exit(exit_code)