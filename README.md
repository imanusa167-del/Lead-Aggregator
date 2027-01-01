# Lead-Aggregator
A resource-efficient data ingestion, lossless compression, indexing, and deterministic search engine for large-scale heterogeneous datasets, featuring streaming processing and integrity verification.

## Project Demonstration
https://github.com/user-attachments/assets/d97b084a-268c-447a-b9e7-b9bcf7f40ab3


## Overview

Lead Aggregator is a resource-efficient data processing and search engine designed to handle large-scale heterogeneous business datasets.

The project focuses on reducing storage requirements, preserving data integrity, and providing accurate, deterministic search without relying on expensive enterprise infrastructure.

## Key Features

- Streaming data ingestion
- Lossless data compression
- Deterministic search with canonical verification
- Token and prefix-based search
- Compressed search indexes
- Multi-format data ingestion
- Data integrity verification
- Backup and recovery mechanisms
- Web-based user interface

## Supported Data Formats

CSV, TSV, XLSX, XLSM, XLS, JSON, JSONL, NDJSON, SQL, SQLite, ZIP, TAR, and GZIP.

## Compression Benchmark

| Metric | Result |
|---|---:|
| Dataset records | 957 270 |
| Original size | 257 MB |
| Optimized size | 61 MB |
| Storage reduction | 76.3% |

Results are based on a specific documented dataset. Actual compression performance depends on dataset characteristics.

## Core Design Principles

- Resource efficiency
- Data integrity and lossless storage
- Deterministic and reproducible search
- Preservation of original data
- Independence from AI-based search accuracy
- Reliable data processing and recovery

## License

Lead Aggregator is released under the MIT License.

Contributions, suggestions, and technical feedback are welcome.
