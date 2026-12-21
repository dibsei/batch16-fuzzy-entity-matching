# Batch 16 Python Task 6

This project standardizes inconsistent pharmaceutical vendor names
using regex normalization and RapidFuzz similarity matching.

## Features

- Configuration-driven execution
- Regex vendor-name normalization
- Legal-suffix removal
- Exact normalized matching
- RapidFuzz token-sort matching
- Configurable confidence threshold
- Manual-review routing
- Transactional PostgreSQL loading
- Idempotent staging-table refresh
- Console and file logging

## Run

```powershell
python src\standardize_vendors.py
```

## Expected results

- Total invoices: 8
- Exact matches: 3
- Fuzzy automatic matches: 3
- Manual-review records: 2
- PostgreSQL records: 6