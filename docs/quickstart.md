# Quickstart — aurekai-prefect

Aurekai pipeline as a Prefect flow.

## Requirements

- Python 3.10+
- `pip install -r requirements.txt`

## Run

```bash
python3 flows/aurekai_pipeline.py
```

## Deploy

```bash
prefect deploy flows/aurekai_pipeline.py:aurekai_core_pipeline
```

## Validate

```bash
bash tests/validate-schemas.sh
bash tests/validate-scripts.sh
```
