import sys
from pathlib import Path

# Make this folder's own copy of the taxi_etl package importable without installing it.
sys.path.insert(0, str(Path(__file__).resolve().parent))
