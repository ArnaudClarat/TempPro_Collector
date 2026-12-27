"""Test package initialization."""

import os
import sys
from pathlib import Path

# Keep tests independent from the developer's .env file.
os.environ["PYTHON_DOTENV_DISABLED"] = "1"
os.environ["UI_ALLOWED_HOSTS"] = "localhost,127.0.0.1"

# The application currently uses flat imports from collector/.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
COLLECTOR_DIR = PROJECT_ROOT / "collector"

if str(COLLECTOR_DIR) not in sys.path:
    sys.path.insert(0, str(COLLECTOR_DIR))