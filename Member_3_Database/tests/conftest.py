import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# Unit tests must never depend on a developer's .env or a live database.
for _name in ("DB_AUTH", "DB_USER", "DB_PASSWORD", "DB_SERVER", "DB_PORT", "DB_NAME",
              "DB_DRIVER", "DB_ENCRYPT", "DB_TRUST_SERVER_CERTIFICATE"):
    os.environ.pop(_name, None)
