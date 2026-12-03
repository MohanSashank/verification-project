from __future__ import annotations

import os

os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("SERVICE_NAME", "verification-test")
os.environ.setdefault("FAULT_INJECTION_ENABLED", "false")
