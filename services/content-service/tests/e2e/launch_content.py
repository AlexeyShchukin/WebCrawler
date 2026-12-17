"""Start real Content with the disposable index identity prepared by the fixture."""

import os
from pathlib import Path

os.environ["ELASTICSEARCH_INDEX_UUID"] = Path("/shared/index_uuid").read_text(encoding="utf-8").strip()
os.execvp("uvicorn", ["uvicorn", "crawler_content.app:create_managed_app", "--factory", "--host", "0.0.0.0", "--port", "8000"])
