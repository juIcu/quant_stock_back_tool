"""启动入口。

用法（在任意目录执行都可以）：
    python E:\\file\\ai量化工具\\量化选股\\tool-back\\run.py
或激活虚拟环境后在 tool-back 根目录：
    python run.py
"""
import sys
from pathlib import Path

# 把 tool-back 根目录加入 sys.path，保证从任意工作目录启动都能 import app
BASE_DIR = Path(__file__).resolve().parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

import uvicorn  # noqa: E402

from app.config import settings  # noqa: E402

if __name__ == "__main__":
    uvicorn.run(
        "app.main:app",
        host=settings.get("app.host", "127.0.0.1"),
        port=int(settings.get("app.port", 8000)),
        reload=bool(settings.get("app.debug", False)),
    )
