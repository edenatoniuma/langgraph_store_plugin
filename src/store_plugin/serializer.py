from __future__ import annotations

import hashlib
import json
from typing import Any


def loads(value: str) -> Any:
    """从稳定 JSON 字符串还原 Python 值。"""

    return json.loads(value)


def dumps(value: Any) -> str:
    """用稳定 JSON 格式序列化 Python 值。"""

    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )


def stable_hash(value: Any) -> str:
    """计算稳定序列化结果的 SHA-256 摘要。"""

    return hashlib.sha256(dumps(value).encode("utf-8")).hexdigest()
