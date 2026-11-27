#!/usr/bin/env python3
"""兼容 shim：真正实现已移入 ``paygem/usdt_proxy.py``（可被 pip 安装）。

保留这个入口是为了让已有的 systemd 单元、README 命令、运维脚本继续可用。
新代码请直接 ``python3 -m paygem.usdt_proxy`` 或 ``from paygem.usdt_proxy import serve_in_thread``。
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from paygem.usdt_proxy import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
