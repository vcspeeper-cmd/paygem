#!/usr/bin/env bash
# paygem 安装/自检脚本（幂等）
set -euo pipefail

# 仓库根 = 本脚本所在目录的上一级。
# 绝不硬编码 /opt/paygem —— 开源用户可能 clone 到 ~/paygem 或任意路径，
# 硬编码会让脚本把文件写到别人的目录里，第一步就失败。
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PAY_VERSION="${PAY_VERSION:-0.30.0}"

echo "==> 0/5 仓库位置"
echo "    ROOT=$ROOT"

echo "==> 1/5 目录检查"
mkdir -p "$ROOT/bin" "$ROOT/var"

echo "==> 2/5 pay CLI"
if [ ! -x "$ROOT/bin/pay" ]; then
  tmp="$(mktemp -d)"
  url="https://github.com/solana-foundation/pay/releases/download/pay-v${PAY_VERSION}/pay-x86_64-unknown-linux-gnu.tar.gz"
  echo "    下载 $url"
  curl -sSL -o "$tmp/pay.tar.gz" "$url"
  tar xzf "$tmp/pay.tar.gz" -C "$tmp"
  install -m 0755 "$tmp/pay" "$ROOT/bin/pay"
  rm -rf "$tmp"
fi
"$ROOT/bin/pay" --version

echo "==> 3/5 polkit 策略（file keystore 解锁需要，仅 root 可装）"
POLICY="/usr/share/polkit-1/actions/sh.pay.unlock-keypair.policy"
if [ -f "$POLICY" ]; then
  echo "    ok: $POLICY"
elif [ "$(id -u)" -ne 0 ]; then
  echo "    warn: 非 root，跳过 polkit 安装（pay 付款时可能报 polkit 错误；用 sudo 重跑本脚本可装）"
else
  for cand in "$ROOT"/rust/config/polkit/sh.pay.unlock-keypair.policy \
              /tmp/pay-src/rust/config/polkit/sh.pay.unlock-keypair.policy; do
    if [ -f "$cand" ]; then install -m 0644 "$cand" "$POLICY"; break; fi
  done
  [ -f "$POLICY" ] && echo "    ok: $POLICY" || echo "    warn: 未找到 polkit 策略源文件，pay 付款时会报 polkit 错误"
fi

echo "==> 4/5 Rust 原生网关编译（若本机已安装 cargo）"
if command -v cargo >/dev/null 2>&1; then
  (cd "$ROOT" && cargo build --release -p paygem-server -j "${CARGO_BUILD_JOBS:-2}")
  install -m 0755 "$ROOT/target/release/paygem-rs" "$ROOT/bin/paygem-rs"
  echo "    ok: $ROOT/bin/paygem-rs"
else
  echo "    info: 未检测到 cargo，将使用纯 Python 控制面"
fi

echo "==> 5/5 单元测试"
if command -v cargo >/dev/null 2>&1; then
  (cd "$ROOT" && cargo test --workspace -j "${CARGO_BUILD_JOBS:-2}")
fi
if python3 -c 'import pytest' 2>/dev/null; then
  (cd "$ROOT" && python3 -m pytest tests -q)
else
  echo "    warn: 未安装 pytest，跳过单元测试（pip install pytest）"
fi

echo "==> 6/6 体检"
(cd "$ROOT" && python3 -m paygem.cli doctor) | head -40 || true

echo
echo "完成。启动服务："
echo "    $ROOT/bin/paygem-rs serve --port 8792   # 原生 Rust 单二进制（若已编译）"
echo "    python3 -m paygem.cli serve --port 8792 # 自动优选 paygem-rs，否则回退 Python"
