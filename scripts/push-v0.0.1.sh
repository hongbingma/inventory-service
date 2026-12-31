#!/usr/bin/env bash
# 用 v0.0.1 覆盖 hongbingma/inventory-service：清掉旧历史与旧分支。
#
# 为什么要脚本：这一步是**破坏性**的（force push + 删分支），手敲容易漏掉某条，
# 或者把 token 留在 .git/config 里。脚本负责在结束时把远端地址改回无凭据形式。
#
# 凭据用 Fine-grained PAT，只勾这一个仓库 + Contents: Read and write（够推代码、推标签、删分支）：
#   export GITHUB_TOKEN=github_pat_xxx
#   bash scripts/push-v0.0.1.sh
set -euo pipefail

: "${GITHUB_TOKEN:?请先 export GITHUB_TOKEN=<只授权本仓库的 fine-grained PAT>}"

REPO="hongbingma/inventory-service"
BRANCHES=(codex/implement-inventory-management-microservice \
          codex/implement-inventory-management-microservice-8vf91i \
          codex/update-database-design-and-implement-redis \
          feat/refactor-to-kratos-sqlc-redis)

cd "$(dirname "$0")/.."

# 任何退出路径都把 token 从 .git/config 里摘掉，避免残留
restore_remote() {
  git remote set-url origin "https://github.com/${REPO}.git" >/dev/null 2>&1 || true
}
trap restore_remote EXIT

git remote set-url origin "https://x-access-token:${GITHUB_TOKEN}@github.com/${REPO}.git"

echo "== 覆盖 main（旧历史被丢弃）=="
git push --force origin main

echo "== 推标签 v0.0.1 =="
git push origin v0.0.1

echo "== 删除旧分支 =="
for b in "${BRANCHES[@]}"; do
  git push origin --delete "$b" || echo "  跳过（可能已不存在）：$b"
done

echo
echo "完成：https://github.com/${REPO}/tree/v0.0.1"
echo "如需 Release：Releases → Draft a new release → 选 v0.0.1"
