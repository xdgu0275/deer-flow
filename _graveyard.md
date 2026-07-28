# DeerFlow 后端 Graveyard — 待清理项

> 2026-07-28 全项目扫描。已处理项加 `[x]`，待处理项加 `[ ]`。

---

## 已标注 GRAVEYARD 注释（代码中搜索 `GRAVEYARD:` 即可定位）

- [x] `sandbox/tools.py` — `sandbox_from_runtime()` 全项目零调用，已替换为 `ensure_sandbox_initialized()`
- [x] `app/gateway/local_sandbox_tools.py` — `local_sandbox_tool()` 装饰器 ~70 行，零使用，实际集成走手动内联模式
- [x] `sandbox/local/local_sandbox_provider.py` — `_singleton` 模块变量，外部零调用者

---

## 需代码改动的结构性清理（非简单删除）

### 高优先级

- [ ] **路由前缀碰撞** — `channels.py` 和 `channel_connections.py` 共用 `/api/channels` prefix，POST 路由存在匹配歧义。建议 `channel_connections` 改为 `/api/channel-connections`。
  - 文件: `app/gateway/routers/channels.py`, `app/gateway/routers/channel_connections.py`

- [ ] **WS 连接管理器重复** — `local_sandbox_manager.py` 的 `LocalSandboxManager` 和 `ws_local_sandbox.py` 的 `ConnectionManager` 功能重叠，每个连接同时注册到两套系统。建议合并。
  - 文件: `app/gateway/local_sandbox_manager.py`, `app/gateway/routers/ws_local_sandbox.py`

- [ ] **测试路由暴露在生产** — `test_local_sandbox.py` 在 `app.py` 第 415 行无条件注册，`/test/local-sandbox` 和 `/test/local-sandbox/call` 暴露在生产。建议加环境变量开关（如 `ENABLE_TEST_ROUTES`）。
  - 文件: `app/gateway/routers/test_local_sandbox.py`, `app/gateway/app.py`

### 中优先级

- [ ] **sandbox/tools.py 重复 import 模式** — 6 个工具函数 (`bash_tool`, `read_file_tool`, `write_file_tool`, `ls_tool`, `glob_tool`, `grep_tool`) 各自在函数体内 `from app.gateway.local_sandbox_tools import ...`。可提至模块顶部的惰性导入或条件导入。

### 低优先级

- [ ] **TODO.md 过时** — `backend/docs/TODO.md` 中多个已完成的 `[x]` 项在 Plan 中仍标记为进行中，子任务状态不一致。

---

## 本地沙箱仓（deerflow-local-sandbox）

已移入 `_graveyard/` 目录的文件见 `/opt/agent/deerflow-local-sandbox/_graveyard/README.md`。

### 需代码改动的结构性清理

- [ ] **`PermissionController` 未启用** — `main.py` 创建了 `permission_controller` 但所有 API 端点直接调 `sandbox.xxx()`，绕过权限检查。安全门装了但门框没接。
  - 文件: `sandbox-server/core/permission.py`, `sandbox-server/main.py`

- [ ] **`download_file` / `update_file` 死端点** — sandbox-server 提供接口但 `client.py` 未转发这两个工具，从客户端永远不可达。
  - 文件: `sandbox-server/api/file.py`, `client/client.py`

- [ ] **`client/client.py` 与 `deerflow-client-package/client.py` 功能不对齐** — 源码版有 LogReporter / gzip 解压 / 指数退避重连，分发版全缺。双版本维护风险。
  - 文件: `client/client.py` (~716 行), `deerflow-client-package/client.py` (~504 行)

- [ ] **`error_handler.py` 装饰器未使用** — `handle_errors` / `log_operation` 装饰器定义但零调用。
  - 文件: `sandbox-server/core/error_handler.py`

- [ ] **`logging_config.py` 的 `get_logger()` 未被引用** — 所有模块直接用 `logging.getLogger(__name__)`。
  - 文件: `sandbox-server/core/logging_config.py`
