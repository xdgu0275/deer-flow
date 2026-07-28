"""
WebSocket 端点：本地沙箱客户端连接

接收客户端的 WebSocket 连接，实现：
1. 客户端鉴权
2. 连接池管理
3. 指令下发与结果接收
"""

import json
import gzip
import base64
import hashlib
import logging
import asyncio
import time
from typing import Dict, Optional, Any
from datetime import datetime
from collections import defaultdict

from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Query, Depends
from pydantic import BaseModel

logger = logging.getLogger(__name__)

router = APIRouter(tags=["ws-local-sandbox"])


# ========== 同步数据准备 ==========

def _sync_compare_payload(sync_data: dict) -> dict:
    """Return the canonical payload used for sync hash/version comparison."""
    return {
        key: value
        for key, value in sync_data.items()
        if key not in {"timestamp", "sync_hash", "sync_version"}
    }


def _sync_hash(sync_data: dict) -> str:
    """Stable content hash for skills/agents sync payload."""
    raw = json.dumps(_sync_compare_payload(sync_data), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()

def _read_dir_files(d: "Path") -> dict[str, str]:
    """递归读取目录中所有文本文件 → {相对路径: 文件内容}。跳过二进制文件。"""
    files: dict[str, str] = {}
    for f in d.rglob("*"):
        if not f.is_file():
            continue
        rel = f.relative_to(d).as_posix()
        try:
            files[rel] = f.read_text(encoding="utf-8")
        except (UnicodeDecodeError, ValueError):
            logger.debug(f"跳过非文本文件: {rel}")
    return files


async def prepare_sync_data(user_id: str | None = None) -> dict:
    """准备同步数据：skills（整目录，含子文件）+ agents（按 user_id 隔离）

    agents 是每个用户私有的（存储在 {base_dir}/users/{user_id}/agents/），
    因此仅当传入 user_id 时才拉取；watchdog 后台轮询不传 user_id，
    仅比对 skills 变更。

    Args:
        user_id: 用户 ID。为 None 时跳过 agents（watchdog 使用）。
    """
    sync_data = {
        "public_skills": {},
        "public_agents": {},
        "custom_skills": {},
        "custom_agents": {},
        "timestamp": datetime.now().isoformat()
    }
    
    try:
        from deerflow.skills.storage import get_or_new_skill_storage
        
        skill_storage = get_or_new_skill_storage(user_id=user_id) if user_id else get_or_new_skill_storage()
        
        # 获取public skills（整目录，含 scripts/references 等子文件）
        try:
            public_skills_dir = skill_storage.get_public_skills_root_path()
            if public_skills_dir.exists():
                for skill_dir in public_skills_dir.iterdir():
                    if skill_dir.is_dir():
                        files = _read_dir_files(skill_dir)
                        if files:
                            sync_data["public_skills"][skill_dir.name] = files
                            logger.info(f"同步技能: {skill_dir.name} ({len(files)} files)")
        except Exception as e:
            logger.warning(f"读取public skills失败: {e}")
        
        # 获取custom skills（整目录，按 user_id 隔离）
        try:
            custom_skills_dir = skill_storage.get_custom_skills_root_path()
            if custom_skills_dir.exists():
                for skill_dir in custom_skills_dir.iterdir():
                    if skill_dir.is_dir() and not skill_dir.name.startswith("."):
                        files = _read_dir_files(skill_dir)
                        if files:
                            sync_data["custom_skills"][skill_dir.name] = files
                            logger.info(f"同步自定义技能: {skill_dir.name} ({len(files)} files)")
        except Exception as e:
            logger.warning(f"读取custom skills失败: {e}")
        
        # 获取用户 agents（仅在已认证连接时同步，按 user_id 隔离）
        if user_id:
            try:
                from deerflow.config.paths import get_paths
                paths = get_paths()
                # 先取 per-user 目录，再取 legacy 共享目录作为兜底
                for root_dir in (paths.user_agents_dir(user_id), paths.agents_dir):
                    if not root_dir.exists():
                        continue
                    for agent_dir in root_dir.iterdir():
                        if not agent_dir.is_dir():
                            continue
                        files = _read_dir_files(agent_dir)
                        if files:
                            sync_data["custom_agents"][agent_dir.name] = files
                            logger.info(f"同步Agent: {agent_dir.name} ({len(files)} files, user={user_id})")
            except Exception as e:
                logger.warning(f"读取agents失败: {e}")
            
    except Exception as e:
        logger.error(f"准备同步数据失败: {e}")
    
    digest = _sync_hash(sync_data)
    sync_data["sync_hash"] = digest
    sync_data["sync_version"] = digest[:12]

    logger.info(f"同步数据准备完成: {len(sync_data['public_skills'])} public skills, {len(sync_data['custom_skills'])} custom skills, {len(sync_data['public_agents'])} public agents, {len(sync_data['custom_agents'])} custom agents, version={sync_data['sync_version']}")
    return sync_data


# ========== 自动推送（服务端变更 -> 客户端） ==========

# 按 user_id 记录上一次快照（不含 timestamp），用于检测 per-user 变更
_last_sync_snapshots: dict[str, str] = {}
_watchdog_task = None


async def _send_sync(ws, sync_data: dict, user_id: str):
    """压缩后发送（1MB→~200KB）"""
    manager.mark_sync_pending(ws, user_id, sync_data.get("sync_version"), sync_data.get("sync_hash"))
    raw = json.dumps(sync_data, ensure_ascii=False).encode("utf-8")
    compressed = base64.b64encode(gzip.compress(raw)).decode("ascii")
    await ws.send_json({"type": "sync_data", "data": sync_data, "data_compressed": compressed})


async def _push_to_user(user_id: str, sync_data: dict):
    for ws in manager.active_connections.get(user_id, []):
        try:
            await _send_sync(ws, sync_data, user_id)
        except Exception as e:
            logger.warning(f"推送sync_data失败(user={user_id}): {e}")


async def sync_watchdog(interval: int = 10):
    """后台轮询：按用户检测 skills + agents 变更，变更则仅推给该用户。"""
    global _last_sync_snapshots
    while True:
        await asyncio.sleep(interval)
        try:
            # 遍历当前所有已连接用户
            for user_id in list(manager.active_connections.keys()):
                if not manager.active_connections.get(user_id):
                    continue
                sd = await prepare_sync_data(user_id=user_id)
                snapshot = sd.get("sync_hash") or _sync_hash(sd)
                old = _last_sync_snapshots.get(user_id)
                if old != snapshot:
                    _last_sync_snapshots[user_id] = snapshot
                    await _push_to_user(user_id, sd)
                    logger.info(f"检测到变更，已推送 sync_data 给 user={user_id}")
        except Exception as e:
            logger.warning(f"sync_watchdog 异常: {e}")


def ensure_sync_watchdog():
    """惰性启动后台推送任务（仅在事件循环中调用一次）。"""
    global _watchdog_task
    # 捕获主事件循环引用（供同步工具函数使用）
    try:
        from app.gateway.local_sandbox_tools import _capture_main_loop
        _capture_main_loop()
    except Exception:
        pass
    if _watchdog_task is None or _watchdog_task.done():
        _watchdog_task = asyncio.create_task(sync_watchdog())
        logger.info("本地沙箱自动推送后台任务已启动")


# ========== 连接池管理 ==========

class ConnectionManager:
    """WebSocket 连接管理器"""
    
    def __init__(self):
        # user_id -> list of WebSocket（一个用户可能有多个客户端）
        self.active_connections: Dict[str, list[WebSocket]] = defaultdict(list)
        # websocket -> user_id（反向映射）
        self.ws_to_user: Dict[WebSocket, str] = {}
        # websocket -> sandbox_id（沙箱注册）
        self.ws_to_sandbox: Dict[WebSocket, str] = {}
        # sandbox_id -> websocket（反向映射）
        self.sandbox_to_ws: Dict[str, WebSocket] = {}
        # user_id -> sandbox_url（Direct模式：用户注册的沙箱URL）
        self.sandbox_urls: Dict[str, str] = {}
        # websocket -> status: connected | syncing | synced | ready | unhealthy
        self.ws_status: Dict[WebSocket, str] = {}
        # websocket -> expected sync metadata
        self.ws_sync_target: Dict[WebSocket, dict[str, str | None]] = {}
        # websocket -> acknowledged sync metadata
        self.ws_sync_ack: Dict[WebSocket, dict[str, Any]] = {}
        
    async def connect(self, websocket: WebSocket, user_id: str):
        """接受连接"""
        await websocket.accept()
        self.active_connections[user_id].append(websocket)
        self.ws_to_user[websocket] = user_id
        self.ws_status[websocket] = "connected"
        logger.info(f"客户端连接成功: user_id={user_id}, 当前连接数={len(self.active_connections[user_id])}")
        
    def disconnect(self, websocket: WebSocket):
        """断开连接"""
        user_id = self.ws_to_user.get(websocket)
        if user_id:
            if websocket in self.active_connections[user_id]:
                self.active_connections[user_id].remove(websocket)
            del self.ws_to_user[websocket]
            logger.info(f"客户端断开连接: user_id={user_id}, 剩余连接数={len(self.active_connections[user_id])}")
            self.ws_status.pop(websocket, None)
            self.ws_sync_target.pop(websocket, None)
            self.ws_sync_ack.pop(websocket, None)
        
        # 清理沙箱注册
        sandbox_id = self.ws_to_sandbox.get(websocket)
        if sandbox_id:
            del self.sandbox_to_ws[sandbox_id]
            del self.ws_to_sandbox[websocket]
            logger.info(f"沙箱注销: sandbox_id={sandbox_id}")
            
    def register_sandbox(self, websocket: WebSocket, sandbox_id: str, sandbox_url: Optional[str] = None):
        """注册沙箱
        
        Args:
            websocket: WebSocket连接
            sandbox_id: 沙箱ID
            sandbox_url: 沙箱URL（Direct模式）
        """
        self.ws_to_sandbox[websocket] = sandbox_id
        self.sandbox_to_ws[sandbox_id] = websocket
        user_id = self.ws_to_user.get(websocket, "unknown")
        current_status = self.ws_status.get(websocket, "connected")
        self.ws_status[websocket] = "ready" if current_status == "synced" else "syncing"
        logger.info(f"沙箱注册成功: sandbox_id={sandbox_id}, user_id={user_id}, status={self.ws_status[websocket]}")
        
        # 如果提供了sandbox_url，保存映射（Direct模式）
        if sandbox_url:
            self.sandbox_urls[user_id] = sandbox_url
            logger.info(f"沙箱URL注册: user_id={user_id}, url={sandbox_url}")
            
    def get_sandbox_url(self, user_id: str) -> Optional[str]:
        """获取用户的沙箱URL（Direct模式）"""
        return self.sandbox_urls.get(user_id)
        
    def get_connection(self, user_id: str) -> Optional[WebSocket]:
        """获取用户的连接（返回最新的一个）"""
        connections = self.active_connections.get(user_id, [])
        if connections:
            return connections[-1]  # 返回最后一个
        return None

    def get_ready_connection(self, user_id: str) -> Optional[WebSocket]:
        """获取用户最新的 ready 连接。"""
        for ws in reversed(self.active_connections.get(user_id, [])):
            if self.ws_status.get(ws) == "ready":
                return ws
        return None
        
    def get_sandbox_connection(self, sandbox_id: str) -> Optional[WebSocket]:
        """获取沙箱的连接"""
        return self.sandbox_to_ws.get(sandbox_id)
        
    def is_connected(self, user_id: str) -> bool:
        """检查用户是否在线"""
        return len(self.active_connections.get(user_id, [])) > 0

    def has_any_connection(self) -> bool:
        """检查是否有任意客户端连接。"""
        return any(self.active_connections.values())

    def is_ready(self, user_id: str) -> bool:
        """检查用户是否有已同步且已注册沙箱的可用连接。"""
        return self.get_ready_connection(user_id) is not None

    def mark_sync_pending(self, websocket: WebSocket, user_id: str, version: str | None, digest: str | None):
        """标记客户端需要应用指定同步版本。"""
        self.ws_to_user[websocket] = user_id
        self.ws_status[websocket] = "syncing"
        self.ws_sync_target[websocket] = {"version": version, "hash": digest}
        self.ws_sync_ack.pop(websocket, None)
        logger.info("同步下发: user_id=%s, version=%s", user_id, version)

    def mark_sync_ack(self, websocket: WebSocket, version: str | None, digest: str | None, success: bool, error: str | None = None) -> bool:
        """记录客户端同步确认；返回该 ACK 是否匹配当前目标版本。"""
        target = self.ws_sync_target.get(websocket, {})
        expected_version = target.get("version")
        expected_hash = target.get("hash")
        matched = bool(success and version == expected_version and digest == expected_hash)
        self.ws_sync_ack[websocket] = {
            "version": version,
            "hash": digest,
            "success": success,
            "error": error,
            "matched": matched,
            "timestamp": datetime.now().isoformat(),
        }
        if not matched:
            self.ws_status[websocket] = "unhealthy"
            logger.warning("同步ACK不匹配: expected=(%s,%s), actual=(%s,%s), success=%s, error=%s", expected_version, expected_hash, version, digest, success, error)
            return False

        self.ws_status[websocket] = "ready" if websocket in self.ws_to_sandbox else "synced"
        logger.info("同步ACK成功: user_id=%s, version=%s, status=%s", self.ws_to_user.get(websocket), version, self.ws_status[websocket])
        return True

    def get_user_status(self, user_id: str) -> dict[str, Any]:
        """返回用户本地沙箱连接状态，供工具层给出明确错误。"""
        connections = self.active_connections.get(user_id, [])
        if not connections:
            return {"connected": False, "ready": False, "status": "disconnected"}
        ws = connections[-1]
        return {
            "connected": True,
            "ready": self.ws_status.get(ws) == "ready",
            "status": self.ws_status.get(ws, "connected"),
            "sync_target": self.ws_sync_target.get(ws),
            "sync_ack": self.ws_sync_ack.get(ws),
            "sandbox_id": self.ws_to_sandbox.get(ws),
        }
        
    def is_sandbox_registered(self, sandbox_id: str) -> bool:
        """检查沙箱是否已注册"""
        return sandbox_id in self.sandbox_to_ws
        
    def get_stats(self) -> Dict:
        """获取统计信息"""
        return {
            "total_users": len(self.active_connections),
            "total_connections": sum(len(conns) for conns in self.active_connections.values()),
            "total_sandboxes": len(self.sandbox_to_ws),
            "users": {uid: len(conns) for uid, conns in self.active_connections.items()},
            "sandboxes": list(self.sandbox_to_ws.keys()),
            "statuses": {
                uid: self.get_user_status(uid)
                for uid in self.active_connections.keys()
            },
        }


# 全局连接管理器
manager = ConnectionManager()


# ========== 消息模型 ==========

class MCPToolCall(BaseModel):
    """MCP 工具调用请求"""
    type: str = "tool_call"
    id: str  # 请求 ID
    tool: str  # 工具名称
    params: dict = {}  # 参数


class MCPToolResult(BaseModel):
    """MCP 工具调用结果"""
    type: str = "tool_result"
    id: str  # 对应请求 ID
    result: dict = {}  # 结果


class Heartbeat(BaseModel):
    """心跳消息"""
    type: str = "heartbeat"
    timestamp: str


# ========== WebSocket 端点 ==========

@router.websocket("/ws/local-sandbox/connect")
async def websocket_local_sandbox(
    websocket: WebSocket,
    token: str = Query(None, description="JWT 鉴权 Token（可选）")
):
    """
    本地沙箱客户端 WebSocket 连接端点
    
    连接流程：
    1. 客户端携带 token 连接
    2. 服务端验证 token，获取 user_id
    3. 将连接加入连接池
    4. 监听客户端消息
    5. 断开时从连接池移除
    
    消息格式：
    - 心跳: {"type": "heartbeat", "timestamp": "..."}
    - 工具结果: {"type": "tool_result", "id": "...", "result": ...}
    """
    
    # 1. 鉴权验证
    # 生产环境强制要求token，开发环境可选
    import os
    REQUIRE_WS_AUTH = os.getenv("REQUIRE_WS_AUTH", "false").lower() == "true"
    
    user_id = None
    
    if REQUIRE_WS_AUTH and not token:
        # 生产环境无token，拒绝连接
        logger.warning("WebSocket连接被拒绝：缺少认证token")
        await websocket.close(code=1008, reason="Authentication required")
        return
    
    if token:
        try:
            from app.gateway.auth import decode_token
            
            # 验证 token 并获取用户信息
            payload = decode_token(token)
            if hasattr(payload, 'sub') and payload.sub:
                user_id = payload.sub
                logger.info(f"WebSocket 连接请求: user_id={user_id}")
            else:
                logger.warning("Token 无效：缺少 sub 字段")
                if REQUIRE_WS_AUTH:
                    await websocket.close(code=1008, reason="Invalid token: missing sub field")
                    return
                user_id = "anonymous"
            
        except Exception as e:
            logger.warning(f"Token 验证失败: {e}")
            if REQUIRE_WS_AUTH:
                await websocket.close(code=1008, reason=f"Invalid token: {str(e)}")
                return
            user_id = "anonymous"
    else:
        # 无token，使用匿名用户（仅开发环境）
        logger.info("WebSocket 连接请求: 无 token，使用匿名用户")
        user_id = "anonymous"
    
    # 2. 接受连接
    await manager.connect(websocket, user_id)
    
    # 启动自动推送后台任务（服务端 skills/agents 变更时主动推给客户端）
    ensure_sync_watchdog()
    
    sandbox_id = None
    
    try:
        # 3. 发送同步数据
        logger.info(f"准备发送同步数据给 user_id={user_id}")
        sync_data = await prepare_sync_data(user_id=user_id)
        await _send_sync(websocket, sync_data, user_id)
        logger.info(f"同步数据已发送: {len(sync_data['public_skills'])} skills, {len(sync_data['custom_skills'])} custom skills, {len(sync_data['custom_agents'])} agents")
        
        # 4. 发送欢迎消息
        await websocket.send_json({
            "type": "connected",
            "user_id": user_id,
            "timestamp": datetime.now().isoformat()
        })
        
        # 5. 监听消息
        while True:
            try:
                # 接收消息
                data = await websocket.receive_text()
                message = json.loads(data)
                
                msg_type = message.get("type")
                
                if msg_type == "heartbeat":
                    # 心跳消息，回复 pong
                    await websocket.send_json({
                        "type": "pong",
                        "timestamp": datetime.now().isoformat()
                    })
                    
                elif msg_type == "sandbox_ready":
                    # 沙箱注册消息
                    sandbox_id = message.get("sandbox_id")
                    sandbox_url = message.get("sandbox_url")  # Direct模式
                    
                    if sandbox_id:
                        # 注册沙箱（包含URL，如果有）
                        manager.register_sandbox(websocket, sandbox_id, sandbox_url)
                        
                        # 注册到 LocalSandboxManager
                        from app.gateway.local_sandbox_manager import LocalSandboxManager
                        await LocalSandboxManager.register(user_id, sandbox_id, websocket)
                        
                        await websocket.send_json({
                            "type": "sandbox_registered",
                            "sandbox_id": sandbox_id,
                            "timestamp": datetime.now().isoformat()
                        })
                        
                        # 如果是Direct模式，记录日志
                        if sandbox_url:
                            logger.info(f"[DIRECT] 沙箱URL注册成功: user_id={user_id}, url={sandbox_url}")
                    else:
                        logger.warning("sandbox_ready 消息缺少 sandbox_id")

                elif msg_type == "sync_ack":
                    version = message.get("sync_version")
                    digest = message.get("sync_hash")
                    success = bool(message.get("success"))
                    error = message.get("error")
                    matched = manager.mark_sync_ack(websocket, version, digest, success, error)
                    await websocket.send_json({
                        "type": "sync_ack_received",
                        "sync_version": version,
                        "matched": matched,
                        "status": manager.ws_status.get(websocket),
                        "timestamp": datetime.now().isoformat(),
                    })
                        
                elif msg_type == "tool_result":
                    # 工具执行结果
                    request_id = message.get("id")
                    result = message.get("result")
                    error = message.get("error")
                    
                    # 大文件传输优化：检查结果大小
                    MAX_RESULT_SIZE = 10 * 1024 * 1024  # 10MB
                    if result and isinstance(result, str) and len(result) > MAX_RESULT_SIZE:
                        logger.warning(f"大文件传输: id={request_id}, size={len(result)/1024/1024:.2f}MB")
                    
                    logger.info(f"收到工具结果: id={request_id}, user_id={user_id}, has_error={error is not None}")
                    
                    # 设置结果并触发Event（线程安全）
                    result_data = {"error": error} if error else result
                    found = await result_manager.set_result(request_id, result_data, has_error=error is not None)
                    
                    if not found:
                        # 没有对应的等待请求，可能是超时后返回的结果
                        logger.warning(f"未找到对应的等待请求: id={request_id}")
                    
                    # 通知 LocalSandboxManager（用于LocalSandboxManager.send_tool_call）
                    from app.gateway.local_sandbox_manager import LocalSandboxManager
                    LocalSandboxManager.handle_tool_result(request_id, result, error)
                    
                else:
                    logger.warning(f"未知消息类型: {msg_type}")
                    
            except WebSocketDisconnect:
                logger.info(f"客户端主动断开: user_id={user_id}")
                break
                
            except json.JSONDecodeError as e:
                logger.error(f"消息解析失败: {e}")
                await websocket.send_json({
                    "type": "error",
                    "message": "Invalid JSON"
                })
                
            except Exception as e:
                logger.error(f"消息处理异常: {e}", exc_info=True)
                break
                
    finally:
        # 5. 断开连接，清理资源
        manager.disconnect(websocket)
        
        # 从 LocalSandboxManager 注销
        if sandbox_id:
            from app.gateway.local_sandbox_manager import LocalSandboxManager
            await LocalSandboxManager.unregister(user_id, sandbox_id)


# ========== 工具调用接口 ==========

class ResultManager:
    """线程安全的结果管理器（使用asyncio.Lock保护并发访问）"""
    
    def __init__(self):
        self._lock = asyncio.Lock()
        self._events: Dict[str, asyncio.Event] = {}
        self._data: Dict[str, Any] = {}
        self._timestamps: Dict[str, float] = {}
    
    async def create_request(self, request_id: str) -> asyncio.Event:
        """创建等待请求，返回Event用于等待结果"""
        async with self._lock:
            event = asyncio.Event()
            self._events[request_id] = event
            self._timestamps[request_id] = time.time()
            return event
    
    async def set_result(self, request_id: str, result: Any, has_error: bool = False):
        """设置结果并触发Event"""
        async with self._lock:
            if request_id in self._events:
                self._data[request_id] = result
                self._events[request_id].set()
                return True
            return False
    
    async def get_result(self, request_id: str) -> Any:
        """获取并移除结果"""
        async with self._lock:
            return self._data.pop(request_id, None)
    
    async def cleanup_request(self, request_id: str):
        """清理请求资源"""
        async with self._lock:
            self._events.pop(request_id, None)
            self._data.pop(request_id, None)
            self._timestamps.pop(request_id, None)
    
    async def get_stale_requests(self, threshold_seconds: float) -> list[str]:
        """获取超时的请求ID列表"""
        async with self._lock:
            current_time = time.time()
            return [
                req_id for req_id, timestamp in self._timestamps.items()
                if current_time - timestamp > threshold_seconds
            ]
    
    async def cleanup_stale_requests(self, threshold_seconds: float) -> int:
        """清理超时请求，返回清理数量"""
        stale_ids = await self.get_stale_requests(threshold_seconds)
        async with self._lock:
            for req_id in stale_ids:
                self._events.pop(req_id, None)
                self._data.pop(req_id, None)
                self._timestamps.pop(req_id, None)
        return len(stale_ids)
    
    async def get_pending_count(self) -> int:
        """获取等待中的请求数量"""
        async with self._lock:
            return len(self._events)


# 全局结果管理器（线程安全）
result_manager = ResultManager()


async def call_local_tool(
    user_id: str,
    tool_name: str,
    params: dict,
    request_id: str,
    timeout: float = 30.0
) -> any:
    """
    调用用户的本地沙箱工具
    
    Args:
        user_id: 用户 ID
        tool_name: 工具名称（如 execute_command, read_file）
        params: 工具参数
        request_id: 请求 ID（用于匹配结果）
        timeout: 超时时间（秒）
        
    Returns:
        工具执行结果
        
    Raises:
        RuntimeError: 用户离线
        TimeoutError: 执行超时
    """
    websocket = manager.get_ready_connection(user_id)
    
    if not websocket:
        status = manager.get_user_status(user_id)
        raise RuntimeError(f"本地沙箱未就绪，无法调用工具 {tool_name}: {status}")
    
    # 创建等待请求（线程安全）
    event = await result_manager.create_request(request_id)
    
    try:
        # 发送工具调用请求
        await websocket.send_json({
            "type": "tool_call",
            "id": request_id,
            "tool": tool_name,
            "params": params
        })
        
        logger.info(f"下发工具调用: user_id={user_id}, tool={tool_name}, id={request_id}")
        
        # 等待结果（零CPU开销）
        await asyncio.wait_for(event.wait(), timeout=timeout)
        
        # 获取结果（线程安全）
        result = await result_manager.get_result(request_id)
        logger.info(f"收到工具结果: id={request_id}")
        return result
        
    except asyncio.TimeoutError:
        logger.warning(f"工具调用超时: tool={tool_name}, id={request_id}")
        raise TimeoutError(f"工具调用超时: {tool_name}")
        
    finally:
        # 清理资源（线程安全）
        await result_manager.cleanup_request(request_id)


# ========== 管理 API ==========

@router.get("/ws/local-sandbox/status")
async def get_connection_status():
    """获取连接状态（管理员接口）"""
    stats = manager.get_stats()
    stats["pending_requests"] = await result_manager.get_pending_count()
    return stats


@router.get("/ws/local-sandbox/users/{user_id}/connected")
async def check_user_connected(user_id: str):
    """检查用户是否在线"""
    return {
        "user_id": user_id,
        "connected": manager.is_connected(user_id),
        "connection_count": len(manager.active_connections.get(user_id, []))
    }


# ========== 后台清理任务 ==========

async def cleanup_stale_results():
    """
    定期清理超时的结果数据，防止内存泄漏
    
    每5分钟清理一次超过5分钟的结果
    """
    while True:
        try:
            await asyncio.sleep(300)  # 每5分钟清理一次
            
            stale_threshold = 300  # 5分钟
            
            # 清理超时结果（线程安全）
            cleaned_count = await result_manager.cleanup_stale_requests(stale_threshold)
            
            if cleaned_count > 0:
                logger.info(f"清理了 {cleaned_count} 个超时结果")
                
        except Exception as e:
            logger.error(f"清理任务异常: {e}", exc_info=True)


def start_cleanup_task():
    """启动清理任务"""
    try:
        loop = asyncio.get_event_loop()
        loop.create_task(cleanup_stale_results())
        logger.info("启动结果清理任务")
    except Exception as e:
        logger.error(f"启动清理任务失败: {e}")


# 在模块加载时启动清理任务
try:
    start_cleanup_task()
except Exception as e:
    logger.warning(f"无法启动清理任务: {e}")
