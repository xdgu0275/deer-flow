"""
本地沙箱连接管理器

维护 WebSocket 连接池，支持动态切换本地沙箱和云端沙箱。
"""

import asyncio
from typing import Dict, Optional, Any, Callable, Tuple
from fastapi import WebSocket
import logging

logger = logging.getLogger(__name__)


class LocalSandboxManager:
    """
    本地沙箱连接管理器（单例模式）

    维护 user_id:sandbox_id -> WebSocket 的映射
    """

    _instance = None
    _connections: Dict[str, WebSocket] = {}
    _locks: Dict[str, asyncio.Lock] = {}
    _pending_callbacks: Dict[str, Tuple[Callable, Callable]] = {}

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    @classmethod
    def _get_key(cls, user_id: str, sandbox_id: str) -> str:
        """生成连接键"""
        return f"{user_id}:{sandbox_id}"

    @classmethod
    async def register(cls, user_id: str, sandbox_id: str, websocket: WebSocket):
        """注册 WebSocket 连接"""
        key = cls._get_key(user_id, sandbox_id)
        cls._connections[key] = websocket

        if key not in cls._locks:
            cls._locks[key] = asyncio.Lock()

        logger.info(f"本地沙箱连接已注册: {key}")

    @classmethod
    async def unregister(cls, user_id: str, sandbox_id: str):
        """注销 WebSocket 连接"""
        key = cls._get_key(user_id, sandbox_id)

        if key in cls._connections:
            del cls._connections[key]
            logger.info(f"本地沙箱连接已注销: {key}")

        if key in cls._locks:
            del cls._locks[key]

    @classmethod
    def get_active(cls, user_id: str, sandbox_id: str) -> Optional[WebSocket]:
        """获取活跃的 WebSocket 连接"""
        key = cls._get_key(user_id, sandbox_id)
        return cls._connections.get(key)

    @classmethod
    def is_connected(cls, user_id: str, sandbox_id: str) -> bool:
        """检查是否有活跃连接"""
        key = cls._get_key(user_id, sandbox_id)
        return key in cls._connections

    @classmethod
    def has_any_connection(cls) -> bool:
        """检查是否有任意活跃连接"""
        return len(cls._connections) > 0

    @classmethod
    async def send_tool_call(cls, user_id: str, sandbox_id: str, request_id: str, tool_name: str, params: dict, timeout: float = 30.0) -> Any:
        """
        发送工具调用请求并等待结果

        Args:
            user_id: 用户 ID
            sandbox_id: 沙箱 ID
            request_id: 请求 ID
            tool_name: 工具名称
            params: 工具参数
            timeout: 超时时间（秒）

        Returns:
            工具执行结果

        Raises:
            Exception: 如果没有连接、发送失败或超时
        """
        key = cls._get_key(user_id, sandbox_id)

        websocket = cls._connections.get(key)
        if not websocket:
            raise Exception(f"本地沙箱未连接: {key}")

        # 创建事件和结果容器
        result_event = asyncio.Event()
        result_container = {"result": None, "error": None, "completed": False}

        def on_result(result):
            """成功回调"""
            result_container["result"] = result
            result_container["completed"] = True
            result_event.set()

        def on_error(error):
            """错误回调"""
            result_container["error"] = error
            result_container["completed"] = True
            result_event.set()

        # 存储回调
        cls._pending_callbacks[request_id] = (on_result, on_error)

        try:
            # 发送工具调用请求
            await websocket.send_json({
                "type": "tool_call",
                "id": request_id,
                "tool": tool_name,
                "params": params
            })

            logger.info(f"发送工具调用: {key}, tool={tool_name}, id={request_id}")

            # 等待结果
            await asyncio.wait_for(result_event.wait(), timeout=timeout)

            # 检查是否有错误
            if result_container["error"]:
                raise Exception(result_container["error"])

            return result_container["result"]

        except asyncio.TimeoutError:
            logger.error(f"工具调用超时: {key}, tool={tool_name}, id={request_id}")
            raise TimeoutError(f"工具调用超时: {tool_name}")
        except Exception as e:
            logger.error(f"工具调用失败: {key}, tool={tool_name}, error={e}")
            raise
        finally:
            # 清理回调
            if request_id in cls._pending_callbacks:
                del cls._pending_callbacks[request_id]

    @classmethod
    def handle_tool_result(cls, request_id: str, result: Any, error: Optional[str] = None):
        """
        处理工具执行结果

        Args:
            request_id: 请求 ID
            result: 执行结果
            error: 错误信息（如果有）
        """
        callbacks = cls._pending_callbacks.get(request_id)
        if callbacks:
            on_result, on_error = callbacks
            if error:
                on_error(error)
            else:
                on_result(result)
            logger.info(f"工具结果已处理: id={request_id}")
        else:
            logger.warning(f"未找到对应的请求: id={request_id}")
