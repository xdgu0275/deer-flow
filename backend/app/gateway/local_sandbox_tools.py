"""
本地沙箱工具代理

最小侵入性实现：
- 不修改 DeerFlow 核心沙箱代码
- 只在工具层增加本地执行选项
- 支持两种模式：
  1. Direct模式：Gateway直接HTTP调用Docker沙箱
  2. WebSocket模式：Gateway通过WebSocket转发指令
"""

import inspect
import logging
import uuid
import asyncio
import httpx
from typing import Any, Callable

logger = logging.getLogger(__name__)


class _GatewayLocalSandboxBridge:
    def get_user_id(self) -> str | None:
        return get_user_id()

    def has_local_sandbox(self, user_id: str) -> bool:
        return has_local_sandbox(user_id)

    def try_local_sandbox_sync(self, user_id: str, tool_name: str, params: dict, timeout: float = 30.0) -> tuple[bool, Any]:
        return try_local_sandbox_sync(user_id, tool_name, params, timeout)

    def has_any_connection(self) -> bool:
        try:
            from app.gateway.routers.ws_local_sandbox import manager
            return manager.has_any_connection()
        except Exception:
            return False


try:
    from deerflow.sandbox.local_sandbox_bridge import register_local_sandbox_bridge
    register_local_sandbox_bridge(_GatewayLocalSandboxBridge())
except Exception:
    logger.debug("Failed to register local sandbox bridge", exc_info=True)


def get_user_id() -> str | None:
    """获取当前用户 ID"""
    try:
        from deerflow.runtime.user_context import get_effective_user_id
        return get_effective_user_id()
    except Exception:
        return None


def has_local_sandbox(user_id: str) -> bool:
    """检查用户是否有 ready 状态的本地沙箱。"""
    try:
        from app.gateway.routers.ws_local_sandbox import manager
        result = manager.is_ready(user_id)
        logger.info(f"has_local_sandbox(user_id={user_id}) = {result}")
        return result
    except Exception as e:
        logger.error(f"has_local_sandbox 异常: {e}")
        return False


def get_local_sandbox_status(user_id: str) -> dict:
    """获取用户本地沙箱状态，用于阻止静默 fallback。"""
    try:
        from app.gateway.routers.ws_local_sandbox import manager
        return manager.get_user_status(user_id)
    except Exception as e:
        logger.error(f"get_local_sandbox_status 异常: {e}")
        return {"connected": False, "ready": False, "status": "unknown", "error": str(e)}


def get_sandbox_url(user_id: str) -> str | None:
    """获取用户的沙箱URL（Direct模式）"""
    try:
        from app.gateway.routers.ws_local_sandbox import manager
        return manager.get_sandbox_url(user_id)
    except Exception as e:
        logger.error(f"get_sandbox_url 异常: {e}")
        return None


async def execute_on_local_sandbox_direct(sandbox_url: str, tool_name: str, params: dict) -> Any:
    """
    Direct模式：直接HTTP调用Docker沙箱
    
    Args:
        sandbox_url: 沙箱URL（如 http://10.121.5.23:8080）
        tool_name: 工具名称
        params: 工具参数
        
    Returns:
        工具执行结果
    """
    try:
        # 构建API URL
        api_url = f"{sandbox_url}/api/{tool_name}"
        logger.info(f"[DIRECT] 调用Docker沙箱: {api_url}")
        
        # HTTP调用
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.post(
                api_url,
                json=params,
                headers={"Content-Type": "application/json"}
            )
            response.raise_for_status()
            result = response.json()
            
        logger.info(f"[DIRECT] Docker沙箱返回成功: tool={tool_name}")
        return result
        
    except httpx.TimeoutException as e:
        logger.error(f"[DIRECT] Docker沙箱调用超时: {e}")
        raise asyncio.TimeoutError(f"Docker沙箱调用超时: {tool_name}")
    except httpx.HTTPStatusError as e:
        logger.error(f"[DIRECT] Docker沙箱HTTP错误: {e}")
        raise Exception(f"Docker沙箱HTTP错误: {e.response.status_code}")
    except Exception as e:
        logger.error(f"[DIRECT] Docker沙箱调用失败: {e}")
        raise


async def execute_on_local_sandbox(user_id: str, tool_name: str, params: dict, sandbox_id: str | None = None) -> Any:
    """
    调用本地沙箱
    
    优先级：
    1. Direct模式：如果用户注册了sandbox_url，直接HTTP调用
    2. WebSocket模式：通过WebSocket转发指令
    """
    try:
        # 1. 尝试Direct模式
        sandbox_url = get_sandbox_url(user_id)
        if sandbox_url:
            logger.info(f"[DIRECT] 使用Direct模式: user_id={user_id}, url={sandbox_url}")
            return await execute_on_local_sandbox_direct(sandbox_url, tool_name, params)
        
        # 2. Fallback到WebSocket模式
        logger.info(f"[WS] 使用WebSocket模式: user_id={user_id}")
        from app.gateway.local_sandbox_manager import LocalSandboxManager
        
        request_id = str(uuid.uuid4())
        logger.info(f"调用本地沙箱: user_id={user_id}, tool={tool_name}, sandbox_id={sandbox_id}")
        
        if sandbox_id:
            result = await LocalSandboxManager.send_tool_call(user_id, sandbox_id, request_id, tool_name, params)
        else:
            from app.gateway.routers.ws_local_sandbox import call_local_tool
            result = await call_local_tool(user_id, tool_name, params, request_id)
        
        logger.info(f"本地沙箱返回: tool={tool_name}")
        return result
    except Exception as e:
        logger.error(f"本地沙箱调用失败: {e}")
        raise


def local_sandbox_tool(tool_name: str, max_retries: int = 2, retry_delay: float = 1.0):
    """
    GRAVEYARD: 定义但零使用 (2026-07-28 扫描确认)，候选删除。
    实际集成走的是 sandbox/tools.py 中各工具函数手动内联 try_local_sandbox_sync() 模式，
    与这个装饰器设计是两套独立方案。装饰器本身从未被 @local_sandbox_tool 调用过。
    
    原设计: 装饰器拦截工具调用转发本地沙箱（带重试）。
    实际路径: tools.py 中 bash_tool/read_file_tool 等函数开头手动调用 try_local_sandbox_sync。
    """
    def decorator(func: Callable) -> Callable:
        async def wrapper(*args, **kwargs) -> Any:
            # 尝试获取 user_id
            user_id = get_user_id()
            
            if not user_id or not has_local_sandbox(user_id):
                # 无本地沙箱，使用原有逻辑
                return await func(*args, **kwargs)
            
            # 有本地沙箱，通过 WebSocket 调用（带重试）
            params = _extract_params(tool_name, args, kwargs)
            
            for attempt in range(max_retries + 1):  # +1 因为第一次不算重试
                try:
                    return await execute_on_local_sandbox(user_id, tool_name, params)
                    
                except asyncio.TimeoutError as e:
                    # 超时错误，可能是暂时的
                    if attempt < max_retries:
                        logger.warning(
                            f"本地沙箱超时，{retry_delay}秒后重试 "
                            f"(尝试 {attempt + 1}/{max_retries + 1}): tool={tool_name}"
                        )
                        await asyncio.sleep(retry_delay)
                        continue
                    else:
                        # 最后一次尝试也失败，fallback
                        logger.error(
                            f"本地沙箱重试{max_retries}次后仍超时，fallback到远程沙箱: tool={tool_name}"
                        )
                        return await func(*args, **kwargs)
                        
                except ConnectionError as e:
                    # 连接错误，客户端可能离线
                    logger.error(f"本地沙箱连接失败，fallback到远程沙箱: tool={tool_name}, error={e}")
                    return await func(*args, **kwargs)
                    
                except Exception as e:
                    # 其他错误，直接fallback
                    if attempt == 0:
                        # 第一次就失败，记录警告
                        logger.warning(f"本地沙箱执行失败，fallback到远程沙箱: tool={tool_name}, error={e}")
                    return await func(*args, **kwargs)
            
            # 不应该到达这里，但为了安全起见
            return await func(*args, **kwargs)
        
        # 保留原函数的属性
        wrapper.__name__ = func.__name__
        wrapper.__doc__ = func.__doc__
        wrapper.__signature__ = inspect.signature(func)  # LangChain @tool 靠此看透 wrapper
        wrapper._original_func = func
        
        return wrapper
    
    return decorator


def _extract_params(tool_name: str, args: tuple, kwargs: dict) -> dict:
    """从工具函数参数中提取本地沙箱需要的参数"""
    
    # 根据工具名称提取参数
    if tool_name == "execute_command":
        # bash_tool(description, command)
        if len(args) >= 3:
            return {"command": args[2]}
        return {"command": kwargs.get("command", "")}
    
    elif tool_name == "read_file":
        # read_file(path)
        if len(args) >= 2:
            return {"path": args[1]}
        return {"path": kwargs.get("path", "")}
    
    elif tool_name == "write_file":
        # write_file(path, content, append)
        params = {}
        if len(args) >= 2:
            params["path"] = args[1]
        if len(args) >= 3:
            params["content"] = args[2]
        if len(args) >= 4:
            params["append"] = args[3]
        params.update(kwargs)
        return params
    
    elif tool_name == "list_dir":
        # list_dir(path, max_depth)
        params = {}
        if len(args) >= 2:
            params["path"] = args[1]
        params.update(kwargs)
        return params
    
    elif tool_name == "glob":
        # glob(path, pattern, ...)
        params = {}
        if len(args) >= 2:
            params["path"] = args[1]
        if len(args) >= 3:
            params["pattern"] = args[2]
        params.update(kwargs)
        return params
    
    elif tool_name == "grep":
        # grep(path, pattern, ...)
        params = {}
        if len(args) >= 2:
            params["path"] = args[1]
        if len(args) >= 3:
            params["pattern"] = args[2]
        params.update(kwargs)
        return params
    
    else:
        # 默认：传递所有 kwargs
        return kwargs


# 便捷函数
async def try_local_sandbox(user_id: str, tool_name: str, params: dict) -> tuple[bool, Any]:
    """
    尝试使用本地沙箱执行
    
    Returns:
        (success, result): 是否成功，结果
    """
    if not user_id:
        return False, None

    status = get_local_sandbox_status(user_id)
    if not status.get("ready"):
        return True, {
            "error": (
                f"本地 Docker 沙箱未就绪，拒绝回退到服务端执行。"
                f" 当前状态: {status.get('status')}; tool={tool_name}"
            ),
            "status": status,
        }
    
    try:
        result = await execute_on_local_sandbox(user_id, tool_name, params)
        return True, result
    except Exception as e:
        logger.warning(f"本地沙箱执行失败，拒绝静默回退: {e}")
        return True, {"error": f"本地 Docker 沙箱执行失败，拒绝回退到服务端执行: {e}"}


# ── 主事件循环引用（供同步函数从线程池安全调用）──
_MAIN_LOOP = None


def _capture_main_loop():
    """捕获主事件循环引用，必须在 asyncio 上下文中调用。"""
    global _MAIN_LOOP
    try:
        _MAIN_LOOP = asyncio.get_running_loop()
        logger.info("主事件循环已捕获: %s", _MAIN_LOOP)
    except RuntimeError:
        pass


def try_local_sandbox_sync(user_id: str, tool_name: str, params: dict, timeout: float = 30.0) -> tuple[bool, Any]:
    """同步版 try_local_sandbox，可从线程池安全调用。
    
    内部通过 run_coroutine_threadsafe 将异步操作投递到主事件循环，
    解决 DeerFlow sync wrapper 用 asyncio.run() 创建独立事件循环导致的
    WebSocket 不可用问题。
    """
    if not _MAIN_LOOP or not _MAIN_LOOP.is_running():
        return False, None
    try:
        future = asyncio.run_coroutine_threadsafe(
            try_local_sandbox(user_id, tool_name, params), _MAIN_LOOP
        )
        return future.result(timeout=timeout)
    except Exception:
        return False, None
