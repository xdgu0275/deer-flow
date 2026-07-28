"""
测试端点：测试本地沙箱调用

访问：http://localhost:2026/test/local-sandbox
"""

from fastapi import APIRouter, Depends, Query, Body
from typing import Any, Optional
from pydantic import BaseModel

router = APIRouter(prefix="/test", tags=["test"])


class ToolCallRequest(BaseModel):
    """工具调用请求"""
    tool_name: str
    params: dict = {}


@router.get("/local-sandbox")
async def test_local_sandbox() -> dict[str, Any]:
    """测试本地沙箱"""
    from app.gateway.routers.ws_local_sandbox import manager
    from app.gateway.local_sandbox_tools import try_local_sandbox, get_user_id
    
    # 1. 检查连接状态
    stats = manager.get_stats()
    
    result = {
        "status": "testing",
        "connections": stats,
        "test_result": None
    }
    
    # 2. 如果有连接，测试工具调用
    if stats.get('total_sandboxes', 0) > 0:
        users = stats.get('users', {})
        if users:
            user_id = list(users.keys())[0]
            
            # 测试 execute_command
            success, output = await try_local_sandbox(
                user_id,
                "execute_command",
                {"command": "echo 'Hello from DeerFlow!'"}
            )
            
            result["test_result"] = {
                "user_id": user_id,
                "success": success,
                "output": output
            }
    
    return result


@router.post("/local-sandbox/call")
async def call_local_sandbox_tool(request: ToolCallRequest) -> dict[str, Any]:
    """调用本地沙箱工具（动态）
    
    Args:
        request: 工具调用请求
            - tool_name: 工具名称（execute_command, read_file, write_file等）
            - params: 工具参数
    
    Returns:
        调用结果
    """
    from app.gateway.routers.ws_local_sandbox import manager
    from app.gateway.local_sandbox_tools import try_local_sandbox
    
    # 1. 检查连接状态
    stats = manager.get_stats()
    
    if stats.get('total_sandboxes', 0) == 0:
        return {
            "success": False,
            "error": "No sandbox connected",
            "connections": stats
        }
    
    # 2. 获取用户ID（选择有连接的用户）
    users = stats.get('users', {})
    if not users:
        return {
            "success": False,
            "error": "No user connected",
            "connections": stats
        }
    
    # 选择有连接的用户（连接数>0）
    user_id = None
    for uid, count in users.items():
        if count > 0:
            user_id = uid
            break
    
    if not user_id:
        user_id = list(users.keys())[0]
    
    # 3. 调用工具
    success, output = await try_local_sandbox(
        user_id,
        request.tool_name,
        request.params
    )
    
    return {
        "success": success,
        "user_id": user_id,
        "tool_name": request.tool_name,
        "params": request.params,
        "output": output
    }