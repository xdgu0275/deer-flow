from .tools import get_available_tools

__all__ = ["get_available_tools", "create_skill", "edit_skill", "delete_skill"]


def __getattr__(name: str):
    if name in {"create_skill", "edit_skill", "delete_skill"}:
        from .skill_manage_tool import create_skill, edit_skill, delete_skill

        return {"create_skill": create_skill, "edit_skill": edit_skill, "delete_skill": delete_skill}[name]
    raise AttributeError(name)
