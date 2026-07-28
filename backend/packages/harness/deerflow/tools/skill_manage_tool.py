"""Tools for creating and evolving custom skills.

Mirrors ``setup_agent`` in design: a single call with **required** content —
LLM always provides the full SKILL.md in one shot.  Integration with the
storage layer ensures security scanning, frontmatter validation, history
recording, and prompt-cache refresh happen on every write.
"""

from __future__ import annotations

import logging
from typing import Any

from langchain_core.messages import ToolMessage
from langchain_core.tools import tool
from langgraph.types import Command

from deerflow.agents.lead_agent.prompt import refresh_skills_system_prompt_cache_async
from deerflow.runtime.user_context import resolve_runtime_user_id
from deerflow.skills.security_scanner import scan_skill_content
from deerflow.skills.storage import get_or_new_skill_storage
from deerflow.skills.storage.skill_storage import SKILL_MD_FILE, SkillStorage
from deerflow.tools.types import Runtime

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _get_thread_id(runtime: Runtime | None) -> str | None:
    if runtime is None:
        return None
    if runtime.context and runtime.context.get("thread_id"):
        return runtime.context.get("thread_id")
    return runtime.config.get("configurable", {}).get("thread_id")


def _history_record(
    *,
    action: str,
    file_path: str,
    prev_content: str | None,
    new_content: str | None,
    thread_id: str | None,
    scanner: dict[str, Any],
) -> dict[str, Any]:
    return {
        "action": action,
        "author": "agent",
        "thread_id": thread_id,
        "file_path": file_path,
        "prev_content": prev_content,
        "new_content": new_content,
        "scanner": scanner,
    }


def _err(tool_call_id: str, msg: str) -> Command:
    return Command(update={"messages": [ToolMessage(content=msg, tool_call_id=tool_call_id)]})


async def _scan_or_raise(content: str, *, location: str) -> dict[str, str]:
    result = await scan_skill_content(content, executable=False, location=location)
    if result.decision == "block":
        raise ValueError(f"Security scan blocked the write: {result.reason}")
    return {"decision": result.decision, "reason": result.reason}


# ---------------------------------------------------------------------------
# tools
# ---------------------------------------------------------------------------

@tool(parse_docstring=True)
async def create_skill(
    name: str,
    content: str,
    runtime: Runtime,
) -> Command:
    """Create a new custom skill on the server.

    Use this to create a reusable skill that teaches the AI how to handle
    specific types of requests. The content must be Markdown with YAML
    frontmatter (``---`` lines at top and bottom) containing at least
    ``name`` and ``description`` fields.

    Do NOT use write_file to write to /mnt/skills/custom/ — skills created
    that way are NOT persisted on the server.

    Args:
        name: Skill name in hyphen-case (e.g. "hello", "code-review").
        content: Full SKILL.md content including YAML frontmatter.
    """
    tool_call_id = runtime.tool_call_id

    if not name or not name.strip():
        return _err(tool_call_id, "Error: name is required.")
    if not content or not content.strip():
        return _err(tool_call_id, "Error: content is required. Provide the full SKILL.md content with YAML frontmatter (--- at top and bottom).")

    try:
        name = SkillStorage.validate_skill_name(name)
    except ValueError as e:
        return _err(tool_call_id, f"Error: invalid skill name '{name}': {e}")

    user_id = resolve_runtime_user_id(runtime)
    thread_id = _get_thread_id(runtime)
    storage = get_or_new_skill_storage(user_id=str(user_id))

    if storage.custom_skill_exists(name):
        return _err(tool_call_id, f"Error: skill '{name}' already exists. Use edit_skill to update it.")

    try:
        storage.validate_skill_markdown_content(name, content)
    except ValueError as e:
        return _err(tool_call_id, f"Error: invalid SKILL.md content: {e}")

    try:
        scan = await _scan_or_raise(content, location=f"{name}/{SKILL_MD_FILE}")
    except ValueError as e:
        return _err(tool_call_id, f"Error: {e}")

    try:
        storage.write_custom_skill(name, SKILL_MD_FILE, content)
        storage.append_history(
            name,
            _history_record(
                action="create",
                file_path=SKILL_MD_FILE,
                prev_content=None,
                new_content=content,
                thread_id=thread_id,
                scanner=scan,
            ),
        )
        await refresh_skills_system_prompt_cache_async()

        logger.info("[create_skill] Created skill '%s' (user=%s)", name, user_id)
        return Command(update={"messages": [ToolMessage(
            content=f"Skill '{name}' created successfully.",
            tool_call_id=tool_call_id,
        )]})
    except Exception as e:
        logger.error("[create_skill] Failed: %s", e, exc_info=True)
        return _err(tool_call_id, f"Error creating skill '{name}': {e}")


@tool(parse_docstring=True)
async def edit_skill(
    name: str,
    content: str,
    runtime: Runtime,
) -> Command:
    """Edit an existing custom skill's SKILL.md.

    Replaces the entire SKILL.md with the new content. The content must be
    Markdown with YAML frontmatter.

    Args:
        name: Name of the skill to edit.
        content: New full SKILL.md content.
    """
    tool_call_id = runtime.tool_call_id

    if not content or not content.strip():
        return _err(tool_call_id, "Error: content is required. Provide the new SKILL.md content.")

    try:
        name = SkillStorage.validate_skill_name(name)
    except ValueError as e:
        return _err(tool_call_id, f"Error: invalid skill name '{name}': {e}")

    user_id = resolve_runtime_user_id(runtime)
    thread_id = _get_thread_id(runtime)
    storage = get_or_new_skill_storage(user_id=str(user_id))

    try:
        storage.ensure_custom_skill_is_editable(name)
    except ValueError as e:
        return _err(tool_call_id, f"Error: {e}")
    except FileNotFoundError:
        return _err(tool_call_id, f"Error: skill '{name}' does not exist. Use create_skill first.")

    try:
        storage.validate_skill_markdown_content(name, content)
    except ValueError as e:
        return _err(tool_call_id, f"Error: invalid SKILL.md content: {e}")

    try:
        scan = await _scan_or_raise(content, location=f"{name}/{SKILL_MD_FILE}")
    except ValueError as e:
        return _err(tool_call_id, f"Error: {e}")

    try:
        skill_file = storage.get_custom_skill_file(name)
        prev_content = skill_file.read_text(encoding="utf-8")
        storage.write_custom_skill(name, SKILL_MD_FILE, content)
        storage.append_history(
            name,
            _history_record(
                action="edit",
                file_path=SKILL_MD_FILE,
                prev_content=prev_content,
                new_content=content,
                thread_id=thread_id,
                scanner=scan,
            ),
        )
        await refresh_skills_system_prompt_cache_async()

        logger.info("[edit_skill] Updated skill '%s' (user=%s)", name, user_id)
        return Command(update={"messages": [ToolMessage(
            content=f"Skill '{name}' updated successfully.",
            tool_call_id=tool_call_id,
        )]})
    except Exception as e:
        logger.error("[edit_skill] Failed: %s", e, exc_info=True)
        return _err(tool_call_id, f"Error updating skill '{name}': {e}")


@tool(parse_docstring=True)
async def delete_skill(
    name: str,
    runtime: Runtime,
) -> Command:
    """Delete a custom skill from the server.

    Args:
        name: Name of the skill to delete.
    """
    tool_call_id = runtime.tool_call_id

    try:
        name = SkillStorage.validate_skill_name(name)
    except ValueError as e:
        return _err(tool_call_id, f"Error: invalid skill name '{name}': {e}")

    user_id = resolve_runtime_user_id(runtime)
    thread_id = _get_thread_id(runtime)
    storage = get_or_new_skill_storage(user_id=str(user_id))

    try:
        storage.ensure_custom_skill_is_editable(name)
    except ValueError as e:
        return _err(tool_call_id, f"Error: {e}")
    except FileNotFoundError:
        return _err(tool_call_id, f"Error: skill '{name}' does not exist.")

    try:
        storage.delete_custom_skill(
            name,
            history_meta=_history_record(
                action="delete",
                file_path=SKILL_MD_FILE,
                prev_content=None,
                new_content=None,
                thread_id=thread_id,
                scanner={"decision": "allow", "reason": "Deletion requested."},
            ),
        )
        await refresh_skills_system_prompt_cache_async()

        logger.info("[delete_skill] Deleted skill '%s' (user=%s)", name, user_id)
        return Command(update={"messages": [ToolMessage(
            content=f"Skill '{name}' deleted successfully.",
            tool_call_id=tool_call_id,
        )]})
    except Exception as e:
        logger.error("[delete_skill] Failed: %s", e, exc_info=True)
        return _err(tool_call_id, f"Error deleting skill '{name}': {e}")
