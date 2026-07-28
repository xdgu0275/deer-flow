import importlib
from types import SimpleNamespace
from unittest.mock import MagicMock

import anyio
import pytest

mod = importlib.import_module("deerflow.tools.skill_manage_tool")


def _skill_content(name: str, description: str = "Demo skill") -> str:
    return f"---\nname: {name}\ndescription: {description}\n---\n\n# {name}\n"


async def _allow_scan_result(*_args, **_kwargs):
    from deerflow.skills.security_scanner import ScanResult

    return ScanResult(decision="allow", reason="ok")


async def _block_scan_result(*_args, **_kwargs):
    from deerflow.skills.security_scanner import ScanResult

    return ScanResult(decision="block", reason="malicious content")


def _make_runtime(thread_id: str = "thread-1") -> MagicMock:
    rt = MagicMock()
    rt.tool_call_id = "call-1"
    rt.context = {"thread_id": thread_id}
    rt.config = {"configurable": {"thread_id": thread_id}}
    return rt


def _setup_config_and_storage(monkeypatch, tmp_path, user_id: str = "default-user"):
    """Create a per-test config and fresh storage scoped to *tmp_path*."""
    skills_root = tmp_path / "skills"
    (skills_root / "custom").mkdir(parents=True)
    config = SimpleNamespace(
        skills=SimpleNamespace(
            get_skills_path=lambda: skills_root,
            container_path="/mnt/skills",
            use="deerflow.skills.storage.local_skill_storage:LocalSkillStorage",
        ),
        skill_evolution=SimpleNamespace(enabled=True, moderation_model_name=None),
    )
    monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)
    monkeypatch.setattr("deerflow.skills.security_scanner.get_app_config", lambda: config)
    monkeypatch.setattr(mod, "resolve_runtime_user_id", lambda _rt: user_id)

    # Make get_paths() return per-user dirs under tmp_path.
    # Must patch at the source (deerflow.config.paths) because
    # get_or_new_skill_storage imports it there, not through mod.
    from deerflow.config import paths as paths_mod

    test_paths = paths_mod.Paths(base_dir=tmp_path)
    monkeypatch.setattr(paths_mod, "get_paths", lambda: test_paths)

    # Invalidate previous per-user storages so each test gets a fresh one.
    from deerflow.skills.storage import reset_skill_storage

    reset_skill_storage()
    return skills_root, config


# ── create_skill ──────────────────────────────────────────────────────


def test_create_skill_success(monkeypatch, tmp_path):
    skills_root, config = _setup_config_and_storage(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "scan_skill_content", _allow_scan_result)

    refresh_calls = []

    async def _refresh():
        refresh_calls.append("refresh")

    monkeypatch.setattr(mod, "refresh_skills_system_prompt_cache_async", _refresh)

    storage = mod.get_or_new_skill_storage(user_id="default-user")
    runtime = _make_runtime()
    result = anyio.run(mod.create_skill.coroutine, "demo-skill", _skill_content("demo-skill"), runtime)
    assert "created successfully" in result.update["messages"][0].content.lower()
    assert storage.custom_skill_exists("demo-skill")
    assert refresh_calls == ["refresh"]


def test_create_skill_rejects_duplicate(monkeypatch, tmp_path):
    skills_root, config = _setup_config_and_storage(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "scan_skill_content", _allow_scan_result)

    storage = mod.get_or_new_skill_storage(user_id="default-user")
    storage.write_custom_skill("dup-skill", "SKILL.md", _skill_content("dup-skill"))

    runtime = _make_runtime()
    result = anyio.run(mod.create_skill.coroutine, "dup-skill", _skill_content("dup-skill"), runtime)
    assert "already exists" in result.update["messages"][0].content


def test_create_skill_rejects_blocked_by_scanner(monkeypatch, tmp_path):
    skills_root, config = _setup_config_and_storage(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "scan_skill_content", _block_scan_result)

    runtime = _make_runtime()
    result = anyio.run(mod.create_skill.coroutine, "evil-skill", _skill_content("evil-skill", "dangerous"), runtime)
    assert "Security scan blocked" in result.update["messages"][0].content


def test_create_skill_rejects_invalid_frontmatter(monkeypatch, tmp_path):
    skills_root, config = _setup_config_and_storage(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "scan_skill_content", _allow_scan_result)

    runtime = _make_runtime()
    result = anyio.run(mod.create_skill.coroutine, "bad-skill", "# Just markdown, no frontmatter", runtime)
    assert ("invalid" in result.update["messages"][0].content.lower()) or (
        "Invalid" in result.update["messages"][0].content
    )


def test_create_skill_rejects_invalid_name(monkeypatch, tmp_path):
    skills_root, config = _setup_config_and_storage(monkeypatch, tmp_path)

    runtime = _make_runtime()
    result = anyio.run(mod.create_skill.coroutine, "../traversal", _skill_content("bad"), runtime)
    assert "invalid skill name" in result.update["messages"][0].content.lower()


# ── edit_skill ────────────────────────────────────────────────────────


def test_edit_skill_success(monkeypatch, tmp_path):
    skills_root, config = _setup_config_and_storage(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "scan_skill_content", _allow_scan_result)

    storage = mod.get_or_new_skill_storage(user_id="default-user")
    storage.write_custom_skill("edit-me", "SKILL.md", _skill_content("edit-me", "Original"))

    refresh_calls = []

    async def _refresh():
        refresh_calls.append("refresh")

    monkeypatch.setattr(mod, "refresh_skills_system_prompt_cache_async", _refresh)

    runtime = _make_runtime()
    new_content = _skill_content("edit-me", "Updated")
    result = anyio.run(mod.edit_skill.coroutine, "edit-me", new_content, runtime)
    assert "updated successfully" in result.update["messages"][0].content.lower()
    assert "Updated" in storage.read_custom_skill("edit-me")
    assert refresh_calls == ["refresh"]


def test_edit_skill_rejects_nonexistent(monkeypatch, tmp_path):
    skills_root, config = _setup_config_and_storage(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "scan_skill_content", _allow_scan_result)

    runtime = _make_runtime()
    result = anyio.run(mod.edit_skill.coroutine, "no-such", _skill_content("no-such"), runtime)
    assert "does not exist" in result.update["messages"][0].content


# ── delete_skill ──────────────────────────────────────────────────────


def test_delete_skill_success(monkeypatch, tmp_path):
    skills_root, config = _setup_config_and_storage(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "scan_skill_content", _allow_scan_result)

    storage = mod.get_or_new_skill_storage(user_id="default-user")
    storage.write_custom_skill("del-me", "SKILL.md", _skill_content("del-me"))

    refresh_calls = []

    async def _refresh():
        refresh_calls.append("refresh")

    monkeypatch.setattr(mod, "refresh_skills_system_prompt_cache_async", _refresh)

    assert storage.custom_skill_exists("del-me")
    runtime = _make_runtime()
    result = anyio.run(mod.delete_skill.coroutine, "del-me", runtime)
    assert "deleted successfully" in result.update["messages"][0].content.lower()
    assert not storage.custom_skill_exists("del-me")
    assert refresh_calls == ["refresh"]


def test_delete_skill_rejects_nonexistent(monkeypatch, tmp_path):
    skills_root, config = _setup_config_and_storage(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "scan_skill_content", _allow_scan_result)

    runtime = _make_runtime()
    result = anyio.run(mod.delete_skill.coroutine, "no-such", runtime)
    assert "does not exist" in result.update["messages"][0].content
