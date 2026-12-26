"""Tests for plato-hooks — registration, conditions, rate limits, chains and audit."""
import time

import pytest

from plato_hooks import Hook, HookManager, HookResult


@pytest.fixture
def manager():
    return HookManager()


def test_register_and_trigger_callback(manager):
    seen = []
    manager.register_callback("cb", lambda event, ctx: seen.append((event, ctx)))
    manager.register(Hook(name="h1", event="commit", callback="cb"))
    results = manager.trigger("commit", {"branch": "main"})
    assert len(results) == 1
    assert results[0].result is HookResult.SUCCESS
    assert seen == [("commit", {"branch": "main"})]


def test_trigger_runs_shell_command(manager):
    manager.register(Hook(name="h1", event="commit", command="echo hello"))
    results = manager.trigger("commit")
    assert results[0].result is HookResult.SUCCESS
    assert "hello" in results[0].output


def test_disabled_hook_is_skipped(manager):
    manager.register(Hook(name="h1", event="commit", command="echo hello", enabled=False))
    results = manager.trigger("commit")
    assert results[0].result is HookResult.SKIPPED


def test_false_condition_is_not_run(manager):
    manager.register(Hook(name="h1", event="commit", command="echo hello", condition="count > 5"))
    results = manager.trigger("commit", {"count": 1})
    assert results[0].result is HookResult.CONDITION_FALSE


def test_true_condition_runs_hook(manager):
    manager.register(Hook(name="h1", event="commit", command="echo hello", condition="count > 5"))
    results = manager.trigger("commit", {"count": 10})
    assert results[0].result is HookResult.SUCCESS


def test_broken_condition_is_treated_as_false(manager):
    manager.register(Hook(name="h1", event="commit", command="echo hello", condition="nope("))
    results = manager.trigger("commit")
    assert results[0].result is HookResult.CONDITION_FALSE


def test_rate_limited_hook(manager):
    manager.register(Hook(name="h1", event="commit", command="echo hello", rate_limit=100))
    assert manager.trigger("commit")[0].result is HookResult.SUCCESS
    assert manager.trigger("commit")[0].result is HookResult.RATE_LIMITED


def test_failing_command_is_reported(manager):
    manager.register(Hook(name="h1", event="commit", command="exit 3"))
    results = manager.trigger("commit")
    assert results[0].result is HookResult.FAILED


def test_fail_open_false_aborts_chain(manager):
    ran = []
    manager.register(Hook(name="first", event="commit", command="exit 1", fail_open=False, priority=10))
    manager.register(Hook(name="second", event="commit", command="echo second", priority=1))
    results = manager.trigger("commit")
    assert results[0].result is HookResult.FAILED
    assert len(results) == 1


def test_fail_open_true_continues(manager):
    manager.register(Hook(name="first", event="commit", command="exit 1", fail_open=True, priority=10))
    manager.register(Hook(name="second", event="commit", command="echo second", priority=1))
    results = manager.trigger("commit")
    assert len(results) == 2
    assert results[1].result is HookResult.SUCCESS


def test_chain_execution(manager):
    manager.register(Hook(name="first", event="commit", command="echo first"))
    # The chain target lives on another event, so it can only run via the chain.
    manager.register(Hook(name="second", event="other", command="echo second"))
    manager._hooks["commit"][0].chain = ["second"]
    results = manager.trigger("commit")
    assert len(results) == 2
    assert results[1].result is HookResult.SUCCESS


def test_pattern_handler_is_invoked(manager):
    seen = []
    manager.register_pattern("*.py", "commit", lambda event, ctx: seen.append(event))
    manager.trigger("commit")
    assert seen == ["commit"]


def test_pattern_handler_error_is_contained(manager):
    def boom(event, ctx):
        raise RuntimeError("nope")

    manager.register_pattern("*.py", "commit", boom)
    results = manager.trigger("commit")
    assert results == []


def test_execution_log(manager):
    manager.register(Hook(name="h1", event="commit", command="echo hello"))
    manager.trigger("commit")
    assert len(manager.execution_log()) == 1


def test_failure_log_and_clear(manager):
    manager.register(Hook(name="h1", event="commit", command="exit 1", fail_open=False))
    manager.trigger("commit")
    assert len(manager.failure_log()) == 1
    manager.clear_failures()
    assert manager.failure_log() == []


def test_disable_and_enable_all(manager):
    manager.register(Hook(name="h1", event="commit", command="echo hello"))
    manager.disable_all()
    assert manager.trigger("commit")[0].result is HookResult.SKIPPED
    manager.enable_all()
    assert manager.trigger("commit")[0].result is HookResult.SUCCESS


def test_hooks_for_event(manager):
    manager.register(Hook(name="h1", event="commit", command="echo hello"))
    assert len(manager.hooks_for_event("commit")) == 1
    assert manager.hooks_for_event("other") == []


def test_stats(manager):
    manager.register(Hook(name="h1", event="commit", command="echo hello"))
    manager.register_callback("cb", lambda e, c: None)
    manager.register_pattern("*.py", "commit", lambda e, c: None)
    manager.trigger("commit")
    stats = manager.stats
    assert stats["hooks"] == 1
    assert stats["enabled"] == 1
    assert stats["events"] == 1
    assert stats["callbacks"] == 1
    assert stats["patterns"] == 1
    assert stats["total_triggers"] == 1
