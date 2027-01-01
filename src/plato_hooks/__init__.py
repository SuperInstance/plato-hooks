"""Hooks — git hooks for real-time room events, commit triggers.
Part of the PLATO framework."""
from .hooks import Hook, HookExecution, HookManager, HookResult

__version__ = "0.1.0"
__all__ = ["Hook", "HookExecution", "HookManager", "HookResult"]
