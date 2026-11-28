"""Shared terminal-state recording for failed or aborted runs."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from backend.business.runs import StrategyRun
from backend.business.runs.ports import RunRepositoryPort
from backend.business.runs.traces import RunTraceRecorder
from backend.business.runs.traces.recorder import PersistRun
from backend.business.shared.enums import RunState

PersistTerminalRun = Callable[[], Awaitable[None]]
SKIP_FAILED_STATE = frozenset({RunState.FAILED.value})
SKIP_NO_STATE: frozenset[str] = frozenset()
_ABORTED_PREFIX = "运行已中止"
_FAILED_PREFIX = "运行失败"


async def _discard_snapshot(_run_id: int, _snapshot: object) -> None:
    return None


def terminal_recorder(
    run: StrategyRun,
    *,
    run_repo: RunRepositoryPort,
    persist_run: PersistRun | None = None,
) -> RunTraceRecorder:
    """Build a recorder for terminal writes that publishes no SSE snapshots."""

    return RunTraceRecorder(
        run=run,
        persist_run=persist_run or run_repo.save,
        publish_snapshot=_discard_snapshot,
    )


async def record_terminal_run(
    run: StrategyRun,
    *,
    reason: str,
    recorder: RunTraceRecorder | None,
    aborted: bool,
    skip_states: frozenset[str],
    persist: PersistTerminalRun | None = None,
) -> None:
    """Move ``run`` to its terminal state and close the stage it was executing.

    Callers keep their own persistence semantics: ``persist`` runs right after
    the state change, and ``recorder`` owns the write issued by ``fail_stage``.
    """

    previous_state = run.current_state.value
    if aborted:
        run.abort()
    else:
        run.fail(reason)
    if persist is not None:
        await persist()
    if recorder is None or previous_state in skip_states:
        return
    prefix = _ABORTED_PREFIX if aborted else _FAILED_PREFIX
    await recorder.fail_stage(previous_state, f"{prefix}：{reason}")


__all__ = [
    "PersistRun",
    "PersistTerminalRun",
    "SKIP_FAILED_STATE",
    "SKIP_NO_STATE",
    "record_terminal_run",
    "terminal_recorder",
]
