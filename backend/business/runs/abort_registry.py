"""Process-local abort registry for the active run executor."""

from __future__ import annotations

from backend.business.runs.abort import RunAbortSignal


class ActiveRunAbortRegistry:
    """Bridge an API abort request to the executor running in this process."""

    def __init__(self) -> None:
        self._signal: RunAbortSignal | None = None

    def activate(self, run_id: int) -> RunAbortSignal:
        signal = RunAbortSignal(run_id)
        self._signal = signal
        return signal

    def abort(self, run_id: int) -> bool:
        signal = self._signal
        if signal is None or signal.run_id != run_id:
            return False
        signal.abort()
        return True

    def clear(self, signal: RunAbortSignal) -> None:
        if self._signal is signal:
            self._signal = None
