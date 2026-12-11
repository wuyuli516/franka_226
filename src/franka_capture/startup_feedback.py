"""Own temporary read-only hardware connections while waiting to start follow."""

from __future__ import annotations

import json
import math
import subprocess
import time
from pathlib import Path
from threading import Event, Lock, Thread

from .bridge import _ALIGN_CLOSURE_LIMIT, _ALIGN_START_LIMIT
from .telemetry import MAX_OPEN_M


class StateReader:
    def __init__(self, args: list[str], cwd: Path, log: Path, dimension: int):
        self.args, self.cwd, self.log, self.dimension = args, cwd, log, dimension
        self._stopping = Event()
        self._lock = Lock()
        self._thread: Thread | None = None
        self._process: subprocess.Popen | None = None
        self._latest: tuple[float, list[float]] | None = None

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("read-only feedback is already running")
        self._latest = None
        self._stopping.clear()
        self._thread = Thread(target=self._read, name=f"startup-{self.log.stem}", daemon=True)
        self._thread.start()

    def _read(self) -> None:
        with self.log.open("ab") as log:
            while not self._stopping.is_set():
                with self._lock:
                    if self._stopping.is_set():
                        return
                    try:
                        process = subprocess.Popen(
                            self.args,
                            cwd=self.cwd,
                            stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE,
                            stderr=log,
                            text=True,
                        )
                    except OSError as exc:
                        log.write((str(exc) + "\n").encode())
                        return
                    self._process = process
                try:
                    assert process.stdout is not None
                    with process.stdout:
                        for line in process.stdout:
                            try:
                                values = json.loads(line)
                                if (
                                    isinstance(values, list)
                                    and len(values) == self.dimension
                                    and all(
                                        type(v) in (int, float) and math.isfinite(v) for v in values
                                    )
                                ):
                                    self._latest = (time.monotonic(), values)
                            except (ValueError, OverflowError):
                                continue
                finally:
                    process.wait()
                    with self._lock:
                        self._process = None
                self._stopping.wait(1.0)

    def stop(self) -> None:
        self._stopping.set()
        with self._lock:
            process = self._process
            if process is not None and process.poll() is None:
                process.terminate()
        if process is not None:
            try:
                process.wait(timeout=1.5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=1.0)
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            if self._thread.is_alive():
                raise RuntimeError("read-only feedback failed to disconnect")
            self._thread = None
        self._latest = None

    def current(self) -> list[float] | None:
        sample = self._latest
        return sample[1] if sample is not None and time.monotonic() - sample[0] <= 1.0 else None


class StartupFeedback:
    def __init__(self, leader: StateReader, follower: StateReader):
        self.leader, self.follower = leader, follower

    def start(self) -> None:
        self.leader.start()
        self.follower.start()

    def stop(self) -> None:
        try:
            self.leader.stop()
        finally:
            self.follower.stop()

    def status(self, target_rad: tuple[float, ...]) -> dict:
        leader, follower = self.leader.current(), self.follower.current()
        result = {
            "leader_online": leader is not None,
            "follower_online": follower is not None,
            "target_angles_deg": [math.degrees(q) for q in target_rad],
            "joint_limit_deg": math.degrees(_ALIGN_START_LIMIT),
            "gripper_limit_pp": _ALIGN_CLOSURE_LIMIT * 100,
        }
        maximum_opening = 1.0  # Nominal opening until measured feedback is available.
        if follower is not None:
            actual_opening = min(1.0, max(0.0, follower[7] / MAX_OPEN_M))
            maximum_opening = min(1.0, max(0.0, follower[8] / MAX_OPEN_M))
            result["follower_angles_deg"] = [math.degrees(q) for q in follower[:7]]
            result["follower_opening"] = actual_opening
        result["target_opening"] = maximum_opening
        if leader is None:
            return result
        result["leader_angles_deg"] = [math.degrees(q) for q in leader[:7]]
        result["leader_opening"] = leader[7]
        target_error = [q - target for q, target in zip(leader[:7], target_rad, strict=True)]
        result["target_joints_deg"] = [math.degrees(q) for q in target_error]
        result["target_joints_aligned"] = [abs(q) <= _ALIGN_START_LIMIT for q in target_error]
        if follower is not None:
            result["follower_joints_deg"] = [
                math.degrees(a - b) for a, b in zip(leader[:7], follower[:7], strict=True)
            ]
            result["follower_gripper_pp"] = (leader[7] - actual_opening) * 100
        grip_error = leader[7] - maximum_opening
        result["target_gripper_pp"] = grip_error * 100
        result["target_gripper_aligned"] = abs(grip_error) <= _ALIGN_CLOSURE_LIMIT
        result["target_gripper_nominal"] = follower is None
        return result
