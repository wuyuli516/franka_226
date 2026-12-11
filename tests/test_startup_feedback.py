import math
import time
from threading import Event
from types import SimpleNamespace

import pytest

from franka_capture.follow_control import FollowControl
from franka_capture.startup_feedback import StartupFeedback


def test_startup_distinguishes_present_pose_from_confirmed_target():
    leader = SimpleNamespace(current=lambda: [-1.41, 0, 0, 0, 0, 0, 0, 0.2])
    follower = SimpleNamespace(current=lambda: [-0.3, 0, 0, 0, 0, 0, 0, 0.04, 0.08])
    readings = StartupFeedback(leader, follower)
    status = readings.status((-0.48, 0, 0, 0, 0, 0, 0))
    assert status["leader_angles_deg"][0] == pytest.approx(math.degrees(-1.41))
    assert status["follower_angles_deg"][0] == pytest.approx(math.degrees(-0.3))
    assert status["target_angles_deg"][0] == pytest.approx(math.degrees(-0.48))
    assert status["leader_opening"] == pytest.approx(0.2)
    assert status["target_opening"] == pytest.approx(0.08 / 0.09)
    assert status["target_joints_deg"][0] == pytest.approx(math.degrees(-0.93))
    assert status["follower_joints_deg"][0] == pytest.approx(math.degrees(-1.11))
    assert status["target_joints_aligned"] == [False, True, True, True, True, True, True]
    assert status["target_gripper_pp"] == pytest.approx((0.2 - 0.08 / 0.09) * 100)
    assert status["follower_gripper_pp"] == pytest.approx((0.2 - 0.04 / 0.09) * 100)
    assert not status["target_gripper_aligned"]
    follower.current = lambda: None
    missing_follower = readings.status((0.0,) * 7)
    assert missing_follower["target_gripper_nominal"]
    assert "follower_angles_deg" not in missing_follower
    leader.current = lambda: None
    missing = readings.status((0.0,) * 7)
    assert not missing["leader_online"] and "target_joints_deg" not in missing


def test_follow_releases_readers_before_workflow_then_restores_them():
    events = []
    started = Event()
    release = Event()
    preview = SimpleNamespace(
        start=lambda: events.append("preview start"),
        stop=lambda: events.append("preview close"),
        status=lambda target: {"target": list(target)},
    )
    target = (0.641884446,) * 7

    def workflow(_attempt):
        events.append("follow start")
        started.set()
        assert release.wait(2)

    preview.start()
    with FollowControl(
        workflow,
        permission_ready=lambda: True,
        startup_pose=lambda: target,
        startup_feedback=preview,
    ) as control:
        assert control.status()["startup_feedback"]["target"] == list(target)
        control.start(motion_confirmed=True)
        assert started.wait(2)
        assert events == ["preview start", "preview close", "follow start"]
        assert "startup_feedback" not in control.status()
        release.set()
        deadline = time.monotonic() + 2
        while control.status()["phase"] != "idle" and time.monotonic() < deadline:
            time.sleep(0.01)
        assert control.status()["phase"] == "idle"
        assert events[-1] == "preview start"
    assert events[-1] == "preview close"
