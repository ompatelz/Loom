from time import monotonic, sleep

from loom.recovery_monitor import RecoveryMonitor


class BrokenStore:
    dsn = "unused"

    def migrate(self):
        raise RuntimeError("database unavailable")


def test_failed_demo_is_journaled_and_releases_the_monitor():
    monitor = RecoveryMonitor()
    assert monitor.start(BrokenStore(), "a.txt")
    deadline = monotonic() + 5
    while monitor.snapshot()["active"] and monotonic() < deadline:
        sleep(0.01)
    snapshot = monitor.snapshot()
    assert [e["event"] for e in snapshot["events"]] == ["submitted", "failed"]
    assert snapshot["active"] is False
    assert monitor.artifact("missing") is None
    assert monitor.start(BrokenStore(), "b.txt")  # not stuck "active"
