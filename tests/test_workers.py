import unittest
from pathlib import Path
from unittest.mock import patch

from t3_orchestrator.config import (
    GateConfig,
    OrchestratorConfig,
    QuotaConfig,
    WorkerOffloadConfig,
)
from t3_orchestrator.workers import (
    WorkerDisconnectedError,
    probe_worker,
    run_optional_remote_command,
)


def _dummy_cfg(offload: WorkerOffloadConfig) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_name="test",
        repo_path=Path("/tmp"),
        roadmap_path=Path("/tmp/roadmap.json"),
        state_dir=Path("/tmp/state"),
        default_branch="main",
        runner_mode="t3",
        t3_bin="t3",
        schedule_backend="none",
        safety_interval_minutes=15,
        max_tasks_per_tick=1,
        providers=(),
        quota=QuotaConfig(),
        offload=offload,
        gate=GateConfig(),
        config_path=Path("/tmp/cfg.toml"),
    )


class TestWorkerOffload(unittest.TestCase):
    def test_probe_handles_offline_worker_gracefully(self) -> None:
        cfg = _dummy_cfg(WorkerOffloadConfig(enabled=True, ssh_host="nonexistent.invalid", ssh_timeout_seconds=1))
        with patch("t3_orchestrator.workers.probe_t3_environment", return_value=False), patch(
            "t3_orchestrator.workers.subprocess.run"
        ) as m_run:
            m_run.return_value.returncode = 255
            m_run.return_value.stdout = ""
            st = probe_worker(cfg)
            self.assertFalse(st.online)
            self.assertFalse(st.ssh_online)

    def test_remote_command_raises_disconnected_on_ssh_255(self) -> None:
        cfg = _dummy_cfg(WorkerOffloadConfig(enabled=True, ssh_host="water"))
        with patch("t3_orchestrator.workers.subprocess.run") as m_run:
            m_run.return_value.returncode = 255
            m_run.return_value.stdout = "Connection reset by peer"
            with self.assertRaises(WorkerDisconnectedError):
                run_optional_remote_command(cfg, "echo hi")


if __name__ == "__main__":
    unittest.main()
