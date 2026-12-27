import tempfile
import unittest
from pathlib import Path

from t3_orchestrator.engine import pick_next_ready_task
from t3_orchestrator.gate import bump_workspace_semver, check_protected_paths


class TestGateAndDag(unittest.TestCase):
    def test_protected_paths_block_oracle_and_bench(self) -> None:
        protected = ("oracle/", "bench/run_bench.py", "bench/fixtures/")
        self.assertEqual(
            check_protected_paths(["crates/nix-rs-core/src/lib.rs", "PLAN.md"], protected),
            [],
        )
        self.assertEqual(
            check_protected_paths(["oracle/differential.py", "crates/nix-rs-cli/src/main.rs"], protected),
            ["oracle/differential.py"],
        )
        self.assertEqual(
            check_protected_paths(["bench/run_bench.py"], protected),
            ["bench/run_bench.py"],
        )
        # Writing results under bench/results/ is allowed!
        self.assertEqual(
            check_protected_paths(["bench/results/v0.0.2.json", "bench/HISTORY.md"], protected),
            [],
        )

    def test_bump_workspace_semver(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "Cargo.toml"
            p.write_text('[workspace.package]\nversion = "0.0.1"\nedition = "2021"\n', encoding="utf-8")
            self.assertEqual(bump_workspace_semver(p, "patch"), "0.0.2")
            self.assertIn('version = "0.0.2"', p.read_text(encoding="utf-8"))
            self.assertEqual(bump_workspace_semver(p, "minor"), "0.1.0")

    def test_dag_respects_dependencies(self) -> None:
        roadmap = [
            {"id": "A", "depends_on": []},
            {"id": "B", "depends_on": ["A"]},
            {"id": "C", "depends_on": ["A", "B"]},
        ]
        states = {
            "A": {"status": "done"},
            "B": {"status": "pending"},
            "C": {"status": "pending"},
        }
        nxt = pick_next_ready_task(roadmap, states)
        self.assertIsNotNone(nxt)
        self.assertEqual(nxt["id"], "B")

        states["B"]["status"] = "blocked"
        self.assertIsNone(pick_next_ready_task(roadmap, states))


if __name__ == "__main__":
    unittest.main()
