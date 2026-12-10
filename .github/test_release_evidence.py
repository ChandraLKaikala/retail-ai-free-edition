from pathlib import Path
import tempfile
import unittest

from release_evidence import new_record, record_stage, add_digest, save_record


class EvidenceTests(unittest.TestCase):
    def record(self, operation="deploy"):
        return new_record("ChandraLKaikala/retail-ai-free-edition", "a" * 40, "free", operation,
                          run_id=12, attempt=1)

    def test_unexecuted_stages_are_not_claimed(self):
        result = self.record()
        record_stage(result, "core_deployment", "passed")
        self.assertEqual(result["stages"]["model_acceptance"]["status"], "not_run")
        self.assertEqual(result["stages"]["optional_app"]["status"], "not_run")

    def test_plan_cannot_claim_a_deployment_and_deploy_cannot_claim_model_acceptance(self):
        for operation, stage in (("plan", "core_deployment"), ("status", "optional_app"),
                                 ("deploy", "model_acceptance"), ("deploy", "workload_execution")):
            with self.subTest(operation=operation, stage=stage), self.assertRaises(ValueError):
                record_stage(self.record(operation), stage, "passed")

    def test_failed_stage_cannot_be_rewritten(self):
        result = self.record()
        record_stage(result, "core_readback", "failed")
        with self.assertRaisesRegex(ValueError, "terminal"):
            record_stage(result, "core_readback", "passed")

    def test_hashes_do_not_copy_release_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "plan.json"
            output = Path(directory) / "evidence.json"
            source.write_text('{"private_input":"not-for-artifact"}')
            record = self.record()
            add_digest(record, "plan", source)
            save_record(record, output)
            self.assertNotIn("not-for-artifact", output.read_text())
            self.assertEqual(len(record["input_sha256"]["plan"]), 64)

    def test_rejects_ambiguous_identity(self):
        for repository, sha, target in (("unknown", "a" * 40, "free"),
                                        ("ChandraLKaikala/retail-ai-free-edition", "main", "free"),
                                        ("ChandraLKaikala/retail-ai-free-edition", "a" * 40, "dev")):
            with self.assertRaises(ValueError):
                new_record(repository, sha, target, "deploy")


if __name__ == "__main__":
    unittest.main()
