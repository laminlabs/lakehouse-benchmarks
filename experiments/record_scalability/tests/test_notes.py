"""Check file-guide coverage and the handoff from local notes to record notes."""

import tempfile
import unittest
from pathlib import Path

from benchmarks.observations import observation, read_observation
from experiments.record_scalability.explain_report import LOOKUP_CALLS
from experiments.record_scalability.notes import (
    FILE_GROUPS,
    QUERY_DESCRIPTIONS,
    observation_notes,
)


class NotesTests(unittest.TestCase):
    def test_every_reported_query_has_a_file_description(self):
        described = {name for files in FILE_GROUPS.values() for name in files}
        for name in LOOKUP_CALLS:
            self.assertIn(name, QUERY_DESCRIPTIONS)
        self.assertIn("query_timings.parquet", described)
        self.assertIn("query_errors.parquet", described)
        self.assertIn("query_status.parquet", described)
        self.assertEqual(sum(map(len, FILE_GROUPS.values())), len(described))

    def test_guide_lists_only_available_files(self):
        text = observation_notes(1000, 100, {"query_timings.parquet", "insert.parquet"})
        self.assertIn("1,000 interventions", text)
        self.assertIn("started with 100 interventions", text)
        self.assertIn("**experiment_run**", text)
        self.assertIn("**artifact**", text)
        self.assertIn("`query_timings.parquet`", text)
        self.assertIn("## Insertion timings and failures", text)
        self.assertNotIn("query_plans.html", text)
        self.assertNotIn("## SQL and execution plans", text)
        self.assertIn("rather than summing overlapping snapshots", text)

    def test_published_readme_becomes_notes_instead_of_an_artifact(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with observation(root, "milestone", {"n_rows": 100}) as directory:
                (directory / "query_plans.html").write_text("<html></html>")
                guide = observation_notes(100, 0, {"query_plans.html"})
                (directory / "README.md").write_text(guide)
            values, notes, files = read_observation(root / "observations" / "milestone")
        self.assertEqual(values, {"n_rows": 100})
        self.assertEqual(notes, guide)
        self.assertEqual([path.name for path in files], ["query_plans.html"])


if __name__ == "__main__":
    unittest.main()
