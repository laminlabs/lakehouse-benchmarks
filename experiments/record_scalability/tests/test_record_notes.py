"""Offline checks for run/observation navigation; no Lamin SDK is imported."""

import importlib.util
import sys
import unittest
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

SCRIPT = Path(__file__).resolve().parents[3] / "benchmarks" / "experiment.py"
SPEC = importlib.util.spec_from_file_location("offline_experiment_notes", SCRIPT)
experiment = importlib.util.module_from_spec(SPEC)
with patch.dict(
    sys.modules,
    {
        "lamindb": MagicMock(),
        "lamindb_setup.core.hashing": SimpleNamespace(hash_string=MagicMock()),
    },
):
    SPEC.loader.exec_module(experiment)


class RecordNotesTests(unittest.TestCase):
    def test_run_status_refresh_preserves_observation_links(self):
        feature_names = (
            "n_rows",
            "run_uid",
            "started_at",
            "succeeded",
            "environment",
            "artifact",
            "observations",
        )
        features = {name: MagicMock(dtype_as_str="str") for name in feature_names}
        record, frame = MagicMock(), MagicMock()
        source = SimpleNamespace(name="record_scalability")
        run = SimpleNamespace(
            uid="execution",
            name="example",
            extra_data={},
            started_at=datetime(2026, 1, 1, tzinfo=UTC),
            transform=object(),
            pk=1,
        )
        with (
            patch.object(experiment, "ln") as ln,
            patch.object(experiment, "ensure_runs_frame", return_value=frame),
            patch.object(
                experiment, "ensure_run_schema", return_value=(object(), features)
            ),
            patch.object(experiment, "_link_run_artifacts"),
            patch.object(experiment, "set_notes") as set_notes,
        ):
            ln.Record.filter.return_value.one_or_none.return_value = record
            experiment.record_run(
                source,
                {"name": "example", "n_rows": 100},
                [],
                instance="test/benchmarks",
                exit_code=0,
                run=run,
            )
        record.features.set_values.assert_not_called()
        record.features.update_values.assert_called_once()
        values = record.features.update_values.call_args.args[0]
        self.assertNotIn(features["observations"], values)
        self.assertTrue(values[features["succeeded"]])
        self.assertIn("**observations** field", set_notes.call_args.args[1])

    def test_observation_upload_links_back_to_run_and_saves_file_guide(self):
        frame, record, run_record = MagicMock(), MagicMock(), MagicMock()
        names = ("experiment_run", "recorded_at", "artifact", "observation")
        members = {name: MagicMock() for name in names}
        for name, feature in members.items():
            feature.name = name
        frame.schema.members.all.return_value = list(members.values())
        forward_link = run_record.type.schema.members.get.return_value
        with (
            patch.object(experiment, "ln") as ln,
            patch.object(experiment, "ensure_observation_frame", return_value=frame),
            patch.object(experiment, "_link_run_artifacts"),
            patch.object(experiment, "set_notes") as set_notes,
        ):
            ln.Record.filter.return_value.one_or_none.return_value = record
            experiment.record_observation(
                object(),
                run_record,
                "milestone",
                {"recorded_at": "2026-01-01T00:00:00Z"},
                [],
                "File guide",
                "test/benchmarks",
            )
        annotations = record.features.set_values.call_args.args[0]
        self.assertIs(annotations[members["experiment_run"]], run_record)
        run_record.type.schema.members.get.assert_called_once_with(name="observations")
        run_record.features.add_values.assert_not_called()
        run_record.features.update_values.assert_called_once_with(
            {forward_link: [record]}
        )
        set_notes.assert_called_once_with(record, "File guide")

    def test_observation_link_preserves_previous_links_and_is_idempotent(self):
        run_record = MagicMock()
        previous, current = object(), object()
        feature = run_record.type.schema.members.get.return_value
        links = [SimpleNamespace(value=previous)]
        query = run_record.values_record.filter.return_value
        query.select_related.return_value.order_by.return_value = links

        def update_values(values):
            links[:] = [SimpleNamespace(value=value) for value in values[feature]]

        run_record.features.update_values.side_effect = update_values
        experiment._link_run_observation(run_record, current)
        experiment._link_run_observation(run_record, current)
        self.assertEqual([link.value for link in links], [previous, current])
        run_record.features.add_values.assert_not_called()


if __name__ == "__main__":
    unittest.main()
