import json
import tempfile
import unittest
from pathlib import Path

from snapshot_sink import SnapshotSink
from version_manager import VersionConflict


class SinkTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

        self.path = (
            Path(self.tmp.name) / 'registry.sqlite3'
        )

        self.writes = []

        self.sink = SnapshotSink(
            self.path, self.writes.append
        )

        self.row = {
            'cell_id': 'TEST_CELL_A',
            'region_id': 'TEST_REGION',
            'start_window': '2026-12-11 10:00:00',
            'end_window': '2026-12-11 10:01:00',
            'attempts': 32,
            'completed': 20,
            'dropped': 10,
            'failed': 2,
            'is_final': True
        }

    def send(self, rows=None, sink=None, **kwargs):
        args = {
            'dataset': 'fixture',
            'source': 'streaming',
            'publication_id': 'p1',
            'revision': 1
        }

        args.update(kwargs)

        return (sink or self.sink).publish(
            rows=[self.row] if rows is None else rows,
            **args
        )

    def test_01_snapshot_insert(self):
        self.assertEqual(self.send(), 1)

        record = json.loads(
            self.writes[0].split('\n', 1)[1]
        )

        self.assertEqual(record['attempts'], 32)
        self.assertEqual(record['snapshot_version'], 1)

    def test_02_replay(self):
        self.assertEqual(self.send(), 1)
        self.assertEqual(self.send(), 1)

        self.assertEqual(
            self.writes[0], self.writes[1]
        )

    def test_03_conflict(self):
        self.send()

        changed = dict(
            self.row, attempts=33, completed=21
        )

        with self.assertRaises(VersionConflict):
            self.send([changed])

        self.assertEqual(len(self.writes), 1)

    def test_04_backfill(self):
        self.send()

        version = self.send(source='backfill')

        self.assertEqual(version, (1 << 63) + 1)

    def test_05_counter_validation(self):
        bad = dict(self.row, attempts=99)

        with self.assertRaises(ValueError):
            self.send([bad])

        self.assertFalse(self.writes)

    def test_06_window_validation(self):
        bad = dict(
            self.row,
            end_window='2026-12-11 10:02:00'
        )

        with self.assertRaises(ValueError):
            self.send([bad])

    def test_07_duplicate_keys(self):
        with self.assertRaises(ValueError):
            self.send([self.row, self.row])

    def test_08_canonical_order(self):
        other = dict(
            self.row, cell_id='TEST_CELL_B'
        )

        self.send([self.row, other])
        self.send([other, self.row])

        self.assertEqual(
            self.writes[0], self.writes[1]
        )

    def test_09_failure_before_insert(self):
        def fail(sql):
            raise ConnectionError('Simulated failure')

        broken = SnapshotSink(self.path, fail)

        with self.assertRaises(ConnectionError):
            self.send(sink=broken)

        restarted = SnapshotSink(
            self.path, self.writes.append
        )

        self.assertEqual(
            self.send(sink=restarted), 1
        )

        self.assertEqual(len(self.writes), 1)

    def test_10_failure_after_insert(self):
        def lost_response(sql):
            self.writes.append(sql)
            raise TimeoutError('Simulated lost response')

        broken = SnapshotSink(
            self.path, lost_response
        )

        with self.assertRaises(TimeoutError):
            self.send(sink=broken)

        restarted = SnapshotSink(
            self.path, self.writes.append
        )

        self.assertEqual(
            self.send(sink=restarted), 1
        )

        self.assertEqual(
            self.writes[0], self.writes[1]
        )

    def test_11_dataset_guard(self):
        with self.assertRaises(ValueError):
            self.send(dataset='standard')

        self.assertFalse(self.writes)

    def test_12_non_final_snapshot(self):
        bad = dict(self.row, is_final=False)

        with self.assertRaises(ValueError):
            self.send([bad])

        self.assertFalse(self.writes)


if __name__ == '__main__':
    unittest.main(verbosity=2)
