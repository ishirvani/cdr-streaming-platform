import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from version_manager import (
    VersionManager,
    VersionConflict,
    MAX_REV,
    BASE
)


class VersionTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

        self.path = (
            Path(self.tmp.name) / 'versions.sqlite3'
        )

        self.vm = VersionManager(self.path)

    def put(
        self, pub='p1', rev=1, payload=b'first',
        source='streaming', dataset='fixture'
    ):
        return self.vm.register(
            dataset, source, pub, rev, payload
        )

    def test_01_replay(self):
        self.assertEqual(self.put(), 1)
        self.assertEqual(self.put(), 1)

        with closing(sqlite3.connect(self.path)) as db:
            count = db.execute(
                'SELECT count(*) FROM publications'
            ).fetchone()[0]

            self.assertEqual(count, 1)

    def test_02_out_of_order(self):
        self.assertEqual(self.put('p9', 9), 9)
        self.assertEqual(self.put('p2', 2), 2)

    def test_03_backfill_priority(self):
        self.assertLess(
            self.put('last', MAX_REV),
            self.put(source='backfill')
        )

        self.assertEqual(
            self.put('max', MAX_REV, source='backfill'),
            (1 << 64) - 1
        )

    def test_04_content_conflict(self):
        self.put()

        with self.assertRaises(VersionConflict):
            self.put(payload=b'changed')

        self.assertEqual(self.put(), 1)

    def test_05_revision_conflicts(self):
        self.put()

        with self.assertRaises(VersionConflict):
            self.put(rev=2)

        with self.assertRaises(VersionConflict):
            self.put(pub='other')

    def test_06_dataset_isolation(self):
        self.put()

        self.assertEqual(
            self.put(payload=b'dev', dataset='dev'),
            1
        )

        self.assertEqual(
            self.put(
                payload=b'standard',
                dataset='standard'
            ),
            1
        )

    def test_07_restart(self):
        self.put()

        code = (
            'from version_manager import VersionManager; '
            'import sys; '
            'print(VersionManager(sys.argv[1]).register('
            '"fixture", "streaming", "p1", 1, b"first"))'
        )

        result = subprocess.check_output(
            [sys.executable, '-c', code, str(self.path)],
            cwd=Path(__file__).resolve().parent,
            text=True
        )

        self.assertEqual(result.strip(), '1')

    def test_08_invalid_inputs(self):
        for rev in (0, -1, MAX_REV + 1, True, 1.5):
            with self.subTest(rev=rev):
                with self.assertRaises(ValueError):
                    self.put(rev=rev)

        for kwargs in (
            {'dataset': 'wrong'},
            {'source': 'wrong'},
            {'pub': ''},
            {'payload': b''}
        ):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    self.put(**kwargs)


if __name__ == '__main__':
    unittest.main(verbosity=2)
