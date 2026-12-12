import hashlib
import sqlite3
from contextlib import closing

MAX_REV = (1 << 63) - 1
BASE = 1 << 63


class VersionConflict(ValueError):
    pass


class VersionManager:
    def __init__(self, path):
        self.path = str(path)

        with closing(sqlite3.connect(
            self.path, timeout=30
        )) as db:
            with db:
                db.execute('''
                    CREATE TABLE IF NOT EXISTS publications (
                        dataset TEXT NOT NULL,
                        source TEXT NOT NULL,
                        publication_id TEXT NOT NULL,
                        revision INTEGER NOT NULL
                            CHECK(revision > 0),
                        payload_sha256 TEXT NOT NULL,
                        PRIMARY KEY(
                            dataset, source, publication_id
                        ),
                        UNIQUE(dataset, source, revision)
                    )
                ''')

    def register(
        self, dataset, source,
        publication_id, revision, payload
    ):
        if dataset not in ('fixture', 'dev', 'standard'):
            raise ValueError('Invalid dataset')

        if source not in ('streaming', 'backfill'):
            raise ValueError('Invalid source')

        if (
            not isinstance(publication_id, str)
            or not publication_id.strip()
        ):
            raise ValueError('Invalid publication_id')

        if (
            type(revision) is not int
            or not 1 <= revision <= MAX_REV
        ):
            raise ValueError('Invalid source revision')

        if not isinstance(payload, bytes) or not payload:
            raise ValueError('Payload must be nonempty bytes')

        digest = hashlib.sha256(payload).hexdigest()

        version = revision + (
            BASE if source == 'backfill' else 0
        )

        with closing(sqlite3.connect(
            self.path, timeout=30
        )) as db:
            with db:
                db.execute('BEGIN IMMEDIATE')

                row = db.execute('''
                    SELECT revision, payload_sha256
                    FROM publications
                    WHERE dataset=? AND source=?
                    AND publication_id=?
                ''', (
                    dataset, source, publication_id
                )).fetchone()

                if row is not None:
                    if row != (revision, digest):
                        raise VersionConflict(
                            'Publication ID reused with '
                            'different revision or payload'
                        )

                    return version

                row = db.execute('''
                    SELECT publication_id
                    FROM publications
                    WHERE dataset=? AND source=?
                    AND revision=?
                ''', (
                    dataset, source, revision
                )).fetchone()

                if row is not None:
                    raise VersionConflict(
                        'Revision already belongs '
                        'to another publication'
                    )

                db.execute(
                    'INSERT INTO publications '
                    'VALUES (?, ?, ?, ?, ?)',
                    (
                        dataset, source, publication_id,
                        revision, digest
                    )
                )

        return version
