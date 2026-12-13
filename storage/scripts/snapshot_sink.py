import json
from datetime import datetime, timedelta

from version_manager import VersionManager

FIELDS = {
    'cell_id', 'region_id',
    'start_window', 'end_window',
    'attempts', 'completed',
    'dropped', 'failed', 'is_final'
}

UINT64_MAX = (1 << 64) - 1


def normalize(rows):
    if not isinstance(rows, list) or not rows:
        raise ValueError('Empty snapshot')

    result = []
    keys = set()

    for row in rows:
        if not isinstance(row, dict):
            raise ValueError('Invalid row')

        if set(row) != FIELDS:
            raise ValueError('Invalid snapshot fields')

        cell = row['cell_id']

        if not isinstance(cell, str) or not cell.strip():
            raise ValueError('Invalid cell_id')

        region = row['region_id']

        if region is not None and (
            not isinstance(region, str)
            or not region.strip()
        ):
            raise ValueError('Invalid region_id')

        for field in (
            'attempts', 'completed', 'dropped', 'failed'
        ):
            value = row[field]

            if (
                type(value) is not int
                or not 0 <= value <= UINT64_MAX
            ):
                raise ValueError('Invalid counter: ' + field)

        if row['attempts'] != (
            row['completed']
            + row['dropped']
            + row['failed']
        ):
            raise ValueError('Counter mismatch')

        if row['is_final'] is not True:
            raise ValueError('Only final snapshots allowed')

        fmt = '%Y-%m-%d %H:%M:%S'

        start = datetime.strptime(
            row['start_window'], fmt
        )

        end = datetime.strptime(
            row['end_window'], fmt
        )

        if (
            start.strftime(fmt) != row['start_window']
            or end.strftime(fmt) != row['end_window']
            or start.second != 0
            or end - start != timedelta(minutes=1)
        ):
            raise ValueError('Invalid minute window')

        key = (cell, row['start_window'])

        if key in keys:
            raise ValueError('Duplicate snapshot key')

        keys.add(key)
        result.append(dict(row))

    return sorted(
        result,
        key=lambda r: (
            r['cell_id'],
            r['start_window']
        )
    )


class SnapshotSink:

    def __init__(self, registry_path, execute_sql,
                 allowed_datasets=("fixture",)):
        self.allowed_datasets = frozenset(allowed_datasets)

        if not self.allowed_datasets <= {"fixture", "dev", "standard"}:
            raise ValueError("Invalid enabled dataset")

        self.manager = VersionManager(registry_path)
        self.execute_sql = execute_sql

    def publish(
        self, dataset, source,
        publication_id, revision, rows
    ):
        if dataset not in self.allowed_datasets:
            raise ValueError('Fixture-only prototype')

        normalized = normalize(rows)

        payload = json.dumps(
            normalized,
            sort_keys=True,
            separators=(',', ':'),
            ensure_ascii=False
        ).encode('utf-8')

        version = self.manager.register(
            dataset,
            source,
            publication_id,
            revision,
            payload
        )

        records = [
            dict(row, snapshot_version=version)
            for row in normalized
        ]

        body = '\n'.join(
            json.dumps(row, ensure_ascii=False)
            for row in records
        )

        sql = (
            f'INSERT INTO cdr_{dataset}.cell_kpi '
            'FORMAT JSONEachRow\n' + body
        )

        self.execute_sql(sql)

        return version
