"""PostgreSQL application state only; never access Iceberg catalog internals."""
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import uuid
from storage.local import now

# Operation states that no longer block new canonical work. RETIRED: a never-started operation retired on evidence
# (storage/reconcile.py `retire`); it committed nothing and is kept, not deleted, for audit.
FINISHED = ('COMPLETE', 'RETIRED')

TABLES = ('sources', 'batches', 'publications', 'operations', 'heads', 'owners', 'dirty', 'selections', 'coverage', 'repairs')


class Control:
    def __init__(self, dsn):
        if not dsn:
            raise ValueError('M04_CONTROL_DSN is required; local state is not authoritative')
        import psycopg
        from psycopg.rows import dict_row
        self.connection = psycopg.connect(dsn, autocommit=True, row_factory=dict_row)

    def close(self):
        self.connection.close()

    def initialize(self):
        with self.connection.transaction():
            self.connection.execute(Path(__file__).with_name('sql').joinpath('control.sql').read_text())
            self.initialize_prerequisites()
            self.connection.execute(Path(__file__).with_name('sql').joinpath('owner-access.sql').read_text())

    def initialize_prerequisites(self):
        with self.connection.transaction():
            self.connection.execute(Path(__file__).with_name('sql').joinpath('phase2-prerequisites.sql').read_text())

    def require_prerequisites(self):
        row = self.connection.execute("SELECT to_regclass('m04.selections') s, "
                                      "to_regclass('m04.coverage') c, to_regclass('m04.repairs') r").fetchone()
        if not all(row.values()):
            raise RuntimeError('Apply the reviewed storage/sql/phase2-prerequisites.sql migration before this workflow')

    def get(self, table, key):
        self._table(table)
        row = self.connection.execute(f'SELECT payload FROM m04.{table} WHERE id=%s', (key,)).fetchone()
        return row['payload'] if row else None

    def put(self, table, key, value):
        self._table(table)
        self.connection.execute(f'''INSERT INTO m04.{table}(id,payload) VALUES (%s,%s::jsonb)
            ON CONFLICT(id) DO UPDATE SET payload=excluded.payload,updated_at=now()''',
                                (key, json.dumps(value, allow_nan=False)))

    def update(self, table, key, value):
        """Replace an existing row only. Needs UPDATE privilege alone (`put` is an upsert and also needs INSERT)."""
        self._table(table)
        changed = self.connection.execute(f'UPDATE m04.{table} SET payload=%s::jsonb, updated_at=now() WHERE id=%s',
                                          (json.dumps(value, allow_nan=False), key)).rowcount
        if changed != 1:
            raise ValueError(f'No existing {table} row {key!r} to update')

    def rows(self, table):
        self._table(table)
        return [r['payload'] for r in self.connection.execute(
            f'SELECT payload FROM m04.{table} ORDER BY id').fetchall()]

    def source_versions(self, file_id):
        """Read one logical source's versions without transferring the entire ledger."""
        return [r['payload'] for r in self.connection.execute(
            "SELECT payload FROM m04.sources WHERE payload->>'file_id'=%s ORDER BY id",(file_id,)).fetchall()]

    @staticmethod
    def _table(table):
        if table not in TABLES:
            raise ValueError('Unknown application table')

    @contextmanager
    def transaction(self):
        with self.connection.transaction():
            yield

    @contextmanager
    def lock(self, key):
        number = int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], 'big', signed=True)
        acquired = self.connection.execute('SELECT pg_try_advisory_lock(%s) AS ok', (number,)).fetchone()['ok']
        if not acquired:
            raise RuntimeError('Another operation owns this scope')
        try:
            yield
        finally:
            self.connection.execute('SELECT pg_advisory_unlock(%s)', (number,))

    @contextmanager
    def owner(self, key):
        """Persistent marker prevents automatic takeover after session/driver loss."""
        with self.lock(key):
            old = self.get('owners', key)
            if old and old['state'] != 'STOPPED':
                raise RuntimeError('Previous owner not confirmed stopped; inspect and release-owner explicitly')
            value = {'id': key, 'token': uuid.uuid4().hex, 'state': 'RUNNING', 'started_at': now()}
            self.put('owners', key, value)
            if key == 'canonical':
                self._held_canonical = value['token']
            try:
                yield value
            except BaseException:
                # Retain RUNNING even if this process sees an exception: tasks may survive.
                raise
            else:
                self.put('owners', key, {**value, 'state': 'STOPPED', 'finished_at': now()})
            finally:
                if key == 'canonical':
                    self._held_canonical = None

    def release_owner(self, key, token, previous_owner_stopped=False):
        if not previous_owner_stopped:
            raise ValueError('Operator must establish previous driver/publisher and tasks stopped')
        with self.lock(key):
            old = self.get('owners', key)
            if old is None or old['token'] != token:
                raise ValueError('Owner token mismatch')
            self.put('owners', key, {**old, 'state': 'STOPPED', 'released_at': now()})


@contextmanager
def canonical(control, token=None):
    """Reuse only ownership held by this Control instance, never a lease takeover."""
    if token is None:
        with control.owner('canonical') as owner:
            yield owner
    else:
        owner = control.get('owners', 'canonical')
        if (getattr(control, '_held_canonical', None) != token or not owner or
                owner['token'] != token or owner['state'] != 'RUNNING'):
            raise RuntimeError('Canonical ownership is not held by this caller')
        yield owner
