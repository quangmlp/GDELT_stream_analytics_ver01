"""Phase 4 configuration. Secrets never enter run manifests or reprs."""
from dataclasses import dataclass, field
import os
import re


def identifier(value):
    if not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', value):
        raise ValueError('Expected a lowercase SQL identifier')
    return value


@dataclass(frozen=True)
class Settings:
    url: str = 'http://127.0.0.1:8123'
    database: str = 'gdelt_serving'
    user: str = 'm07_publisher'
    password: str = field(default='', repr=False)
    timeout: int = 60

    def __post_init__(self):
        identifier(self.database)

    @classmethod
    def environment(cls, role='publisher'):
        key={'publisher':'M07_PUBLISHER_PASSWORD','reader':'M07_READER_PASSWORD',
             'admin':'CLICKHOUSE_PASSWORD'}[role]
        return cls(url=os.environ.get('M07_CLICKHOUSE_URL',cls.url),
                   database=os.environ.get('M07_DATABASE',cls.database),
                   user={'publisher':'m07_publisher','reader':'m08_reader','admin':'m07_admin'}[role],
                   password=os.environ.get(key,''))
