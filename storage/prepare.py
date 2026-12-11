"""Generate local secret identity configuration only; does not contact/start services."""
import json
import os
from pathlib import Path


SCOPES = {'ADMIN': ['Admin', 'Read', 'Write', 'List', 'Tagging'],
          'BRONZE': ['Read:gdelt-bronze', 'List:gdelt-bronze', 'Write:gdelt-bronze'],
          'OWNER': ['Read:gdelt-bronze', 'List:gdelt-bronze', 'Read:gdelt-curated',
                    'List:gdelt-curated', 'Write:gdelt-curated', 'Read:gdelt-staging',
                    'List:gdelt-staging', 'Write:gdelt-staging'],
          'WORKER': ['Read:gdelt-bronze', 'List:gdelt-bronze', 'Read:gdelt-curated',
                     'List:gdelt-curated', 'Write:gdelt-staging', 'Read:gdelt-staging', 'List:gdelt-staging'],
          'READER': ['Read:gdelt-bronze', 'List:gdelt-bronze', 'Read:gdelt-curated', 'List:gdelt-curated']}

def main():
    identities = []
    for role, actions in SCOPES.items():
        access = os.environ[f'M04_{role}_ACCESS_KEY']
        secret = os.environ[f'M04_{role}_SECRET_KEY']
        if access.startswith('replace') or secret.startswith('replace'):
            raise ValueError('Replace example credentials before preparing configuration')
        identities.append({'name': role.lower(), 'credentials': [{'accessKey': access, 'secretKey': secret}],
                           'actions': actions})
    path = Path('.local-data/m04-s3.json')
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, 'w') as output:
        json.dump({'identities': identities}, output, indent=2)
    print(str(path) + ' created; prototype Bronze uses application append-only checks; do not install the historical deny-only policy')


if __name__ == '__main__':
    main()
