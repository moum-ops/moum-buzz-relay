#!/usr/bin/env python3
"""Join the per-architecture archives of a release into one archive with one index.

usage: release-index.py <out.oci.tar> <version> <archive.oci.tar> <archive.oci.tar>...

Each input holds one index: an image for one architecture and BuildKit's statements
about it. The output holds every blob of the inputs and one new index that lists their
entries in the order the inputs were given. Nothing is rebuilt and no image manifest
changes, so each image keeps the digest its own build ran and checked.
release-check.py decides whether the result is a release. Prints the new index digest.
"""
import hashlib
import io
import json
import sys
import tarfile

INDEX = 'application/vnd.oci.image.index.v1+json'
BLOBS = 'blobs/sha256/'


def member(name, size=0, directory=False):
    info = tarfile.TarInfo(name)
    info.size, info.mode, info.type = size, 0o755 if directory else 0o644, tarfile.DIRTYPE if directory else tarfile.REGTYPE
    return info


def join(out_path, version, archives):
    entries, seen = [], set()
    with tarfile.open(out_path, 'w') as out:
        def add(name, raw):
            out.addfile(member(name, len(raw)), io.BytesIO(raw))

        out.addfile(member('blobs', directory=True))
        out.addfile(member(BLOBS.rstrip('/'), directory=True))
        for archive in archives:
            with tarfile.open(archive) as tar:
                names = {entry.name.removeprefix('./'): entry for entry in tar.getmembers()}
                top, = json.loads(tar.extractfile(names['index.json']).read())['manifests']
                if top['mediaType'] != INDEX:
                    raise ValueError(f'{archive} does not hold one index')
                top_name = BLOBS + top['digest'].removeprefix('sha256:')
                entries += json.loads(tar.extractfile(names[top_name]).read())['manifests']
                for name, entry in sorted(names.items()):
                    if not name.startswith(BLOBS) or not entry.isfile() or name == top_name or name in seen:
                        continue
                    # Blobs are named by their digest. One that is not is refused here, not in the registry.
                    digest = hashlib.sha256()
                    with tar.extractfile(entry) as source:
                        for chunk in iter(lambda: source.read(1 << 20), b''):
                            digest.update(chunk)
                    if digest.hexdigest() != name.removeprefix(BLOBS):
                        raise ValueError(f'{archive}: {name} is not the blob its name says')
                    out.addfile(member(name, entry.size), tar.extractfile(entry))
                    seen.add(name)
        digests = [entry['digest'] for entry in entries]
        if len(set(digests)) != len(digests):
            raise ValueError('two inputs hold the same entry')
        index = json.dumps({'schemaVersion': 2, 'mediaType': INDEX, 'manifests': entries}, separators=(',', ':')).encode()
        digest = hashlib.sha256(index).hexdigest()
        add(BLOBS + digest, index)
        add('oci-layout', json.dumps({'imageLayoutVersion': '1.0.0'}).encode())
        add('index.json', json.dumps({'schemaVersion': 2, 'manifests': [{
            'mediaType': INDEX, 'digest': 'sha256:' + digest, 'size': len(index),
            'annotations': {'org.opencontainers.image.ref.name': version},
        }]}).encode())
    return 'sha256:' + digest


if __name__ == '__main__':
    if len(sys.argv) < 5:
        sys.exit(__doc__)
    try:
        print(join(sys.argv[1], sys.argv[2], sys.argv[3:]))
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError, tarfile.TarError) as error:
        sys.exit(f'release-index: {error!r}')
