#!/usr/bin/env python3
"""Check a release archive before it is published.

usage: release-check.py <archive.oci.tar> <version> <source revision>

The archive must hold one index with one linux/arm64 image and BuildKit's SPDX and
SLSA statements about that image. These are the rules the moum-ops publisher applies
before it copies an image into an environment registry, so a release that fails here
would be refused there. The image must also carry this build's labels and the licence
files. Prints one JSON object: the digests, the layer diff ids and the labels.
"""
import hashlib
import json
import re
import sys
import tarfile

INDEX = 'application/vnd.oci.image.index.v1+json'
MANIFEST = 'application/vnd.oci.image.manifest.v1+json'
CONFIG = 'application/vnd.oci.image.config.v1+json'
EMPTY = 'application/vnd.oci.empty.v1+json'
STATEMENT = 'application/vnd.in-toto+json'
SPDX = 'https://spdx.dev/Document'
SLSA = 'https://slsa.dev/provenance/v1'
IN_TOTO = 'https://in-toto.io/Statement/v1'
LICENCE_FILES = {'usr/share/licenses/moum-buzz-relay/LICENSE', 'usr/share/licenses/moum-buzz-relay/CHANGES.md'}


def check(archive, version, source):
    with tarfile.open(archive) as tar:
        names = {member.name.removeprefix('./'): member for member in tar.getmembers()}

        def raw_blob(descriptor, media_type):
            digest = descriptor['digest']
            if descriptor['mediaType'] != media_type or not re.fullmatch(r'sha256:[0-9a-f]{64}', digest):
                raise ValueError(f'unexpected descriptor {descriptor.get("mediaType")} {digest}')
            raw = tar.extractfile(names['blobs/sha256/' + digest[7:]]).read()
            if len(raw) != descriptor['size'] or hashlib.sha256(raw).hexdigest() != digest[7:]:
                raise ValueError(f'blob {digest} does not match its descriptor')
            return raw

        def blob(descriptor, media_type):
            document = json.loads(raw_blob(descriptor, media_type))
            if media_type in (INDEX, MANIFEST) and (document.get('schemaVersion'), document.get('mediaType')) != (2, media_type):
                raise ValueError(f'{descriptor["digest"]} is not an OCI {media_type}')
            return document

        top, = json.loads(tar.extractfile(names['index.json']).read())['manifests']
        entries = blob(top, INDEX)['manifests']
        image, = [entry for entry in entries if entry.get('platform') == {'os': 'linux', 'architecture': 'arm64'}]
        manifest = blob(image, MANIFEST)
        config = blob(manifest['config'], CONFIG)
        if (config['os'], config['architecture']) != ('linux', 'arm64'):
            raise ValueError('the image config is not linux/arm64')

        predicates = set()
        for entry in entries:
            if entry == image:
                continue
            annotations = entry.get('annotations', {})
            if (entry.get('platform') != {'os': 'unknown', 'architecture': 'unknown'}
                    or annotations.get('vnd.docker.reference.type') != 'attestation-manifest'
                    or annotations.get('vnd.docker.reference.digest') != image['digest']):
                raise ValueError('the index holds an entry that is neither the image nor a statement about it')
            attestation = blob(entry, MANIFEST)
            if blob(attestation['config'], EMPTY) != {} or not attestation['layers']:
                raise ValueError('an attestation manifest has a config or no statement')
            for layer in attestation['layers']:
                statement = blob(layer, STATEMENT)
                subject, = statement['subject']
                if subject['digest'].get('sha256') != image['digest'][7:] or statement.get('_type') != IN_TOTO:
                    raise ValueError('a statement is about another image or is not an in-toto v1 statement')
                kind, payload = statement['predicateType'], statement['predicate']
                if (layer.get('annotations', {}).get('in-toto.io/predicate-type') != kind
                        or kind not in (SPDX, SLSA) or kind in predicates):
                    raise ValueError(f'unexpected or repeated statement {kind}')
                if kind == SPDX and not (payload.get('spdxVersion') and payload.get('packages')):
                    raise ValueError('the SPDX document is incomplete')
                if kind == SLSA and not (payload.get('buildDefinition') and payload.get('runDetails')):
                    raise ValueError('the provenance is incomplete')
                predicates.add(kind)
        if predicates != {SPDX, SLSA}:
            raise ValueError(f'expected one SPDX and one SLSA v1 statement, found {sorted(predicates)}')

        labels = config['config'].get('Labels') or {}
        upstream = labels.get('moum.upstream.revision', '')
        door = version.rpartition('-door.')[2]
        expected = {
            'org.opencontainers.image.version': version,
            'org.opencontainers.image.revision': f'{upstream}+moum-door.{door}',
            'moum.source.revision': source,
            'moum.patched': 'true',
        }
        wrong = {key: labels.get(key) for key, value in expected.items() if labels.get(key) != value}
        if wrong or not re.fullmatch(r'[0-9a-f]{40}', upstream) or not version.startswith(upstream[:8] + '-door.'):
            raise ValueError(f'labels do not describe {version} built from {source}: {wrong or upstream}')

        # The licence files are the last layers the Dockerfile adds, so look from the end.
        missing = set(LICENCE_FILES)
        for layer in reversed(manifest['layers']):
            with tarfile.open(fileobj=tar.extractfile(names['blobs/sha256/' + layer['digest'][7:]]), mode='r|*') as files:
                missing -= {member.name.removeprefix('./') for member in files if member.size > 0}
            if not missing:
                break
        if missing:
            raise ValueError(f'the image lacks {sorted(missing)}')

        return {
            'version': version,
            'sourceRevision': source,
            'upstreamRevision': upstream,
            'index': top['digest'],
            'manifest': image['digest'],
            'config': manifest['config']['digest'],
            'diffIds': config['rootfs']['diff_ids'],
            'created': labels.get('org.opencontainers.image.created'),
            'labels': {key: labels[key] for key in sorted(labels) if key.startswith(('moum.', 'org.opencontainers.image.'))},
        }


if __name__ == '__main__':
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    try:
        print(json.dumps(check(*sys.argv[1:]), indent=2))
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError, tarfile.TarError) as error:
        sys.exit(f'release-check: {error!r}')
