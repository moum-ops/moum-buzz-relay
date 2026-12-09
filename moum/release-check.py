#!/usr/bin/env python3
"""Check a release archive before it is published.

usage: release-check.py <archive.oci.tar> <version> <source revision> <arch>[,<arch>...]

The archive must hold one index with exactly one linux image for each named
architecture and, for each of those images, BuildKit's SPDX and SLSA statements about
it. Anything else in the index is refused. Every image must carry this build's labels
and the licence files. Prints one JSON object: the index digest and, for each
architecture, the digests, the layer diff ids and the labels.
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


def check(archive, version, source, architectures):
    wanted = architectures.split(',')
    if len(set(wanted)) != len(wanted) or not all(re.fullmatch(r'[a-z0-9]+', arch) for arch in wanted):
        raise ValueError(f'architectures must be a comma-separated list without repeats, got {architectures!r}')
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
        images = {}
        for arch in wanted:
            images[arch], = [entry for entry in entries if entry.get('platform') == {'os': 'linux', 'architecture': arch}]
        subject_of = {image['digest']: arch for arch, image in images.items()}
        if len(subject_of) != len(images):
            raise ValueError('two architectures name the same image manifest')

        # Every other entry must be a statement about one of the named images.
        statements = {arch: set() for arch in wanted}
        for entry in entries:
            if any(entry is image for image in images.values()):
                continue
            annotations = entry.get('annotations', {})
            arch = subject_of.get(annotations.get('vnd.docker.reference.digest'))
            if (arch is None or entry.get('platform') != {'os': 'unknown', 'architecture': 'unknown'}
                    or annotations.get('vnd.docker.reference.type') != 'attestation-manifest'):
                raise ValueError('the index holds an entry that is neither a named image nor a statement about one')
            attestation = blob(entry, MANIFEST)
            if blob(attestation['config'], EMPTY) != {} or not attestation['layers']:
                raise ValueError('an attestation manifest has a config or no statement')
            for layer in attestation['layers']:
                statement = blob(layer, STATEMENT)
                subject, = statement['subject']
                if subject['digest'].get('sha256') != images[arch]['digest'][7:] or statement.get('_type') != IN_TOTO:
                    raise ValueError('a statement is about another image or is not an in-toto v1 statement')
                kind, payload = statement['predicateType'], statement['predicate']
                if (layer.get('annotations', {}).get('in-toto.io/predicate-type') != kind
                        or kind not in (SPDX, SLSA) or kind in statements[arch]):
                    raise ValueError(f'unexpected or repeated statement {kind} for linux/{arch}')
                if kind == SPDX and not (payload.get('spdxVersion') and payload.get('packages')):
                    raise ValueError('the SPDX document is incomplete')
                if kind == SLSA and not (payload.get('buildDefinition') and payload.get('runDetails')):
                    raise ValueError('the provenance is incomplete')
                statements[arch].add(kind)
        incomplete = {arch: sorted(found) for arch, found in statements.items() if found != {SPDX, SLSA}}
        if incomplete:
            raise ValueError(f'expected one SPDX and one SLSA v1 statement for each image, found {incomplete}')

        door = version.rpartition('-door.')[2]
        platforms, upstreams = {}, set()
        for arch, image in images.items():
            manifest = blob(image, MANIFEST)
            config = blob(manifest['config'], CONFIG)
            if (config['os'], config['architecture']) != ('linux', arch):
                raise ValueError(f'the image config is not linux/{arch}')

            labels = config['config'].get('Labels') or {}
            upstream = labels.get('moum.upstream.revision', '')
            expected = {
                'org.opencontainers.image.version': version,
                'org.opencontainers.image.revision': f'{upstream}+moum-door.{door}',
                'moum.source.revision': source,
                'moum.patched': 'true',
            }
            wrong = {key: labels.get(key) for key, value in expected.items() if labels.get(key) != value}
            if wrong or not re.fullmatch(r'[0-9a-f]{40}', upstream) or not version.startswith(upstream[:8] + '-door.'):
                raise ValueError(f'linux/{arch} labels do not describe {version} built from {source}: {wrong or upstream}')
            upstreams.add(upstream)

            # The licence files are the last layers the Dockerfile adds, so look from the end.
            missing = set(LICENCE_FILES)
            for layer in reversed(manifest['layers']):
                with tarfile.open(fileobj=tar.extractfile(names['blobs/sha256/' + layer['digest'][7:]]), mode='r|*') as files:
                    missing -= {member.name.removeprefix('./') for member in files if member.size > 0}
                if not missing:
                    break
            if missing:
                raise ValueError(f'the linux/{arch} image lacks {sorted(missing)}')

            platforms[arch] = {
                'manifest': image['digest'],
                'config': manifest['config']['digest'],
                'diffIds': config['rootfs']['diff_ids'],
                'created': labels.get('org.opencontainers.image.created'),
                'labels': {key: labels[key] for key in sorted(labels) if key.startswith(('moum.', 'org.opencontainers.image.'))},
            }
        upstream, = upstreams

        return {
            'version': version,
            'sourceRevision': source,
            'upstreamRevision': upstream,
            'index': top['digest'],
            'platforms': platforms,
        }


if __name__ == '__main__':
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    try:
        print(json.dumps(check(*sys.argv[1:]), indent=2))
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError, tarfile.TarError) as error:
        sys.exit(f'release-check: {error!r}')
