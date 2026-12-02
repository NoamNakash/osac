"""Read AWX credentials into memory for the explicitly selected test cluster."""

import base64
import json
import os
import subprocess

if os.environ.get('AWX_BOUNDARY_RUN') != '1':
    raise RuntimeError('Set AWX_BOUNDARY_RUN=1 only for an authorized live test deployment')

KUBE = [
    'kubectl', '--kubeconfig', os.environ['KUBECONFIG'],
    '--context', os.environ['AWX_KUBE_CONTEXT'],
    '-n', os.environ['AWX_NAMESPACE'],
]


def secret(name, key):
    data = json.loads(subprocess.check_output(KUBE + ['get', 'secret', name, '-o', 'json']))
    return base64.b64decode(data['data'][key]).decode().strip()
