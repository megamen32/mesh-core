import json
import subprocess
import sys
import unittest
from pathlib import Path

RENDER = Path(__file__).with_name('render.py')
PIN = 'registry.example/mesh-core@sha256:' + 'a' * 64
PROXY = 'registry.example/proxy@sha256:' + 'b' * 64


class K3sControllerManifest(unittest.TestCase):
    def manifest(self, image=PIN):
        return subprocess.run([sys.executable, str(RENDER), '--namespace', 'meshcompute', '--image', image,
                               '--proxy-image', PROXY, '--config-secret', 'meshcompute-controller-config',
                               '--token-secret', 'meshcompute-gateway-token'], capture_output=True, text=True)

    def test_controller_is_not_pinned_and_uses_internal_service(self):
        result = self.manifest()
        self.assertEqual(result.returncode, 0, result.stderr)
        items = json.loads(result.stdout)['items']
        deployment = next(x for x in items if x['kind'] == 'Deployment')
        spec = deployment['spec']['template']['spec']
        self.assertEqual(deployment['spec']['strategy']['type'], 'Recreate')
        self.assertEqual(deployment['spec']['replicas'], 1)
        self.assertNotIn('nodeName', spec)
        self.assertNotIn('nodeSelector', spec)
        self.assertNotIn('hostNetwork', spec)
        self.assertFalse(spec['automountServiceAccountToken'])
        self.assertTrue(spec['securityContext']['runAsNonRoot'])
        self.assertTrue(all('hostPath' not in v for v in spec['volumes']))
        for c in spec['containers']:
            self.assertIn('@sha256:', c['image'])
            self.assertFalse(c['securityContext']['allowPrivilegeEscalation'])
            self.assertEqual(c['securityContext']['capabilities']['drop'], ['ALL'])
            self.assertTrue(c['securityContext']['readOnlyRootFilesystem'])
        controller = next(c for c in spec['containers'] if c['name'] == 'controller')
        token = next(x for x in controller['env'] if x['name'] == 'MESH_GATEWAY_TOKEN')
        self.assertEqual(token['valueFrom']['secretKeyRef']['name'], 'meshcompute-gateway-token')
        self.assertNotIn('value', token)
        self.assertIn('exec', controller['readinessProbe'])
        service = next(x for x in items if x['kind'] == 'Service')
        self.assertEqual(service['spec']['type'], 'ClusterIP')
        self.assertFalse(any('nodePort' in p for p in service['spec']['ports']))
        cfg = next(x['data']['nginx.conf'] for x in items if x['kind'] == 'ConfigMap')
        for route in ('/v1/models', '/v1/embeddings', '/v1/chat/completions', '/v1/audio/transcriptions'):
            self.assertIn('location = ' + route, cfg)
        self.assertIn('location / { return 404; }', cfg)
        self.assertIn('Authorization $http_authorization', cfg)
        self.assertNotIn('/v1/jobs', cfg)

    def test_unpinned_image_is_rejected(self):
        self.assertNotEqual(self.manifest('registry.example/mesh-core:latest').returncode, 0)


if __name__ == '__main__':
    unittest.main()
