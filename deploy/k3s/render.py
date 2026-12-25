"""Render the internal MeshCompute controller; credentials and image pins are operator inputs."""
import argparse
import json
import re

PROXY = '''pid /tmp/nginx.pid;
error_log stderr;
events { worker_connections 128; }
http {
  access_log off;
  client_body_temp_path /tmp/client-body;
  proxy_temp_path /tmp/proxy;
  fastcgi_temp_path /tmp/fastcgi;
  uwsgi_temp_path /tmp/uwsgi;
  scgi_temp_path /tmp/scgi;
  client_max_body_size 100m;
  server {
    listen 8080;
    proxy_http_version 1.1;
    proxy_connect_timeout 5s;
    proxy_read_timeout 905s;
    proxy_send_timeout 905s;
    proxy_buffering off;
    proxy_request_buffering off;
    proxy_set_header Authorization $http_authorization;
    location = /v1/models { proxy_pass http://127.0.0.1:19000; }
    location = /v1/embeddings { proxy_pass http://127.0.0.1:19000; }
    location = /v1/chat/completions { proxy_pass http://127.0.0.1:19000; }
    location = /v1/audio/transcriptions { proxy_pass http://127.0.0.1:19000; }
    location / { return 404; }
  }
}
'''


def name(value):
    if len(value) > 63 or not re.fullmatch(r'[a-z0-9](?:[a-z0-9-]*[a-z0-9])?', value):
        raise argparse.ArgumentTypeError('expected a Kubernetes DNS label')
    return value


def pinned(value):
    if not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}', value):
        raise argparse.ArgumentTypeError('expected an operator-pinned OCI image digest')
    return value


def render(args):
    labels = {'app.kubernetes.io/name': 'meshcompute-controller'}
    def metadata(value):
        return {'name': value, 'namespace': args.namespace, 'labels': labels}
    configmap = {'apiVersion': 'v1', 'kind': 'ConfigMap', 'metadata': metadata('meshcompute-proxy'),
                 'data': {'nginx.conf': PROXY}}
    security = {'allowPrivilegeEscalation': False, 'readOnlyRootFilesystem': True, 'capabilities': {'drop': ['ALL']}}
    controller = {
        'name': 'controller', 'image': args.image, 'imagePullPolicy': 'IfNotPresent', 'securityContext': security,
        'command': ['python3', '/usr/local/bin/meshcompute-controller.py'],
        'env': [{'name': 'MESH_GATEWAY_TOKEN', 'valueFrom': {'secretKeyRef': {'name': args.token_secret, 'key': 'token'}}},
                {'name': 'PYTHONDONTWRITEBYTECODE', 'value': '1'}],
        'ports': [{'name': 'mesh-peer', 'containerPort': 17668, 'protocol': 'UDP'}],
        'resources': {'requests': {'cpu': '100m', 'memory': '128Mi'}, 'limits': {'cpu': '2', 'memory': '1Gi'}},
        'readinessProbe': {'exec': {'command': ['python3', '/usr/local/bin/meshcompute-controller.py', '--ready']},
                           'periodSeconds': 5, 'timeoutSeconds': 3},
        'volumeMounts': [{'name': 'run', 'mountPath': '/run/meshcompute'},
                         {'name': 'config', 'mountPath': '/etc/meshcompute', 'readOnly': True},
                         {'name': 'controller-tmp', 'mountPath': '/tmp'}],
    }
    proxy = {
        'name': 'proxy', 'image': args.proxy_image, 'imagePullPolicy': 'IfNotPresent', 'securityContext': security,
        'command': ['nginx', '-c', '/etc/meshcompute-proxy/nginx.conf', '-g', 'daemon off;'],
        'ports': [{'name': 'http', 'containerPort': 8080}],
        'readinessProbe': {'tcpSocket': {'port': 'http'}, 'periodSeconds': 5},
        'resources': {'requests': {'cpu': '25m', 'memory': '32Mi'}, 'limits': {'cpu': '500m', 'memory': '128Mi'}},
        'volumeMounts': [{'name': 'proxy-config', 'mountPath': '/etc/meshcompute-proxy', 'readOnly': True},
                         {'name': 'proxy-tmp', 'mountPath': '/tmp'}],
    }
    deployment = {'apiVersion': 'apps/v1', 'kind': 'Deployment', 'metadata': metadata('meshcompute-controller'),
                  'spec': {'replicas': 1, 'strategy': {'type': 'Recreate'}, 'selector': {'matchLabels': labels},
                           'template': {'metadata': {'labels': labels}, 'spec': {
                               'automountServiceAccountToken': False, 'terminationGracePeriodSeconds': 930,
                               'securityContext': {'runAsNonRoot': True, 'runAsUser': 10001, 'runAsGroup': 10001,
                                                   'fsGroup': 10001, 'seccompProfile': {'type': 'RuntimeDefault'}},
                               'containers': [controller, proxy],
                               'volumes': [{'name': 'run', 'emptyDir': {'sizeLimit': '64Mi'}},
                                           {'name': 'controller-tmp', 'emptyDir': {'sizeLimit': '100Mi'}},
                                           {'name': 'proxy-tmp', 'emptyDir': {'sizeLimit': '128Mi'}},
                                           {'name': 'config', 'secret': {'secretName': args.config_secret, 'defaultMode': 0o440}},
                                           {'name': 'proxy-config', 'configMap': {'name': 'meshcompute-proxy'}}],
                           }}}}
    service = {'apiVersion': 'v1', 'kind': 'Service', 'metadata': metadata('meshcompute-controller'),
               'spec': {'type': 'ClusterIP', 'selector': labels, 'ports': [
                   {'name': 'http', 'port': 8080, 'targetPort': 'http'},
                   {'name': 'mesh-peer', 'port': 17668, 'targetPort': 'mesh-peer', 'protocol': 'UDP'}]}}
    return {'apiVersion': 'v1', 'kind': 'List', 'items': [configmap, deployment, service]}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--namespace', required=True, type=name)
    p.add_argument('--image', required=True, type=pinned)
    p.add_argument('--proxy-image', required=True, type=pinned)
    p.add_argument('--config-secret', required=True, type=name)
    p.add_argument('--token-secret', required=True, type=name)
    print(json.dumps(render(p.parse_args()), indent=2))


if __name__ == '__main__':
    main()
