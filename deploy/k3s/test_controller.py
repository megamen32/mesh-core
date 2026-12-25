import copy
import unittest
from controller import validate_config


class ControllerPolicy(unittest.TestCase):
    def setUp(self):
        self.nodes = ['node-a', 'node-b']
        self.mesh = {'use_n0_public_relays': False, 'peers': [{'node_id': n} for n in self.nodes]}
        self.executor = {'task_max_deadline_s': 300, 'executors': {}}
        self.gateway = {'timeout_s': 300, 'routes': [], 'trusted_images': [],
                        'chat_task': {'class': 'gemma4:text', 'model': 'gemma4:latest', 'deadline_s': 180, 'local_nodes': self.nodes},
                        'embedding_task': {'class': 'embeddings', 'deadline_s': 180,
                                           'preference_policy': {'allow_cloud': False, 'allow_cold_start': True, 'local_nodes': self.nodes}}}

    def test_explicit_local_fleet_is_accepted(self):
        validate_config(self.mesh, self.executor, self.gateway)

    def test_gigaam_local_task_policy(self):
        config = copy.deepcopy(self.gateway)
        config['stt_task'] = {'class': 'stt:gigaam-v3', 'model': 'gigaam-v3',
                              'deadline_s': 90, 'local_nodes': self.nodes}
        validate_config(self.mesh, self.executor, config)
        for patch in ({'local_nodes': ['unknown']}, {'model': 'other'}, {'deadline_s': 301}, {'class': 'embeddings'}):
            bad = copy.deepcopy(config)
            bad['stt_task'].update(patch)
            with self.assertRaises(ValueError):
                validate_config(self.mesh, self.executor, bad)

    def test_missing_or_cloud_embedding_assignment_refused(self):
        for policy in ({'allow_cloud': True, 'local_nodes': self.nodes}, {'allow_cloud': False, 'local_nodes': []}, {'local_nodes': self.nodes}):
            config = copy.deepcopy(self.gateway)
            config['embedding_task']['preference_policy'] = policy
            with self.assertRaises(ValueError):
                validate_config(self.mesh, self.executor, config)

    def test_no_unknown_peers_or_adapters(self):
        config = copy.deepcopy(self.gateway)
        config['chat_task']['local_nodes'] = ['unknown']
        with self.assertRaises(ValueError):
            validate_config(self.mesh, self.executor, config)
        config = copy.deepcopy(self.gateway)
        config['adapters'] = [{'endpoint': '127.0.0.1:1234'}]
        with self.assertRaises(ValueError):
            validate_config(self.mesh, self.executor, config)

    def test_controller_cannot_execute_locally_or_fall_back_via_public_relays(self):
        for mesh, executor in [({**self.mesh, 'use_n0_public_relays': True}, self.executor),
                               ({**self.mesh, 'jobs': {'x': {}}}, self.executor),
                               (self.mesh, {**self.executor, 'executors': {'x': ['test']}})]:
            with self.assertRaises(ValueError):
                validate_config(mesh, executor, self.gateway)


if __name__ == '__main__':
    unittest.main()
