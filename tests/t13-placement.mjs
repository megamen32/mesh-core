// Fixture workers use a private shared receipt directory. Each line in effects is one execution.
import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import assert from 'node:assert/strict';

if (process.argv[2] === '--worker') {
  const [, , , dir, id, node, fault] = process.argv;
  if (fault === 'before') process.exit(23);
  if (!existsSync(dir + '/' + id)) {
    appendFileSync(dir + '/effects', id + '\n');
    writeFileSync(dir + '/' + id, node);
  }
  if (fault === 'after') process.exit(23);
}

export async function checkPlacement(client, directory) {
  for (const fault of ['before', 'after']) {
    const task = { task_id: 'test-' + fault, class: 'fixture', limits: { deadline_s: 10, max_attempts: 2 } };
    // Caller supplies reachable nodes. Model the home partition by excluding its four hosts.
    const request = { task, nodes: ['fi', 'vusa'].map(node_id => ({ node_id })),
      hop_info: { local_host_id: 'fi' } };
    const first = (await client.place(request)).next;
    assert.deepEqual(first, { task_id: task.task_id, node_id: 'fi' });
    const worker = (plan, mode) => spawnSync(process.execPath,
      [new URL(import.meta.url).pathname, '--worker', directory, plan.task_id, plan.node_id, mode],
      { timeout: 3000 }).status;
    assert.equal(worker(first, fault), 23);
    const next = (await client.place({ ...request, nodes: [{ node_id: 'vusa' }], failed_nodes: ['fi'] })).next;
    assert.deepEqual(next, { task_id: task.task_id, node_id: 'vusa' });
    assert.equal(worker(next, 'retry'), 0);
    const count = readFileSync(directory + '/effects', 'utf8').split('\n').filter(id => id === task.task_id).length;
    assert.equal(count, 1);
    assert.equal(readFileSync(directory + '/' + task.task_id, 'utf8'), fault === 'before' ? 'vusa' : 'fi');
    console.log('C', fault, 'fi -> vusa, executions', count);
  }
}
