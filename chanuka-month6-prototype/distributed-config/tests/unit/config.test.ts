import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, it } from 'node:test';
import { buildConfig, parsePeers, quorum, validate } from '../../node/src/config/index.ts';
import { parseYaml } from '../../node/src/config/yaml.ts';

const here = dirname(fileURLToPath(import.meta.url));
const CONFIG_FILE = join(here, '..', '..', 'node', 'config.yaml');

describe('parseYaml', () => {
  it('parses nested mappings and coerces scalar types', () => {
    const parsed = parseYaml(
      ['a:', '  b: 1', '  c: true', '  d: hello', '  e: "quoted: value"', '  f: null'].join('\n'),
      {},
    ) as Record<string, Record<string, unknown>>;
    assert.deepEqual(parsed.a, { b: 1, c: true, d: 'hello', e: 'quoted: value', f: null });
  });

  it('strips comments but keeps # inside quotes', () => {
    const parsed = parseYaml(['# leading', 'a: 1 # trailing', 'b: "x # y"'].join('\n'), {}) as Record<string, unknown>;
    assert.deepEqual(parsed, { a: 1, b: 'x # y' });
  });

  it('parses block sequences', () => {
    const parsed = parseYaml(['list:', '  - one', '  - two'].join('\n'), {}) as Record<string, unknown>;
    assert.deepEqual(parsed.list, ['one', 'two']);
  });

  it('interpolates environment variables with defaults', () => {
    const source = 'a: ${SET_VAR:-fallback}\nb: ${MISSING_VAR:-7}\nc: ${EMPTY_VAR:-used}';
    const parsed = parseYaml(source, { SET_VAR: 'from-env', EMPTY_VAR: '' }) as Record<string, unknown>;
    assert.deepEqual(parsed, { a: 'from-env', b: 7, c: 'used' });
  });

  it('rejects odd indentation rather than guessing', () => {
    assert.throws(() => parseYaml('a:\n   b: 1', {}), /multiple of 2 spaces/);
  });
});

describe('parsePeers', () => {
  it('parses an id=host:port list', () => {
    assert.deepEqual(parsePeers('node-1=a:9080, node-2=b:9080'), [
      { id: 'node-1', address: 'a:9080' },
      { id: 'node-2', address: 'b:9080' },
    ]);
  });

  it('rejects malformed and duplicate entries', () => {
    assert.throws(() => parsePeers('node-1'), /malformed peer/);
    assert.throws(() => parsePeers('node-1=nohostport'), /malformed peer/);
    assert.throws(() => parsePeers('node-1=a:1,node-1=b:1'), /duplicate peer ids/);
  });
});

describe('quorum', () => {
  it('is a strict majority', () => {
    assert.equal(quorum(1), 1);
    assert.equal(quorum(3), 2);
    assert.equal(quorum(4), 3);
    assert.equal(quorum(5), 3);
  });
});

describe('shipped config.yaml', () => {
  it('loads with default environment and satisfies the timing invariants', async () => {
    const config = buildConfig(parseYaml(await readFile(CONFIG_FILE, 'utf8'), {}));
    assert.equal(config.node.id, 'node-1');
    assert.equal(config.cluster.peers.length, 3);
    assert.equal(config.raft.preVote, true);
    assert.doesNotThrow(() => validate(config));
  });

  it('honours environment overrides', async () => {
    const source = await readFile(CONFIG_FILE, 'utf8');
    const config = buildConfig(
      parseYaml(source, {
        NODE_ID: 'node-3',
        NODE_ADVERTISE: 'node-3:9080',
        HEARTBEAT_INTERVAL_MS: '75',
        API_PORT: '9999',
      }),
    );
    assert.equal(config.node.id, 'node-3');
    assert.equal(config.raft.heartbeatIntervalMs, 75);
    assert.equal(config.server.apiPort, 9999);
  });
});

describe('validate', () => {
  const base = async () => buildConfig(parseYaml(await readFile(CONFIG_FILE, 'utf8'), {}));

  it('requires the node to be a member of its own cluster', async () => {
    const config = await base();
    config.node.id = 'node-9';
    assert.throws(() => validate(config), /must include this node/);
  });

  it('requires at least three members', async () => {
    const config = await base();
    config.cluster.peers = config.cluster.peers.slice(0, 2);
    assert.throws(() => validate(config), /at least 3 members/);
  });

  it('requires randomised election timeouts', async () => {
    const config = await base();
    config.raft.electionTimeoutMaxMs = config.raft.electionTimeoutMinMs;
    assert.throws(() => validate(config), /must be < raft.electionTimeoutMaxMs/);
  });

  it('requires election timeout to dominate the heartbeat interval', async () => {
    const config = await base();
    config.raft.heartbeatIntervalMs = config.raft.electionTimeoutMinMs;
    assert.throws(() => validate(config), /at least 3x/);
  });

  it('requires the RPC deadline to be shorter than an election timeout', async () => {
    const config = await base();
    config.raft.rpcTimeoutMs = config.raft.electionTimeoutMinMs + 1;
    assert.throws(() => validate(config), /rpcTimeoutMs must be </);
  });

  it('rejects sharing one port between the client and peer listeners', async () => {
    const config = await base();
    config.server.peerPort = config.server.apiPort;
    assert.throws(() => validate(config), /must differ/);
  });
});
