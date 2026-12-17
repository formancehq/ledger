// k6 performance test: mixed_read_write scenario
// Concurrent writers and readers, to measure the impact of reads on writes.
//
// WRITE_MODE selects the write workload:
//   - "world_to_bank": the exact world_to_bank write load (same Numscript bulk
//     @world -> @bank, two hot accounts always cached). Comparing against a
//     world_to_bank run with the same stages isolates the cost of the reads.
//   - "pool" (default): @world -> users:<n> bulks where <n> is drawn from a
//     pool of ACCOUNT_POOL accounts. A pool much larger than what the
//     generation cache holds forces admission preloads from Pebble, so write
//     latency reflects main store read amplification (L0 depth, compaction
//     debt).
//
// Readers run an open model (constant arrival rate) of point reads
// GET /v3/{ledger}/accounts/{address}, on the accounts the writers touch
// (users:<n> in pool mode, world/bank in world_to_bank mode). Point reads are
// served by the main store. An open model avoids coordinated omission: slow
// reads do not reduce the offered read load. READ_RATE=0 disables readers.
//
// Do not set K6_STAGES with this script: it would override the scenarios.
// Use WRITE_STAGES and READ_RATE instead.

import http from 'k6/http';
import { check } from 'k6';
import { Rate, Trend, Counter } from 'k6/metrics';
import { config } from './shared/config.js';
import { bulkUrl, scriptBulkElement, sendBulk } from './shared/http_utils.js';
import { logError } from './shared/log_utils.js';

const WRITE_MODE = __ENV.WRITE_MODE || 'pool';
const BULK_SIZE = parseInt(__ENV.BULK_SIZE || '50');
const BULK_ATOMIC = (__ENV.BULK_ATOMIC || 'true') === 'true';
const ACCOUNT_POOL = parseInt(__ENV.ACCOUNT_POOL || '1000000');

// Writer load shape, same format as K6_STAGES: "1m:400,5m:800,1m:0".
const WRITE_STAGES = __ENV.WRITE_STAGES || '1m:100,5m:400,1m:0';

// Reader load: READ_RATE reads per second for READ_DURATION, started after
// READ_START_DELAY so the written accounts exist before reads begin.
const READ_RATE = parseInt(__ENV.READ_RATE || '2000');
const READ_DURATION = __ENV.READ_DURATION || '5m';
const READ_START_DELAY = __ENV.READ_START_DELAY || '1m';
const READ_PRE_ALLOCATED_VUS = parseInt(__ENV.READ_PRE_ALLOCATED_VUS || '200');
const READ_MAX_VUS = parseInt(__ENV.READ_MAX_VUS || '1000');

if (WRITE_MODE !== 'pool' && WRITE_MODE !== 'world_to_bank') {
  throw new Error(`unknown WRITE_MODE "${WRITE_MODE}" (valid: pool, world_to_bank)`);
}

function parseStages(spec) {
  return spec.split(',').map((stage) => {
    const [duration, target] = stage.trim().split(':');
    return { duration, target: parseInt(target) };
  });
}

const scenarios = {
  writers: {
    executor: 'ramping-vus',
    exec: 'write',
    startVUs: 0,
    stages: parseStages(WRITE_STAGES),
  },
};

if (READ_RATE > 0) {
  scenarios.readers = {
    executor: 'constant-arrival-rate',
    exec: 'read',
    rate: READ_RATE,
    timeUnit: '1s',
    duration: READ_DURATION,
    startTime: READ_START_DELAY,
    preAllocatedVUs: READ_PRE_ALLOCATED_VUS,
    maxVUs: READ_MAX_VUS,
  };
}

export const options = {
  scenarios,
  thresholds: {
    write_errors: ['rate<0.1'],
    read_errors: ['rate<0.1'],
    bulk_latency: ['p(95)<500'],
    read_latency: ['p(95)<100'],
  },
};

const writeErrors = new Rate('write_errors');
const readErrors = new Rate('read_errors');
const bulkLatency = new Trend('bulk_latency', true);
const readLatency = new Trend('read_latency', true);
const transactionsCreated = new Counter('transactions_created');
const readsNotFound = new Counter('reads_not_found');

const writeUrl = bulkUrl(config.httpAddr, config.ledgerName, BULK_ATOMIC);
const accountUrlPrefix = `${config.httpAddr}/v3/${config.ledgerName}/accounts/`;

const POOL_NUMSCRIPT = `vars {
  account $destination
}
send [USD/2 100] (
  source = @world
  destination = $destination
)`;

// Same script and bulk body as world_to_bank.js with USE_NUMSCRIPT=true.
const WORLD_TO_BANK_NUMSCRIPT = `send [USD/2 100] (
  source = @world
  destination = @bank
)`;

const HOT_ACCOUNTS = ['world', 'bank'];

const readParams = { tags: { name: 'GET /accounts/{address}' } };

function poolAccount() {
  return `users:${Math.floor(Math.random() * ACCOUNT_POOL)}`;
}

function buildWorldToBankBody() {
  const elements = [];
  for (let i = 0; i < BULK_SIZE; i++) {
    elements.push(scriptBulkElement(WORLD_TO_BANK_NUMSCRIPT));
  }
  return elements;
}

const worldToBankBody = WRITE_MODE === 'world_to_bank' ? buildWorldToBankBody() : null;

function buildPoolBody() {
  const elements = [];
  for (let i = 0; i < BULK_SIZE; i++) {
    elements.push(scriptBulkElement(POOL_NUMSCRIPT, { destination: poolAccount() }));
  }
  return elements;
}

function readAccount() {
  if (WRITE_MODE === 'world_to_bank') {
    return HOT_ACCOUNTS[Math.floor(Math.random() * HOT_ACCOUNTS.length)];
  }
  return poolAccount();
}

export function write() {
  const body = worldToBankBody || buildPoolBody();

  const startTime = Date.now();
  const response = sendBulk(writeUrl, body);
  bulkLatency.add(Date.now() - startTime);

  const ok = check(response, { 'write status is 200': (r) => r.status === 200 });
  writeErrors.add(!ok);
  if (ok) {
    transactionsCreated.add(BULK_SIZE);
  } else {
    logError(response);
  }
}

export function read() {
  const startTime = Date.now();
  const response = http.get(accountUrlPrefix + readAccount(), readParams);
  readLatency.add(Date.now() - startTime);

  // A 404 is a valid main-store lookup for an account not written yet; it is
  // tracked separately and not counted as an error.
  if (response.status === 404) {
    readsNotFound.add(1);
    readErrors.add(false);
    return;
  }

  const ok = check(response, { 'read status is 200': (r) => r.status === 200 });
  readErrors.add(!ok);
  if (!ok) {
    logError(response);
  }
}
