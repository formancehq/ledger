// Exercise Numscript input checkpoints while a shared metadata value changes.

import { Counter, Rate, Trend } from 'k6/metrics';
import { config } from './shared/config.js';
import { buildOptions } from './shared/options.js';
import { bulkUrl, scriptBulkElement, sendBulk, checkBulkSuccess } from './shared/http_utils.js';
import { logError } from './shared/log_utils.js';

const BULK_SIZE = parseInt(__ENV.BULK_SIZE || '50', 10);
const url = bulkUrl(config.httpAddr, config.ledgerName, true);

const routeScript = `vars { string $destination }
set_account_meta(@perf:routing, "destination", $destination)
send [USD/2 1] (
  source = @world
  destination = @perf:routing
)`;

const transferScript = `vars {
  account $destination = meta(@perf:routing, "destination")
}
send [USD/2 100] (
  source = @world
  destination = $destination
)`;

const transfers = Array.from({ length: BULK_SIZE }, () => scriptBulkElement(transferScript));

const errorRate = new Rate('errors');
const bulkLatency = new Trend('bulk_latency', true);
const transactionsCreated = new Counter('transactions_created');
const staleInputs = new Counter('stale_inputs');
const coverageMisses = new Counter('coverage_misses');

export const options = buildOptions(config);

export function setup() {
  const response = sendBulk(url, [scriptBulkElement(routeScript, { destination: 'perf:bank:a' })]);
  if (!checkBulkSuccess(response)) {
    throw new Error(`Failed to initialize routing metadata: ${response.status} ${response.body}`);
  }
}

export default function () {
  // Every VU alternates the same key between two valid accounts. Other VUs
  // can change it after a transfer is admitted but before its Raft apply.
  const destination = (__VU + __ITER) % 2 === 0 ? 'perf:bank:a' : 'perf:bank:b';
  const route = sendBulk(url, [scriptBulkElement(routeScript, { destination })]);
  if (!checkBulkSuccess(route)) {
    errorRate.add(1);
    logError(route);
    return;
  }

  const startTime = Date.now();
  const response = sendBulk(url, transfers);
  bulkLatency.add(Date.now() - startTime);

  if (!checkBulkSuccess(response)) {
    errorRate.add(1);
    if (/"errorCode"\s*:\s*"STALE_INPUTS_RESOLUTION"/.test(response.body || '')) {
      staleInputs.add(1);
    }
    if (/"errorCode"\s*:\s*"COVERAGE_MISS"/.test(response.body || '')) {
      coverageMisses.add(1);
    }
    logError(response);
  } else {
    errorRate.add(0);
    transactionsCreated.add(BULK_SIZE);
  }
}
