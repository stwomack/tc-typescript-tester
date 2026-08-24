/**
 * Verify a Temporal Cloud namespace can connect AND run a workflow.
 *
 * Reads TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE and TEMPORAL_API_KEY from .env (see
 * .env.example), then:
 *
 *   1. issues a DescribeNamespace RPC,
 *   2. runs an in-process worker and executes a workflow end to end.
 *
 * Step 2 is the real proof: it exercises task-queue polling in both directions, which
 * a DescribeNamespace call alone does not.
 */
import { randomUUID } from 'node:crypto';
import { config as loadDotenv } from 'dotenv';
import { Client, Connection, WorkflowFailedError } from '@temporalio/client';
import { TimeoutFailure } from '@temporalio/common';
import { DefaultLogger, NativeConnection, Runtime, Worker } from '@temporalio/worker';

const REQUIRED_VARS = ['TEMPORAL_ADDRESS', 'TEMPORAL_NAMESPACE', 'TEMPORAL_API_KEY'] as const;

/** Bound the end-to-end check so a task queue nobody polls fails instead of hanging. */
const WORKFLOW_TIMEOUT_SECONDS = 30;

const activities = {
  async sayHello(name: string): Promise<string> {
    return `Hello, ${name}!`;
  },
};

/** Return the required settings, or exit with a list of what's missing. */
function loadConfig(): Record<string, string> {
  loadDotenv({ quiet: true });

  const config: Record<string, string> = {};
  const missing: string[] = [];
  for (const name of REQUIRED_VARS) {
    const value = (process.env[name] ?? '').trim();
    if (value === '') {
      missing.push(name);
    } else {
      config[name] = value;
    }
  }

  if (missing.length > 0) {
    console.error(
      `Missing required variable(s): ${missing.join(', ')}\n` +
        'Set them in .env (see .env.example) or in the environment.'
    );
    process.exit(1);
  }
  return config;
}

async function run(): Promise<number> {
  const config = loadConfig();
  const address = config.TEMPORAL_ADDRESS;
  const namespace = config.TEMPORAL_NAMESPACE;
  const apiKey = config.TEMPORAL_API_KEY;

  // The worker logs its lifecycle at info; keep the check's output to just its own lines.
  Runtime.install({ logger: new DefaultLogger('WARN') });

  let connection: Connection;
  try {
    connection = await Connection.connect({ address, tls: true, apiKey });

    // Confirm we can actually make an RPC against this namespace, not just complete
    // a TLS handshake.
    await connection.workflowService.describeNamespace({ namespace });
  } catch (e) {
    console.error(`Connection to ${namespace} at ${address} failed: ${e}`);
    return 1;
  }

  console.log(`Connected to ${namespace} at ${address}`);

  // Unique per run so a leftover worker or workflow from an earlier run can't satisfy
  // this check and make a broken setup look healthy.
  const runId = randomUUID().replace(/-/g, '').slice(0, 8);
  const taskQueue = `connectivity-check-${runId}`;

  // The worker needs its own native connection; the client's gRPC one is not reusable.
  let nativeConnection: NativeConnection | undefined;
  let worker: Worker | undefined;
  let workerRun: Promise<void> | undefined;
  try {
    nativeConnection = await NativeConnection.connect({ address, tls: true, apiKey });
    worker = await Worker.create({
      connection: nativeConnection,
      namespace,
      taskQueue,
      workflowsPath: require.resolve('./workflows'),
      activities,
    });
    workerRun = worker.run();

    const client = new Client({ connection, namespace });
    const result = await client.workflow.execute('greetingWorkflow', {
      args: ['Temporal'],
      taskQueue,
      workflowId: `connectivity-check-${runId}`,
      workflowExecutionTimeout: `${WORKFLOW_TIMEOUT_SECONDS} seconds`,
    });

    const expected = 'Hello, Temporal!';
    if (result !== expected) {
      console.error(`Unexpected result: ${result} (expected ${expected})`);
      return 1;
    }
    console.log(`Workflow completed: ${result}`);
    return 0;
  } catch (e) {
    // A timeout here means nothing polled the task queue, which is a very different
    // diagnosis from workflow code raising -- don't conflate them.
    if (e instanceof WorkflowFailedError && e.cause instanceof TimeoutFailure) {
      console.error(
        `Workflow timed out after ${WORKFLOW_TIMEOUT_SECONDS}s on task queue ` +
          `'${taskQueue}': nothing picked it up.`
      );
    } else if (e instanceof WorkflowFailedError) {
      console.error(`Workflow started but failed: ${e.cause ?? e}`);
    } else {
      console.error(`Could not execute workflow: ${e}`);
    }
    return 1;
  } finally {
    worker?.shutdown();
    await workerRun?.catch(() => undefined);
    await nativeConnection?.close();
    await connection.close();
  }
}

run().then(
  (code) => process.exit(code),
  (e) => {
    console.error(e);
    process.exit(1);
  }
);
