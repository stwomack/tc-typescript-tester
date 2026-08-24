# tc-typescript-tester

Checks that a Temporal Cloud namespace is reachable *and* can actually run work: it
connects with an API key, calls `DescribeNamespace`, then starts an in-process worker
and executes a workflow end to end.

## Use

```bash
cp .env.example .env    # then fill in TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE, TEMPORAL_API_KEY
./test.sh
```

Success (exit 0):

```
Connected to your-namespace.a1b2c3 at your-namespace.a1b2c3.tmprl.cloud:7233
Workflow completed: Hello, Temporal!
```

Any failure exits 1 and prints the reason to stderr. `Workflow timed out ... nothing
picked it up` means the connection is fine but no worker serviced the task queue.

Requires Node 18+. `test.sh` runs `npm install` and `tsc` on first use. `.env` holds a
live credential and is gitignored.

The check is two source files rather than one: the TypeScript SDK bundles workflow code
for a sandboxed isolate, so a workflow cannot live in the same module as the client and
worker that import Node APIs. `src/workflows.ts` holds the workflow, `src/check.ts`
everything else.
