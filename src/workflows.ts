import { proxyActivities } from '@temporalio/workflow';

// Workflow code is bundled for the sandboxed isolate, so this file must not import
// anything from the worker or client. The activity is referenced by shape only.
const { sayHello } = proxyActivities<{ sayHello(name: string): Promise<string> }>({
  startToCloseTimeout: '10 seconds',
});

export async function greetingWorkflow(name: string): Promise<string> {
  return await sayHello(name);
}
