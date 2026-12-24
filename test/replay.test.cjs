const assert = require('node:assert/strict');
const test = require('node:test');
const { FetchSandbox } = require('../dist/nodes/FetchSandbox/FetchSandbox.node.js');
const { runReplayOperation: run } = require('../dist/nodes/FetchSandbox/replay.js');

const node = { name: 'FetchSandbox', type: 'n8n-nodes-fetchsandbox.fetchSandbox', typeVersion: 1 };
const runReplayOperation = (...args) => run(node, ...args);

const session_id = 'owned-session';
const run_id = 'vr_' + 'a'.repeat(32);
const job_id = 'b'.repeat(32);
const contract_digest = 'c'.repeat(64);
const ok = (body) => ({ statusCode: 200, body });

const savedSession = 'vs_0123456789ab';
const savedWorkflow = { workflow_id: 'zendesk-replay' };
const configuredSaved = {
  session_id: savedSession, run_id, contract_digest, required_checks: ['baseline', 'duplicate_delivery'],
};
const receiptPath = '/runs/123a?flow=' + run_id;
const savedJob = { status: 'done', receipt_url: receiptPath };
const savedSnapshot = (status, actual) => ({
  sandbox_id: '123a',
  flow_run_id: run_id,
  workflow_result: { receipt_verification: {
    scope: 'application_workflow_v1',
    checks: [{ id: 'baseline', status: 'held', provider_counts: [
      { provider: 'zendesk', collection: 'tickets', expected: 1, actual: 1 },
    ] }, { id: 'duplicate_delivery', status, provider_counts: [
      { provider: 'zendesk', collection: 'tickets', expected: 1, actual },
    ] }],
  } },
});

function transport(responses, calls) {
  return async (request) => {
    calls.push(request);
    assert.ok(responses.length, 'Unexpected FetchSandbox request');
    return ok(responses.shift());
  };
}

test('only enables the managed Zendesk binding with an explicit connection opt-in', async () => {
  for (const optIn of [true, false, undefined]) {
    const calls = [];
    await runReplayOperation('connectWorkflow', {
      ...savedWorkflow, session_id: savedSession, webhook_replay: {}, managed_zendesk_twin: optIn,
    }, '', '', transport([{ status: 'registered' }], calls));
    assert.equal(calls[0].body.managed_zendesk_twin, optIn === true ? true : undefined);
  }
});

test('Run Saved Check emits independently observed counts and hides internal job IDs', async () => {
  for (const [status, actual, score] of [['held', 1, 1], ['violated', 2, 0]]) {
    const calls = [];
    const send = transport([
      { session_id: savedSession }, configuredSaved, { ready: true }, { job_id }, savedJob, savedSnapshot(status, actual),
    ], calls);
    const result = await new FetchSandbox().execute.call({
      getNodeParameter: (name) => ({
        operation: 'runSavedReplay', workflowId: { value: 'zendesk-replay' }, reviewedVersion: contract_digest,
      })[name],
      getNode: () => node,
      getInputData: () => [{ json: { workflow_id: 'different-workflow', job_id: 'untrusted' } }],
      getExecutionCancelSignal: () => undefined,
      helpers: { httpRequestWithAuthentication: (_, request) => send(request) },
    });
    assert.deepEqual(result[0][0].json, {
      receipt_url: 'https://fetchsandbox.com' + receiptPath,
      rule_status: score ? 'passed' : 'failed', score,
      suite_status: score ? 'passed' : 'failed',
      scenarios: [
        { id: 'baseline', status: 'held', effects: [{ provider: 'zendesk', collection: 'tickets', expected: 1, actual: 1 }] },
        { id: 'duplicate_delivery', status, effects: [{ provider: 'zendesk', collection: 'tickets', expected: 1, actual }] },
      ],
      expected_count: 1, observed_count: actual,
      effects: [{ provider: 'zendesk', collection: 'tickets', expected: 1, actual }],
    });
    assert.deepEqual(calls.map(({ method, url }) => [method, new URL(url).pathname]), [
      ['POST', '/api/mcp/n8n/workflows/zendesk-replay/prepare'],
      ['POST', '/api/mcp/validate_integration'],
      ['POST', '/api/mcp/validate_integration'],
      ['POST', '/api/mcp/validate_integration'],
      ['GET', '/api/mcp/jobs/' + job_id],
      ['GET', '/api/snapshots/123a/' + run_id],
    ]);
    assert.deepEqual(calls[1].body, { session_id: savedSession, suite: 'application_workflow_v1', approved_contract_digest: contract_digest });
  }
});

test('Run Saved Check stops at failed preflight without starting a job or awarding a score', async () => {
  const calls = [];
  const result = await runReplayOperation('runSavedReplay', savedWorkflow, '', contract_digest, transport([
    { session_id: savedSession }, configuredSaved, { ready: false, blocker: 'credential_binding_not_published' },
  ], calls));
  assert.equal(result.rule_status, 'could_not_verify');
  assert.equal('score' in result, false);
  assert.equal(calls.length, 3);
  assert.equal(calls[2].body.preflight, true);
});

test('Run Saved Check reads the same waiting job and rejects a mismatched durable receipt', async () => {
  const calls = [];
  await assert.rejects(runReplayOperation('runSavedReplay', savedWorkflow, '', contract_digest, transport([
    { session_id: savedSession }, configuredSaved, { ready: true }, { job_id }, { status: 'running' }, savedJob,
    { ...savedSnapshot('held', 1), flow_run_id: 'vr_' + 'b'.repeat(32) },
  ], calls)), /receipt does not match/);
  assert.equal(calls.filter(({ body }) => body?.execute).length, 1);
  assert.equal(calls[4].url, calls[5].url);
});

test('keeps a safe n8n error on the node when reading a job fails', async () => {
  await assert.rejects(new FetchSandbox().execute.call({
    getNodeParameter: () => 'readReplayJob',
    getNode: () => node,
    getInputData: () => [{ json: { job_id } }],
    getExecutionCancelSignal: () => undefined,
    helpers: {
      httpRequestWithAuthentication: async () => { throw new Error('private transport details'); },
    },
  }), {
    name: 'NodeOperationError',
    message: 'Could not read this FetchSandbox job. Check the connection and read the same job again.',
  });
});

test('plans from the editor workflow selector and from an imported plain ID', async () => {
  const invariant = 'Create one deal even when the lead arrives twice';
  for (const selection of ['lead-intake', { __rl: true, mode: 'id', value: 'lead-intake' }]) {
    const calls = [];
    await new FetchSandbox().execute.call({
      getNodeParameter: (name) => ({
        operation: 'planWorkflowReplay', invariant, workflowId: selection,
      })[name],
      getNode: () => node,
      getInputData: () => [{ json: {} }],
      getExecutionCancelSignal: () => undefined,
      helpers: {
        httpRequestWithAuthentication: async (credential, request) => {
          calls.push({ credential, request });
          return ok({ job_id });
        },
      },
    });
    assert.equal(calls.length, 1);
    assert.equal(calls[0].credential, 'fetchSandboxApi');
    assert.match(calls[0].request.url, /\/n8n\/workflows\/lead-intake\/plan$/);
    assert.deepEqual(calls[0].request.body, { invariant });
  }
});

test('plans default checks for all effects or one selected effect', async () => {
  const scopeField = new FetchSandbox().description.properties.find(({ name }) => name === 'rehearsalScope');
  assert.equal(scopeField?.required, true);
  assert.equal(scopeField.default, 'all');
  for (const scope of ['all', 'effect']) {
    const calls = [];
    await new FetchSandbox().execute.call({
      getNodeParameter: (name) => ({
        operation: 'planDefaultReplay', workflowId: { value: 'lead-intake' },
        rehearsalScope: scope, effectId: 'deal',
      })[name],
      getNode: () => node,
      getInputData: () => [{ json: { effect_id: 'ignored' } }],
      getExecutionCancelSignal: () => undefined,
      helpers: {
        httpRequestWithAuthentication: async (credential, request) => {
          calls.push({ credential, request });
          return ok({ job_id });
        },
      },
    });
    assert.equal(calls.length, 1);
    assert.equal(calls[0].credential, 'fetchSandboxApi');
    assert.match(calls[0].request.url, /\/n8n\/workflows\/lead-intake\/plan$/);
    assert.deepEqual(calls[0].request.body, { default_checks: scope === 'effect' ? { effect_id: 'deal' } : {} });
  }
});

test('reads the exact job without starting a replacement', async () => {
  const calls = [];
  const send = async (request) => {
    calls.push(request);
    return ok({ status: 'done', contract_digest });
  };
  assert.deepEqual(await runReplayOperation('readReplayJob', { job_id }, '', '', send), {
    job_id, status: 'done', contract_digest,
  });
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, `https://fetchsandbox.com/api/mcp/jobs/${job_id}`);
  assert.ok(calls.every((request) => request.disableFollowRedirect));
});

test('requires explicit review before configuring the exact contract', async () => {
  const calls = [];
  const send = async (request) => { calls.push(request); return ok({ session_id, run_id }); };
  const reviewed = { session_id, contract_digest, application_config: { checks: [{ id: 'baseline' }] } };
  await assert.rejects(runReplayOperation('configureReplay', reviewed, '', '', send), /Review and approve/);
  await assert.rejects(runReplayOperation('configureReplay', reviewed, '', 'd'.repeat(64), send), /Review and approve/);
  assert.equal(calls.length, 0);
  assert.deepEqual(await runReplayOperation('configureReplay', reviewed, '', contract_digest, send), {
    session_id, run_id, contract_digest,
  });
  assert.deepEqual(calls[0].body, {
    session_id, suite: 'application_workflow_v1', approved_contract_digest: contract_digest,
    application_config: reviewed.application_config,
  });
  await runReplayOperation('configureReplay', { session_id }, '', contract_digest, send);
  assert.deepEqual(calls[1].body, {
    session_id, suite: 'application_workflow_v1', approved_contract_digest: contract_digest,
  });
});

test('preflight blocks execution and a ready run submits once', async () => {
  for (const ready of [false, true]) {
    const calls = [];
    const send = async (request) => {
      calls.push(request.body);
      return ok(request.body.preflight ? { ready } : { job_id, status: 'running' });
    };
    const result = await runReplayOperation('runReplay', { session_id, run_id }, '', '', send);
    assert.deepEqual(calls[0], { session_id, run_id, preflight: true });
    if (ready) {
      assert.deepEqual(calls[1], { session_id, run_id, execute: true, async_job: true });
      assert.deepEqual(result, { session_id, run_id, job_id, status: 'running' });
    } else {
      assert.equal(calls.length, 1);
      assert.deepEqual(result, { session_id, run_id, ready: false });
    }
  }
});

test('submits the selected workflow and rule without a webhook or session in the n8n input', async () => {
  const request = async (options) => {
    assert.equal(options.url, 'https://fetchsandbox.com/api/mcp/n8n/workflows/LeadFlow/plan');
    assert.deepEqual(options.body, { invariant: 'Keep one deal on duplicate delivery' });
    return ok({ job_id, session_id, status: 'running' });
  };
  const input = { workflow_id: 'LeadFlow' };
  const rule = 'Keep one deal on duplicate delivery';
  assert.deepEqual(await runReplayOperation('planWorkflowReplay', input, rule, '', request), {
    job_id, session_id, status: 'running',
  });
  await assert.rejects(runReplayOperation('planWorkflowReplay', input, rule, '', async () => ({ statusCode: 404 })),
    /Connect an isolated test version/);
});

test('checks and connects only the selected workflow, then prepares a rerun without a new rule', async () => {
  const calls = [];
  const send = async (options) => { calls.push(options); return ok({ status: 'registered' }); };
  const input = { workflow_id: 'SelectedLeadWorkflow' };
  const prepared = { session_id: 'vs_0123456789ab', webhook_replay: { submission_field: 'request_id' } };
  await runReplayOperation('checkWorkflow', input, '', '', send);
  await runReplayOperation('connectWorkflow', { ...input, ...prepared, unrelated: 'discard' }, '', '', send);
  await runReplayOperation('prepareWorkflowReplay', input, '', '', send);
  assert.deepEqual(calls.map(({ method, url, body }) => [method, url.split('/workflows/')[1], body]), [
    ['GET', 'SelectedLeadWorkflow', undefined],
    ['PUT', 'SelectedLeadWorkflow', prepared],
    ['POST', 'SelectedLeadWorkflow/prepare', undefined],
  ]);
});

test('derives a literal test webhook from the selected published workflow and keeps its export local', async () => {
  const webhook = { type: 'n8n-nodes-base.webhook', parameters: { path: 'lead-v2', httpMethod: 'POST' } };
  const workflow_id = 'LeadV2';
  const input = { workflow_id, session_id: 'vs_0123456789ab', webhook_replay: { submission_field: 'request_id' },
    n8n_workflow: { id: workflow_id, active: true, nodes: [webhook], credentials: { unrelated: 'private' } } };
  const calls = [];
  const send = async (options) => { calls.push(options); return ok({ status: 'registered' }); };
  await runReplayOperation('connectWorkflow', input, '', '', send);
  assert.deepEqual(calls[0].body, { session_id: input.session_id,
    webhook_replay: { submission_field: 'request_id', trigger_path: '/webhook/lead-v2' } });
  for (const invalid of [
    { ...input, n8n_workflow: { ...input.n8n_workflow, id: 'wrong-workflow' } },
    { ...input, n8n_workflow: { ...input.n8n_workflow, active: false } },
    { ...input, n8n_workflow: { ...input.n8n_workflow, nodes: [webhook, webhook] } },
    { ...input, n8n_workflow: { ...input.n8n_workflow, nodes: [{ ...webhook, parameters: { ...webhook.parameters, path: '={{ $json.path }}' } }] } },
    { ...input, webhook_replay: { trigger_path: '/webhook/wrong' } },
  ]) await assert.rejects(runReplayOperation('connectWorkflow', invalid, '', '', send));
  assert.equal(calls.length, 1);
});

test('does not retry uncertain requests or surface transport secrets', async () => {
  let calls = 0;
  const send = async () => { calls++; throw new Error('credential should stay private'); };
  await assert.rejects(runReplayOperation('readReplayJob', { job_id }, '', '', send), {
    name: 'NodeOperationError',
    message: 'Could not read this FetchSandbox job. Check the connection and read the same job again.',
  });
  assert.equal(calls, 1);
});

test('Inspect Workflow finds reachable lead effects and proposes checks without provider calls', async () => {
  const edges = (...names) => ({ main: names.map((name) => [{ node: name, type: 'main', index: 0 }]) });
  const workflow = {
    id: 'lead-intake', active: true,
    nodes: [
      { name: 'Intake', type: 'n8n-nodes-base.webhook', parameters: { httpMethod: 'POST', path: 'lead' } },
      { name: 'Validate', type: 'n8n-nodes-base.if', parameters: {} },
      { name: 'Create deal', type: 'n8n-nodes-base.hubspot', parameters: { resource: 'deal', operation: 'create' } },
      { name: 'Send alert', type: 'n8n-nodes-base.slack', typeVersion: 2.3, parameters: { text: 'private fixture text' } },
      { name: 'Custom action', type: 'n8n-nodes-base.code', parameters: { jsCode: 'private code' } },
      { name: 'Disabled alert', type: 'n8n-nodes-base.slack', disabled: true, parameters: { resource: 'message', operation: 'post' } },
      { name: 'Other branch', type: 'n8n-nodes-base.hubspot', parameters: { resource: 'deal', operation: 'create' } },
    ],
    connections: {
      Intake: edges('Validate'), Validate: edges('Create deal', 'Custom action'),
      'Create deal': edges('Send alert'), 'Custom action': edges('Disabled alert'),
    },
  };
  const calls = [];
  const [items] = await new FetchSandbox().execute.call({
    getNodeParameter: (name) => ({ operation: 'inspectWorkflow', workflowId: { value: 'lead-intake' } })[name],
    getNode: () => node,
    getInputData: () => [{ json: { workflow_id: 'untrusted', n8n_workflow: workflow } }],
    getExecutionCancelSignal: () => undefined,
    helpers: { httpRequestWithAuthentication: (_, request) => transport([], calls)(request) },
  });
  const [item] = items;
  assert.deepEqual(calls, []);
  assert.equal(item.json.trigger_path, '/webhook/lead');
  assert.deepEqual(item.json.effects.map(({ node, provider, status }) => [node, provider, status]), [
    ['Create deal', 'hubspot', 'needs_twin_binding_and_readback'],
    ['Send alert', 'slack', 'needs_twin_binding_and_readback'],
  ]);
  assert.deepEqual(item.json.scenarios.map(({ id, status }) => [id, status]), [
    ['baseline', 'needs_review'], ['duplicate_delivery', 'needs_review'],
    ['provider_response_lost', 'needs_fault_capability_check'],
  ]);
  assert.deepEqual(item.json.unmeasured_nodes, [
    { node: 'Custom action', reason: 'operation_not_supported_for_discovery' },
  ]);
  assert.doesNotMatch(JSON.stringify(item.json), /private/);
  await assert.rejects(runReplayOperation('inspectWorkflow', {
    workflow_id: 'different', n8n_workflow: workflow,
  }, '', '', transport([], calls)), /selected test workflow/);
});

test('Run Saved Check exposes the approved suite and preserves unmeasured scenarios', async () => {
  const calls = [];
  const snapshot = savedSnapshot('held', 1);
  snapshot.workflow_result.receipt_verification.checks.push({ id: 'lost_reply', status: 'unmeasured', blocker_category: 'missing_evidence' });
  const config = { ...configuredSaved, required_checks: [...configuredSaved.required_checks, 'lost_reply'] };
  const responses = [{ session_id: savedSession }, config, { ready: true }, { job_id }, savedJob, snapshot];
  const result = await runReplayOperation('runSavedReplay', savedWorkflow, '', contract_digest, transport(responses, calls));
  assert.equal(calls.filter(({ body }) => body?.execute).length, 1);
  assert.equal(result.rule_status, 'passed');
  assert.equal(result.suite_status, 'could_not_verify');
  assert.deepEqual(result.scenarios.at(-1), { id: 'lost_reply', status: 'unmeasured', effects: [], blocker: 'missing_evidence' });

  await assert.rejects(runReplayOperation('runSavedReplay', savedWorkflow, '', contract_digest, transport([
    { session_id: savedSession }, config, { ready: true }, { job_id }, savedJob, savedSnapshot('held', 1),
  ], [])), /exactly the approved scenarios/);
});

test('Run Saved Check accepts an approved suite without duplicate delivery and returns each provider count', async () => {
  const snapshot = savedSnapshot('held', 1);
  snapshot.workflow_result.receipt_verification.checks = [
    { id: 'baseline', status: 'held', provider_counts: [
      { provider: 'hubspot', collection: 'deals', expected: 1, actual: 1 },
      { provider: 'slack', collection: 'messages', expected: 1, actual: 1 },
    ] },
    { id: 'lost_reply', status: 'violated', provider_counts: [
      { provider: 'hubspot', collection: 'deals', expected: 1, actual: 1 },
      { provider: 'slack', collection: 'messages', expected: 1, actual: 2 },
    ] },
  ];
  const config = { ...configuredSaved, required_checks: ['baseline', 'lost_reply'] };
  const result = await runReplayOperation('runSavedReplay', savedWorkflow, '', contract_digest, transport([
    { session_id: savedSession }, config, { ready: true }, { job_id }, savedJob, snapshot,
  ], []));
  assert.equal(result.suite_status, 'failed');
  assert.equal(result.rule_status, 'failed');
  assert.equal(result.scenarios[1].effects[1].actual, 2);
  assert.equal('score' in result, false);
});
