import { NodeOperationError, sleep, type IDataObject, type IHttpRequestOptions, type INode } from 'n8n-workflow';
import { RehearsalError } from './rehearsal';

const origin = 'https://fetchsandbox.com';
const api = origin + '/api/';
const savedRunTimeoutMs = 90_000;
const jobPollIntervalMs = 1_000;
const waitingStatuses = new Set(['running', 'queued', 'pending']);
type Transport = (options: IHttpRequestOptions) => Promise<unknown>;

function record(value: unknown): IDataObject {
	if (!value || typeof value !== 'object' || Array.isArray(value)) {
		throw new RehearsalError('Expected a FetchSandbox rehearsal object');
	}
	return value as IDataObject;
}

function identity(value: unknown, pattern: RegExp, label: string): string {
	if (typeof value !== 'string' || !pattern.test(value)) throw new RehearsalError(`Missing or invalid ${label}`);
	return value;
}

function savedCheckOutput(snapshot: IDataObject, receiptUrl: string, runId: string, sandboxId: string): IDataObject {
	const receipt = record(record(snapshot.workflow_result).receipt_verification);
	if (snapshot.flow_run_id !== runId || snapshot.sandbox_id !== sandboxId ||
		receipt.scope !== 'application_workflow_v1' || !Array.isArray(receipt.checks)) {
		throw new RehearsalError('The receipt does not match this rehearsal');
	}
	const matches = receipt.checks.map(record).filter((check) => check.id === 'duplicate_delivery');
	if (matches.length !== 1) {
		throw new RehearsalError('The saved receipt has no unique duplicate-delivery check');
	}
	const check = matches[0];
	if (check.status === 'unmeasured') {
		return { receipt_url: receiptUrl, rule_status: 'could_not_verify' };
	}
	if (!['held', 'violated'].includes(String(check.status)) || !Array.isArray(check.provider_counts)) {
		throw new RehearsalError('The saved receipt has no measured outcome for this check');
	}
	const effects = check.provider_counts.map(record).map((count) => {
		const { provider, collection, expected, actual } = count;
		if (typeof provider !== 'string' || typeof collection !== 'string' ||
			typeof expected !== 'number' || !Number.isSafeInteger(expected) || expected < 0 ||
			typeof actual !== 'number' || !Number.isSafeInteger(actual) || actual < 0) {
			throw new RehearsalError('The saved receipt contains invalid provider counts');
		}
		return { provider, collection, expected, actual };
	});
	if (!effects.length || (check.status === 'held' && effects.some(({ expected, actual }) => expected !== actual))) {
		throw new RehearsalError('The saved receipt does not establish the provider counts for this check');
	}
	return {
		receipt_url: receiptUrl,
		rule_status: check.status === 'held' ? 'passed' : 'failed',
		score: check.status === 'held' ? 1 : 0,
		effects,
		...(effects.length === 1 ? { expected_count: effects[0].expected, observed_count: effects[0].actual } : {}),
	};
}

function connectionBinding(input: IDataObject, workflowId: string): IDataObject {
	const binding = record(input.webhook_replay);
	if (input.n8n_workflow === undefined) return binding;
	const workflow = record(input.n8n_workflow);
	if (workflow.id !== workflowId || workflow.active !== true || !Array.isArray(workflow.nodes)) {
		throw new RehearsalError('Use the published version of the selected test workflow');
	}
	const triggers = workflow.nodes.map(record).filter((node) => {
		if (node.type !== 'n8n-nodes-base.webhook' || node.disabled === true) return false;
		const parameters = record(node.parameters);
		return parameters.httpMethod === 'POST' && parameters.multipleMethods !== true;
	});
	if (triggers.length !== 1) throw new RehearsalError('Select a test workflow with one enabled POST Webhook trigger');
	const triggerPath = identity(record(triggers[0].parameters).path,
		/^[a-zA-Z0-9_-]+(?:\/[a-zA-Z0-9_-]+)*$/, 'literal test webhook path');
	const discovered = '/webhook/' + triggerPath;
	if (binding.trigger_path !== undefined && binding.trigger_path !== discovered) {
		throw new RehearsalError('The prepared test route differs from the selected published workflow');
	}
	return { ...binding, trigger_path: discovered };
}

export async function runReplayOperation(
	node: INode,
	operation: string, input: IDataObject, invariant: string, reviewedVersion: string,
	send: Transport, signal?: AbortSignal,
): Promise<IDataObject> {
	const deadline = operation === 'runSavedReplay' ? Date.now() + savedRunTimeoutMs : undefined;
	const call = async (method: 'GET' | 'POST' | 'PUT', path: string, body?: IDataObject, snapshot = false) => {
		if (signal?.aborted) throw new RehearsalError('The FetchSandbox operation was cancelled');
		const remaining = deadline === undefined ? 15_000 : deadline - Date.now();
		if (remaining <= 0) throw new RehearsalError('The saved rehearsal did not finish within the evaluation time limit');
		try {
			const response = record(await send({ url: api + (snapshot ? '' : 'mcp/') + path, method, body, json: true,
				timeout: Math.min(remaining, 15_000), abortSignal: signal, maxResponseBodyBytes: 512 * 1024, disableFollowRedirect: true,
				returnFullResponse: true, ignoreHttpStatusErrors: true }));
			return response;
		} catch {
			throw new NodeOperationError(node, method === 'GET'
				? 'Could not read this FetchSandbox job. Check the connection and read the same job again.'
				: 'Could not confirm the FetchSandbox operation. Check the existing session before submitting again.');
		}
	};
	const request = async (method: 'GET' | 'POST' | 'PUT', path: string, body?: IDataObject, snapshot = false) => {
		const response = await call(method, path, body, snapshot);
		const code = response.statusCode;
		if (code === 404 && path.startsWith('n8n/workflows/')) {
			throw new RehearsalError('Connect an isolated test version of the selected workflow first');
		}
		if (code === 401) throw new RehearsalError('Check your FetchSandbox account credential');
		if (code === 409 && path.startsWith('n8n/workflows/')) {
			throw new RehearsalError('The test connection changed or expired. Check the connection before starting again.');
		}
		if (code === 409) throw new RehearsalError('The connection or contract changed. Review it again before running the check.');
		if (code === 422 && method === 'PUT') throw new RehearsalError('Check the prepared workflow connection and its observable provider effects');
		if (code === 429) throw new RehearsalError('FetchSandbox is at capacity. Check the existing job or try again later.');
		if (typeof code !== 'number' || code < 200 || code >= 300) {
			throw new RehearsalError('FetchSandbox rejected this operation. Check the existing session before submitting again.');
		}
		return record(response.body);
	};
	if (operation === 'runSavedReplay') {
		const workflow = identity(input.workflow_id, /^[a-zA-Z0-9_-]{1,100}$/, 'selected n8n workflow');
		const digest = identity(reviewedVersion, /^[a-f0-9]{64}$/, 'reviewed contract digest');
		const prepared = await request('POST', 'n8n/workflows/' + workflow + '/prepare');
		const session = identity(prepared.session_id, /^vs_[a-f0-9]{12}$/, 'prepared test session');
		const configured = await request('POST', 'validate_integration', {
			session_id: session, suite: 'application_workflow_v1', approved_contract_digest: digest,
		});
		const run = identity(configured.run_id, /^vr_[a-f0-9]{32}$/, 'configured run ID');
		if (configured.contract_digest !== digest || configured.session_id !== session) {
			throw new RehearsalError('The configured rehearsal differs from the reviewed check');
		}
		if (!Array.isArray(configured.required_checks) || !configured.required_checks.some((check: unknown) => check === 'duplicate_delivery')) {
			throw new RehearsalError('Select an approved contract that includes a duplicate-delivery check');
		}
		const exact = { session_id: session, run_id: run };
		const readiness = await request('POST', 'validate_integration', { ...exact, preflight: true });
		if (readiness.ready !== true) {
			return { rule_status: 'could_not_verify', reason: 'The disposable workflow or its twin did not pass preflight' };
		}
		const started = await request('POST', 'validate_integration', { ...exact, execute: true, async_job: true });
		const jobId = identity(started.job_id, /^[a-f0-9]{32}$/, 'rehearsal job');
		let job = await request('GET', 'jobs/' + jobId);
		while (waitingStatuses.has(String(job.status))) {
			if (deadline === undefined || Date.now() + jobPollIntervalMs >= deadline) {
				throw new RehearsalError('The saved rehearsal did not finish within the evaluation time limit');
			}
			try {
				await sleep(jobPollIntervalMs, signal);
			} catch {
				throw new NodeOperationError(node, 'The FetchSandbox operation was cancelled');
			}
			job = await request('GET', 'jobs/' + jobId);
		}
		if (job.status !== 'done') throw new RehearsalError('The saved rehearsal ended without a completed job');
		const result = job.result === undefined ? job : record(job.result);
		const receipt = identity(result.receipt_url,
			/^(?:https:\/\/fetchsandbox\.com)?\/runs\/[a-f0-9]+\?flow=vr_[a-f0-9]{32}$/, 'durable FetchSandbox receipt');
		const url = new URL(receipt, origin);
		if (url.searchParams.get('flow') !== run) throw new RehearsalError('The receipt does not match this rehearsal');
		const sandbox = url.pathname.split('/')[2];
		const snapshot = await request('GET', 'snapshots/' + sandbox + '/' + run + '?summary=true', undefined, true);
		return savedCheckOutput(snapshot, url.href, run, sandbox);
	}
	if (operation === 'checkWorkflow' || operation === 'connectWorkflow' || operation === 'prepareWorkflowReplay') {
		const workflow = identity(input.workflow_id, /^[a-zA-Z0-9_-]{1,100}$/, 'selected n8n workflow');
		const path = 'n8n/workflows/' + workflow;
		if (operation === 'checkWorkflow') return request('GET', path);
		if (operation === 'prepareWorkflowReplay') return request('POST', path + '/prepare');
		const session = identity(input.session_id, /^vs_[a-f0-9]{12}$/, 'prepared test session');
		return request('PUT', path, {
			session_id: session,
			webhook_replay: connectionBinding(input, workflow),
			...(input.managed_zendesk_twin === true ? { managed_zendesk_twin: true } : {}),
		});
	}
	if (operation === 'readReplayJob') {
		const job = identity(input.job_id, /^[a-f0-9]{32}$/, 'job ID');
		const result = await request('GET', 'jobs/' + job);
		return { ...result, job_id: job };
	}
	if (operation === 'planDefaultReplay') {
		const workflow = identity(input.workflow_id, /^[a-zA-Z0-9_-]{1,100}$/, 'selected n8n workflow');
		const selection = input.effect_id === undefined ? {} : {
			effect_id: identity(input.effect_id, /^[a-zA-Z][a-zA-Z0-9_-]{0,63}$/, 'configured effect ID'),
		};
		return request('POST', 'n8n/workflows/' + workflow + '/plan', { default_checks: selection });
	}
	if (operation === 'planWorkflowReplay') {
		if (!invariant.trim() || Buffer.byteLength(invariant) > 1200) {
			throw new RehearsalError('Enter one invariant up to 1,200 bytes');
		}
		const workflow = identity(input.workflow_id, /^[a-zA-Z0-9_-]{1,100}$/, 'selected n8n workflow');
		return request('POST', 'n8n/workflows/' + workflow + '/plan', { invariant });
	}
	const session = identity(input.session_id, /^[a-zA-Z0-9_-]{1,100}$/, 'test workflow session');
	if (operation === 'configureReplay') {
		if (!reviewedVersion || (input.contract_digest && input.contract_digest !== reviewedVersion)) {
			throw new RehearsalError('Review and approve the proposed check before configuring it');
		}
		const digest = identity(reviewedVersion, /^[a-f0-9]{64}$/, 'reviewed contract digest');
		const configured = await request('POST', 'validate_integration', { session_id: session,
			suite: 'application_workflow_v1', approved_contract_digest: digest,
			...(input.application_config === undefined ? {} : { application_config: record(input.application_config) }) });
		return { ...configured, contract_digest: digest };
	}
	if (operation === 'runReplay') {
		const run = identity(input.run_id, /^vr_[a-f0-9]{32}$/, 'configured run ID');
		const readiness = await request('POST', 'validate_integration', { session_id: session, run_id: run, preflight: true });
		if (readiness.ready !== true) return { ...readiness, session_id: session, run_id: run };
		const started = await request('POST', 'validate_integration', { session_id: session, run_id: run,
			execute: true, async_job: true });
		return { ...started, session_id: session, run_id: run };
	}
	throw new RehearsalError('Unsupported FetchSandbox operation');
}
