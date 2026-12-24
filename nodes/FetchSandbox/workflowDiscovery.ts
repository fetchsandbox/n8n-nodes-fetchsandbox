import type { IDataObject } from 'n8n-workflow';
import { RehearsalError } from './rehearsal';

const webhookType = 'n8n-nodes-base.webhook';
const controlNodes = new Set([
	'n8n-nodes-base.if', 'n8n-nodes-base.switch', 'n8n-nodes-base.set',
	'n8n-nodes-base.merge', 'n8n-nodes-base.noOp', 'n8n-nodes-base.respondToWebhook',
]);
const knownEffects = [
	{ type: 'n8n-nodes-base.hubspot', resource: 'deal', operation: 'create',
		provider: 'hubspot', collection: 'deals', label: 'HubSpot deal' },
	{ type: 'n8n-nodes-base.slack', resource: 'message', operation: 'post',
		provider: 'slack', collection: 'messages', label: 'Slack message', defaultResource: 'message' },
];

function object(value: unknown): IDataObject | undefined {
	if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined;
	return value as IDataObject;
}

export function publishedWebhook(value: unknown, workflowId: string) {
	const workflow = object(value);
	if (!workflow || workflow.id !== workflowId || workflow.active !== true || !Array.isArray(workflow.nodes)) {
		throw new RehearsalError('Use the published version of the selected test workflow');
	}
	const nodes = workflow.nodes.map(object);
	if (nodes.some((node) => !node)) throw new RehearsalError('Use a valid n8n workflow export');
	const triggers = nodes.filter((node) => {
		const parameters = object(node?.parameters);
		return node?.type === webhookType && node.disabled !== true &&
			parameters?.httpMethod === 'POST' && parameters.multipleMethods !== true;
	});
	if (triggers.length !== 1) throw new RehearsalError('Select a test workflow with one enabled POST Webhook trigger');
	const trigger = triggers[0]!;
	const path = object(trigger.parameters)?.path;
	if (typeof path !== 'string' || !/^[a-zA-Z0-9_-]+(?:\/[a-zA-Z0-9_-]+)*$/.test(path)) {
		throw new RehearsalError('Missing or invalid literal test webhook path');
	}
	return { nodes: nodes as IDataObject[], trigger, triggerPath: '/webhook/' + path,
		connections: object(workflow.connections) };
}

export function inspectWorkflow(value: unknown, workflowId: string): IDataObject {
	const { nodes, trigger, triggerPath, connections } = publishedWebhook(value, workflowId);
	if (!connections || nodes.length > 500) {
		throw new RehearsalError('Use a complete n8n workflow export with connections and at most 500 nodes');
	}
	const byName = new Map<string, IDataObject>();
	for (const node of nodes) {
		if (typeof node.name !== 'string' || !node.name || byName.has(node.name)) {
			throw new RehearsalError('Use a workflow export with unique node names');
		}
		byName.set(node.name, node);
	}
	const pending = [String(trigger.name)];
	const visited = new Set<string>();
	const effects: IDataObject[] = [];
	const unmeasuredNodes: IDataObject[] = [];
	for (const name of pending) {
		if (visited.has(name)) continue;
		visited.add(name);
		const node = byName.get(name);
		if (!node) throw new RehearsalError('The workflow export references a missing node');
		const outputs = Object.hasOwn(connections, name) ? object(connections[name]) : undefined;
		const main = outputs?.main;
		if (Array.isArray(main)) {
			for (const branch of main) {
				if (!Array.isArray(branch)) continue;
				for (const edge of branch) {
					const target = object(edge)?.node;
					if (typeof target !== 'string') throw new RehearsalError('The workflow export contains an invalid connection');
					pending.push(target);
				}
			}
		}
		if (node === trigger || node.disabled === true) continue;
		const parameters = object(node.parameters);
		const effect = knownEffects.find(({ type, resource, operation, defaultResource }) =>
			node.type === type && (parameters?.resource ?? (
				typeof node.typeVersion === 'number' && node.typeVersion >= 2 ? defaultResource : undefined
			)) === resource && (parameters?.operation ?? operation) === operation);
		if (effect) {
			effects.push({ node: name, label: effect.label, provider: effect.provider,
				collection: effect.collection, status: 'needs_twin_binding_and_readback' });
		} else if (!controlNodes.has(String(node.type))) {
			unmeasuredNodes.push({ node: name, reason: 'operation_not_supported_for_discovery' });
		}
	}
	for (const [name, connection] of Object.entries(connections)) {
		for (const [channel, branches] of Object.entries(object(connection) ?? {})) {
			if (channel === 'main' || !Array.isArray(branches)) continue;
			const relatesToWorkflow = visited.has(name) || branches.some((branch) =>
				Array.isArray(branch) && branch.some((edge) => visited.has(String(object(edge)?.node))));
			if (relatesToWorkflow && !unmeasuredNodes.some((node) => node.node === name)) {
				unmeasuredNodes.push({ node: name, reason: 'non_main_connection_requires_review' });
			}
		}
	}
	const scenarios: IDataObject[] = [];
	if (effects.length) {
		scenarios.push(
			{ id: 'baseline', status: 'needs_review', requires: ['synthetic_input', 'expected_effects', 'twin_binding_and_readback'] },
			{ id: 'duplicate_delivery', status: 'needs_review',
				requires: ['stable_request_id', 'expected_effects_after_replay', 'twin_binding_and_readback'] },
		);
		if (effects.some((effect) => effect.provider === 'hubspot')) {
			scenarios.push({ id: 'provider_response_lost', status: 'needs_fault_capability_check',
				requires: ['hubspot_accepted_write_fault', 'original_record_readback', 'expected_retry_behavior'] });
		}
	}
	return { workflow_id: workflowId, trigger_path: triggerPath, status: 'discovered',
		effects, scenarios, unmeasured_nodes: unmeasuredNodes };
}
