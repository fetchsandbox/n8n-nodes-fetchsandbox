import {
	NodeConnectionTypes,
	NodeOperationError,
	type IExecuteFunctions,
	type INodeExecutionData,
	type INodeType,
	type INodeTypeDescription,
} from 'n8n-workflow';
import { RehearsalError, runLeadIntakeRehearsal } from './rehearsal';
import { runReplayOperation } from './replay';

export class FetchSandbox implements INodeType {
	description: INodeTypeDescription = {
		displayName: 'FetchSandbox',
		name: 'fetchSandbox',
		icon: { light: 'file:fetchsandbox.svg', dark: 'file:fetchsandbox.svg' },
		group: ['transform'],
		version: 1,
		// This action consumes capacity on the shared demo, so only workflow executions expose it.
		usableAsTool: undefined,
		subtitle: '={{ $parameter["operation"] === "runLeadIntake" ? "Run Lead Intake Rehearsal" : "Verify Workflow" }}',
		description: 'Rehearse a test workflow and get a FetchSandbox receipt',
		defaults: { name: 'FetchSandbox' },
		inputs: [NodeConnectionTypes.Main],
		outputs: [NodeConnectionTypes.Main],
		credentials: [{ name: 'fetchSandboxApi', required: true, displayOptions: { hide: { operation: ['runLeadIntake', 'inspectWorkflow'] } } }],
		properties: [
			{
				displayName: 'Resource', name: 'resource', type: 'options', noDataExpression: true,
				options: [
					{ name: 'Demo', value: 'demo' },
					{ name: 'Rehearsal', value: 'rehearsal' },
					{ name: 'Test Workflow', value: 'workflow' },
				],
				default: 'demo',
			},
			{
				displayName: 'Operation',
				name: 'operation',
				type: 'options',
				noDataExpression: true,
				displayOptions: { show: { resource: ['demo'] } },
				options: [
					{
						name: 'Run Lead Intake Rehearsal',
						value: 'runLeadIntake',
						action: 'Run lead intake rehearsal',
						description: 'Run once with built-in HubSpot and Slack test leads without credentials',
					},
				],
				default: 'runLeadIntake',
			},
			{
				displayName: 'Operation', name: 'operation', type: 'options', noDataExpression: true,
				displayOptions: { show: { resource: ['workflow'] } },
				options: [
					{ name: 'Check Connection', value: 'checkWorkflow', action: 'Check test workflow connection' },
					{ name: 'Connect', value: 'connectWorkflow', action: 'Connect test workflow' },
					{ name: 'Inspect Workflow', value: 'inspectWorkflow', action: 'Inspect workflow',
						description: 'Inspect a published workflow export and suggest checks without running the workflow' },
					{ name: 'Plan Default Checks', value: 'planDefaultReplay', action: 'Plan default checks',
						description: 'Plan a valid submission and duplicate delivery using configured effects' },
					{ name: 'Plan My Workflow', value: 'planWorkflowReplay', action: 'Plan my workflow' },
					{ name: 'Prepare Saved Rerun', value: 'prepareWorkflowReplay', action: 'Prepare saved rerun' },
					{ name: 'Run Saved Check', value: 'runSavedReplay', action: 'Run saved check',
						description: 'Run approved scenarios and return evidence for each scenario' },
				],
				default: 'planDefaultReplay',
			},
			{
				displayName: 'Operation', name: 'operation', type: 'options', noDataExpression: true,
				displayOptions: { show: { resource: ['rehearsal'] } },
				options: [
					{ name: 'Configure Reviewed Check', value: 'configureReplay', action: 'Configure reviewed check' },
					{ name: 'Read Rehearsal Job', value: 'readReplayJob', action: 'Read rehearsal job' },
					{ name: 'Run Configured Check', value: 'runReplay', action: 'Run configured check' },
				],
				default: 'runReplay',
			},
			{
				displayName: 'Test Workflow', name: 'workflowId', type: 'workflowSelector',
				default: { __rl: true, mode: 'id', value: '' }, required: true,
				description: 'Select a disposable test workflow or enter its ID. For Connect, first prepare the test connection.',
				displayOptions: { show: { operation: ['checkWorkflow', 'connectWorkflow', 'inspectWorkflow', 'planDefaultReplay', 'planWorkflowReplay', 'prepareWorkflowReplay', 'runSavedReplay'] } },
			},
			{
				displayName: 'Only select a disposable test workflow.',
				name: 'connectNotice', type: 'notice', default: '',
				displayOptions: { show: { operation: ['connectWorkflow'] } },
			},
			{
				displayName: 'Scope', name: 'rehearsalScope', type: 'options', default: 'all', required: true,
				options: [
					{ name: 'All Configured Effects', value: 'all' },
					{ name: 'One Configured Effect', value: 'effect' },
				],
				displayOptions: { show: { operation: ['planDefaultReplay'] } },
			},
			{
				displayName: 'Effect ID', name: 'effectId', type: 'string', default: '', required: true,
				description: 'ID of the effect as returned by Check Connection',
				displayOptions: { show: { operation: ['planDefaultReplay'], rehearsalScope: ['effect'] } },
			},
			{
				displayName: 'Invariant', name: 'invariant', type: 'string', default: '', required: true,
				placeholder: 'If the same submission arrives twice, create one deal and send one alert',
				displayOptions: { show: { operation: ['planWorkflowReplay'] } },
			},
			{
				displayName: 'Reviewed Contract Version', name: 'reviewedVersion', type: 'string', default: '',
				required: true, noDataExpression: true,
				displayOptions: { show: { operation: ['configureReplay', 'runSavedReplay'] } },
			},
		],
	};

	async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
		const operation = this.getNodeParameter('operation', 0) as string;
		const node = this.getNode();
		try {
			const items = this.getInputData();
			const signal = this.getExecutionCancelSignal();
			if (operation === 'runLeadIntake') {
				const result = await runLeadIntakeRehearsal(node, (options) => this.helpers.httpRequest(options), signal);
				return [[{ json: result, pairedItem: items.map((_, item) => ({ item })) }]];
			}
			if (items.length !== 1) throw new NodeOperationError(node, 'Pass one configured workflow, contract, or job to this operation');
			const invariant = operation === 'planWorkflowReplay'
				? this.getNodeParameter('invariant', 0) as string : '';
			const reviewedVersion = ['configureReplay', 'runSavedReplay'].includes(operation)
				? this.getNodeParameter('reviewedVersion', 0) as string : '';
			const selectedWorkflow = ['checkWorkflow', 'connectWorkflow', 'inspectWorkflow', 'planDefaultReplay', 'planWorkflowReplay', 'prepareWorkflowReplay', 'runSavedReplay'].includes(operation);
			let input = items[0].json;
			if (selectedWorkflow) {
				const selection = this.getNodeParameter('workflowId', 0);
				// The editor saves workflow selectors as locator objects. Imported workflows can use a plain ID.
				const workflowId = selection && typeof selection === 'object' && 'value' in selection
					? selection.value : selection;
				input = { ...(['connectWorkflow', 'inspectWorkflow'].includes(operation) ? input : {}), workflow_id: workflowId };
			}
			if (operation === 'planDefaultReplay' && this.getNodeParameter('rehearsalScope', 0) === 'effect') {
				input.effect_id = this.getNodeParameter('effectId', 0);
			}
			const result = await runReplayOperation(node, operation, input, invariant, reviewedVersion,
				(options) => this.helpers.httpRequestWithAuthentication.call(this, 'fetchSandboxApi', options), signal);
			return [[{ json: result, pairedItem: { item: 0 } }]];
		} catch (error) {
			throw new NodeOperationError(
				node,
				error instanceof RehearsalError || error instanceof NodeOperationError
					? error.message
					: 'The FetchSandbox rehearsal could not finish',
			);
		}
	}
}
