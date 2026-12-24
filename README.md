# FetchSandbox for n8n

**Run Lead Intake Rehearsal** checks whether a lead workflow leaves one HubSpot
deal and one Slack alert when the lead is new, repeated, or retried after a lost
HubSpot response. The node uses the same hosted demo as the
[built-in-node workflow](https://github.com/fetchsandbox/playground/tree/main/apps/n8n/lead-intake-rehearsal). The decision logic for this node lives in [this repository](nodes/FetchSandbox/leadIntakeMachine.mjs).

Run it once per workflow execution using the built-in test leads. Incoming item
values stay in n8n. The run uses isolated HubSpot and Slack test environments.
You need an n8n installation with access to fetchsandbox.com. The action needs
no FetchSandbox, HubSpot, or Slack account or credentials. Shared capacity may
temporarily limit how many rehearsals can start.

## Install on self-hosted n8n

Run `npm install n8n-nodes-fetchsandbox` in the n8n user’s `~/.n8n/nodes`
directory and restart n8n.

## Build and install from source

From this directory, with Node.js 24 and npm 11.15 or later:

```sh
npm ci --ignore-scripts
npm run lint
npm test
npm pack
```

In a standard self-hosted install, place the tarball somewhere the n8n process
can access. From the n8n user's data directory, install the package in the
`nodes` directory.

```sh
mkdir -p ~/.n8n/nodes
cd ~/.n8n/nodes
npm install /absolute/path/to/n8n-nodes-fetchsandbox-0.1.7.tgz
```

Restart n8n. Add a **Manual Trigger**, search for **FetchSandbox**, and select
**Run Lead Intake Rehearsal**. You can also import
[the bundled-demo workflow JSON](test/lead-intake-workflow.json) after the node
is installed. Execute the workflow and open the `receipt_url` from the node
output. The output also includes the overall `verdict` and each recorded
check. A recorded receipt may be inconclusive if the broader contract is
still open. A run that stops before generating a receipt appears as a node
error.

This operation runs the fixed lead-intake rehearsal. Live HubSpot or Slack
operations require their own integration path.
On n8n Cloud, use the node picker after this version clears n8n review
and rolls out. The configurable workflow checks were qualified on self-hosted n8n.

## Rehearse a configurable workflow

Before setting up a connection, choose **Test Workflow → Inspect Workflow**.
Select the workflow and pass its published n8n export as `n8n_workflow` on the
incoming item. The export must include its ID, active status, nodes, and
connections. This operation reads the export inside n8n. It needs no
FetchSandbox credential or provider access.

Inspection follows the selected POST webhook's main connections. It recognizes
HubSpot deal creation and Slack message posting, proposes a valid submission
and duplicate delivery, and flags the HubSpot lost-response scenario for fault
capability review. It lists unsupported reachable operations separately. A
proposed effect still needs the test twin binding, independent read-back and
approval of its expected counts. Inspection does not execute the workflow or
infer the request identity from business data.


Use **Check Connection** to see the effect IDs this workflow can verify. In
**Plan Default Checks**, choose **All Configured Effects** or **One Configured
Effect** and enter its ID. FetchSandbox proposes a baseline and a duplicate
delivery check using the expected counts on the connection. A focused plan
lists the configured effects outside the run. Use **Plan My Workflow** to
describe a rule in plain English. Both paths use the same review and execution
steps. The default planner requires a FetchSandbox backend with preset support.

The node also exposes **Plan My Workflow**, **Read Rehearsal Job**,
**Configure Reviewed Check**, and **Run Configured Check**. These use the account
credential stored by n8n and the existing application-verification API.

1. Import or create a disposable copy of your workflow and publish it on the
   test n8n instance. The supported lead-intake shape has one enabled POST
   Webhook with a fixed path, a stable submission ID, and a protected read-only
   endpoint for looking up that ID. Set up the copy so its CRM and messaging
   writes go to the FetchSandbox twins.
2. In a separate manual workflow, select your **FetchSandbox API** credential
   and open **Test Workflow → Connect**. Choose **By ID** and enter the ID from
   the test workflow's editor URL. Pass one input item from an upstream step
   with `session_id`, `webhook_replay`, and `n8n_workflow` as described below.
   The node derives the webhook path from the published definition and sends
   only the connection binding to FetchSandbox. Use **Check Connection** to
   confirm registration.
3. Enter one **Invariant** in **Plan My Workflow**. For example, “If the same
   submission arrives twice, create one deal and send one alert.” The node
   sends the workflow ID and rule.
4. Read the plan with **Read Rehearsal Job**, then approve its exact version
   in **Configure Reviewed Check**.
5. Run the configured check once the test connection passes preflight. Open the
   receipt returned by **Read Rehearsal Job**.

### Prepare the connection input

- **`session_id`** comes from the existing authenticated integration setup.
  For this example, send `{"app_base_url":"https://your-test-host.example","providers":["hubspot","slack"],"environment_scope":"owner"}`
  to `POST /api/mcp/validate_integration` on a FetchSandbox backend that
  supports configurable replay. Use the same FetchSandbox account as the n8n
  credential. The URL is the reachable test origin for the workflow and
  observation adapter.
- **`n8n_workflow`** is the published definition with the same ID. The node
  reads only `id`, `active`, and the webhook node's type, enabled state, and
  parameters. Keep credentials and embedded secrets out of the upstream item.
  For a custom ingress, supply an explicit `trigger_path` in the binding and
  omit the export.
- **`webhook_replay`** describes what the test can observe. The protected
  observation endpoint below answers `GET /state/<submission-ID>` with an
  empty `records` array before processing and one matching `submission_id`
  afterward.

```json
{
  "app_version": "lead-intake-test",
  "observation_path": "/state",
  "submission_field": "request_id",
  "sample": { "company": "Rehearsal lead" },
  "effects": [
    { "id": "deal", "label": "CRM deal", "provider": "hubspot",
      "collection": "deals", "selector": "properties.dealname", "baseline_count": 1 },
    { "id": "alert", "label": "Team alert", "provider": "slack",
      "collection": "messages", "selector": "text", "correlation": "contains", "baseline_count": 1 }
  ]
}
```

This example correlates a deal whose name equals the test submission ID and an
alert that contains the ID. Match these selectors to your workflow. After
approval, use `provider_bindings` and `secret_handoff_url` from **Configure
Reviewed Check**. Open the handoff signed in as the owner. Store its temporary
twin credentials and verifier token in the test environment's secret store,
then use the binding URLs and send `X-Flow-Run-Id` on twin requests. The test
webhook and read-back endpoint must accept the verifier token as
`Authorization: Bearer <FETCHSANDBOX_VERIFIER_TOKEN>`. Run **Run Configured
Check** to check setup and start the rehearsal if preflight passes.
An incomplete broader review still limits what the receipt can establish. The
configurable node requires a FetchSandbox account credential in n8n. Real
HubSpot and Slack keys are unnecessary for this rehearsal.

Use **Read Rehearsal Job** to retrieve an exact job after planning or execution.
Review the proposed checks and enter their digest in **Reviewed Contract Version**.
The server checks the reviewed contract digest before configuring an attempt.
Execution first checks readiness and returns a blocker when setup is incomplete.

The fixed demo still runs without an account credential. The configurable
rehearsal requires a backend that supports replay authoring. A reviewed version
is saved in the FetchSandbox account for the same test target. Use **Prepare Saved
Rerun** and configure the saved version to reuse the contract without planning.
A changed connection requires a fresh review.
Unregistered workflows prompt for setup. n8n Cloud acceptance remains separate.

The local backend candidate also accepts an optional
`"missing_input": { "field": "company", "reject_status": 422 }` in the
connection binding. The field must be present in the valid sample and different
from its submission ID. After reconnecting with this profile, enter a rule
that calls for rejecting a lead missing that field and saving none of the
configured effects. The approved check keeps the submission ID for read-back,
omits the field, and measures the rejection and saved state. This extends the
local candidate. The deployed duplicate-replay backend does not accept this
profile yet.

To rehearse CRM failures in the local candidate, add
`"provider_write": { "effect_id": "deal", "auth_reject_status": 502 }`
to the connection binding. Use the ID of your HubSpot Deal effect and the
failure status your webhook should return if the twin denies the write.
Reconnect, then describe one rule and review the proposed check:

- **Lost CRM reply** checks that the workflow finds the original Deal and
  does not create another after the first request timed out.
- **Rate limit** checks for a 429 followed by one successful retry on the
  same request after the twin's Retry-After interval.
- **Write permission denied** checks for a 403 on the Deal write, your
  webhook's configured failure status, and zero saved effects or retries.

These scenarios use the connected HubSpot twin. Slack and other configured
effects are checked separately against the selected workflow's binding.

### Run a saved check from Evaluations

After connecting a disposable workflow and approving its contract, add
**Test Workflow → Run Saved Check** after n8n's Evaluation Trigger. Select the
test workflow and enter the approved contract version once. The operation
runs the saved input and approved scenarios in one rehearsal, manages the job
internally, and returns the receipt URL, `scenarios`, and `suite_status`.
Map those fields through **Set Outputs**. The suite passes if every approved
scenario held, fails if a scenario was violated, and otherwise could not be
verified. This result covers the approved scenario list.

For workflows already using a duplicate-delivery metric, the `score` and
`rule_status` fields still describe that specific check. Use `score` in
**Set Metrics** for measured duplicate-delivery cases. A score of `1` means
that rule held. A score of `0` means it was violated. A setup failure or
unmeasured duplicate check has no numeric score.

The disposable webhook and its observation route must support the isolated run's twin binding. For the managed Zendesk test workflow, the Connect input opts in with `managed_zendesk_twin: true` and declares one Zendesk ticket effect. Both webhook branches validate the per-run binding before accessing state. The backend owns the Zendesk twin key. n8n keeps only the FetchSandbox account credential and forwards the run's short-lived verifier headers.
