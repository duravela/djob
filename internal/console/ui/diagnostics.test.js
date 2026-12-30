import {test} from 'node:test';
import assert from 'node:assert/strict';
import {auditView, checkDiagnostics, diagnosticDetail, diagnosticList, lifecycleActions, lifecycleEditor, lifecycleRequest, views} from './diagnostics.js';
import {mutationTarget, readRoute} from './routing.js';

const tenant = 'reports';
const operator = {role: 'operator', tenant_id: tenant};
const platform = {role: 'operator'};
const now = '2026-12-30T12:00:00Z';
const high = '9007199254740993';
const policy = {tenant_id: tenant, class: 'renewable', grant_definition_id: 'export', max_running: '6',
  max_paused: '4', max_pending: '32', max_held_resources: '8', max_tenant_actions: '512', max_tenant_history_bytes: high};
function snapshot() {
  const grant = {policy, deadline: '2026-12-30T13:00:00Z', last_progress: '2026-12-30T11:45:00Z', revision: high};
  const run = {tenant_id: tenant, run_id: 'r+1', definition_id: 'export', status: 'ready', lifecycle: grant,
    legacy: false, gates: ['resource_busy'], resources: [{id: 'device', granted: true, state: 'owned'}]};
  const usage = {tenant_id: tenant, running: '1', paused: '0', pending: '1', held_resources: '1', actions: '10', history_bytes: high};
  return {tenant_id: tenant, policy, usage, applied_index: high, observed_at: now, runs: [run]};
}
const check = page => checkDiagnostics(page, tenant, 'r+1', operator);

test('diagnostic snapshots cannot be mixed across tenants, runs, scopes or pages', () => {
  const page = snapshot();
  assert.equal(check(page), page);
  for (const edit of [
    p => {p.tenant_id = 'other';}, p => {p.usage.tenant_id = 'other';},
    p => {p.runs[0].tenant_id = 'other';}, p => {p.runs[0].run_id = 'other';},
    p => {p.runs[0].lifecycle.policy = {...policy, tenant_id: 'other'};},
    p => {p.runs[0].legacy = true;}, p => {p.runs[0].lifecycle.revision = 42;},
    p => {p.runs[0].resources[0].owner_run_id = 'outside';},
    p => {p.next_page_token = 'more';}, p => {p.applied_index = '18446744073709551616';},
  ]) {
    const bad = snapshot(); edit(bad);
    assert.throws(() => check(bad));
  }
  assert.throws(() => checkDiagnostics({...page, runs: [page.runs[0], page.runs[0]]}, tenant, '', operator));
  assert.throws(() => checkDiagnostics(page, tenant, '', {...operator, tenant_id: 'other'}));
  assert.match(diagnosticList(page, operator), /9,007,199,254,740,993/);
});

test('filters compare effective deadlines and inactivity at observation time and keep ungoverned runs distinct', () => {
  const page = snapshot(), r = page.runs[0];
  const matches = () => views.filter(([, filter]) => filter(r, Date.parse(page.observed_at))).map(([label]) => label);
  assert.deepEqual(matches(), ['All runs', 'Due within 1h', 'No progress for 15m', 'Contention']);
  r.lifecycle.deadline = '2026-12-30T13:00:01Z';
  r.lifecycle.last_progress = '2026-12-30T11:45:01Z';
  r.gates = ['paused']; r.status = 'paused';
  assert.deepEqual(matches(), ['All runs', 'Paused']);
  delete r.lifecycle; r.legacy = true;
  assert.deepEqual(matches(), ['All runs', 'Paused', 'Legacy']);
  r.status = 'unknown'; r.gates = ['unknown'];
  assert.deepEqual(matches(), ['All runs', 'Unresolved', 'Legacy']);
});

test('resource evidence is escaped and only platform identities see the owner link', () => {
  const page = snapshot(), r = page.runs[0];
  Object.assign(r.resources[0], {owner_tenant_id: 'another', owner_run_id: 'target/1', id: '<meter>'});
  r.owner_id = '<script>alert(1)</script>';
  const html = diagnosticDetail(page, operator);
  assert.doesNotMatch(html, /another|target\/1|<script>|<meter>/);
  assert.match(html, /&lt;meter&gt;/);
  assert.match(html, /Resource occupied/);
  assert.match(diagnosticDetail(page, platform), /#\/diagnostics\?tenant=another&amp;id=target%2F1/);
  r.resources[0].state = 'blocked';
  assert.match(diagnosticDetail(page, platform), /confirm physical quiescence/);
});

test('operator actions respect finite grants, parent links, policy drift, expiry, terminal and legacy states', () => {
  const r = snapshot().runs[0];
  const allowed = (who = operator, current = policy) => lifecycleActions(r, current, who, now);
  assert.deepEqual(allowed(), ['extend', 'revoke']);
  for (const role of ['reader', 'writer', 'callback', 'worker']) assert.deepEqual(allowed({...operator, role}), []);
  assert.deepEqual(allowed({...operator, tenant_id: 'other'}), []);
  assert.deepEqual(allowed(operator, {...policy, grant_definition_id: 'other'}), ['revoke']);
  assert.deepEqual(allowed(operator, {...policy, class: 'finite'}), ['revoke']);
  r.parent_id = 'parent';
  assert.deepEqual(allowed(), ['revoke']);
  delete r.parent_id;
  r.lifecycle.deadline = now;
  assert.deepEqual(allowed(), ['revoke']);
  r.lifecycle.stopped = true;
  assert.deepEqual(allowed(), []);
  r.legacy = true; delete r.lifecycle;
  assert.deepEqual(allowed(), []);
  assert.deepEqual(allowed(platform), ['adopt']);
  for (r.status of ['succeeded', 'failed', 'unknown', 'cancelled']) assert.deepEqual(allowed(platform), []);
});

test('review requests retain the exact grant revision, tenant and run and cannot set policy', () => {
  const context = {tenant, action: 'extend', record: {tenant_id: tenant, run_id: 'r+1', revision: high}};
  const fields = new Map([['reason',' support export '], ['seconds','31536000'], ['tenant_id','other'], ['policy','other']]);
  const request = lifecycleRequest(context, fields, operator);
  assert.deepEqual(request, {tenant_id: tenant, run_id: 'r+1', change: {expected_revision: high, reason: 'support export', extend_ns: 31536000000000000}});
  assert.equal(mutationTarget(request).kind, 'DIAGNOSTIC');
  for (const seconds of ['0', '01', '1e3', '-1', '0.1', '31536001']) {
    fields.set('seconds', seconds);
    assert.throws(() => lifecycleRequest(context, fields, operator));
  }
  context.action = 'revoke';
  assert.deepEqual(lifecycleRequest(context, fields, operator).change, {expected_revision: high, reason: 'support export', revoke: true});
  context.action = 'adopt'; context.record.revision = '0';
  assert.throws(() => lifecycleRequest(context, fields, operator));
  assert.equal(lifecycleRequest(context, fields, platform).change.adopt, true);
  fields.set('reason', 'é'.repeat(2049));
  assert.throws(() => lifecycleRequest(context, fields, platform));
  assert.throws(() => lifecycleEditor('policy', tenant, context.record, platform));
});

test('audit inspection matches the retained review and escapes operator evidence', () => {
  const audit = {actor: 'ops', operation: 'revoke', at: now, revision: high, tenant_id: tenant, request_id: 'audit', run_id: 'r', reason: '<evidence>'};
  const pending = {request_id: 'audit', request: {run_id: 'r', change: {reason: audit.reason, revoke: true}}};
  assert.match(auditView(audit, tenant, 'audit', pending), /&lt;evidence&gt;/);
  for (const key of ['tenant_id', 'request_id', 'operation', 'reason', 'run_id']) {
    assert.throws(() => auditView({...audit, [key]: 'other'}, tenant, 'audit', pending));
  }
  const route = readRoute('#/diagnostics?tenant=reports&id=r%2B1', operator, {diagnostics: {kind: 'DIAGNOSTIC'}});
  assert.equal(route.reference.id, 'r+1');
});

test('maintenance and partly blocked capacity remain visible when a peer still owns another allocation', () => {
  const page = snapshot(), run = page.runs[0];
  run.gates = ['resource_maintenance'];
  Object.assign(run.resources[0], {capacity: 3, in_use: 2, blocked: 1, maintenance: true});
  const filters = views.filter(([, filter]) => filter(run, Date.parse(page.observed_at))).map(([label]) => label);
  assert.ok(filters.includes('Contention'));
  assert.ok(filters.includes('Unresolved'));
  assert.match(diagnosticList(page, operator), /Maintenance hold/);
  const html = diagnosticDetail(page, operator);
  assert.match(html, /2 \/ 3 in use · 1 blocked/);
  assert.match(html, /confirm physical quiescence/);
  assert.doesNotMatch(html, /#\/resources/);
});

test('both rate gates explain congestion without rounding the observed eligibility times', () => {
  const page = snapshot(), run = page.runs[0];
  Object.assign(run.resources[0], {claim_next_at: '2026-12-30T12:00:00.001000001Z', action_next_at: '2026-12-30T12:00:07.999999999Z'});
  for (const [gate, title] of [['resource_rate_claim', /Claim rate limited/], ['resource_rate_action', /Action rate limited/]]) {
    run.gates = [gate];
    assert.ok(views.find(([label]) => label === 'Contention')[1](run, Date.parse(page.observed_at)));
    assert.match(diagnosticList(page, operator), title);
    const html = diagnosticDetail(page, operator);
    assert.match(html, /Claim eligibility 2026-12-30T12:00:00\.001000001Z/);
    assert.match(html, /Action eligibility 2026-12-30T12:00:07\.999999999Z/);
    assert.doesNotMatch(html, /#\/resources/);
  }
});

test('diagnostics distinguish this run’s detached reservation from active workers and other runs', () => {
  const page = snapshot(), run = page.runs[0];
  Object.assign(run, {status: 'waiting', gates: ['wait_event_or_timer'], resources: [
    {id: 'single', granted: true, state: 'reserved', reserved: true, capacity: 1, in_use: 1},
    {id: 'pool', granted: true, state: 'owned', reserved: true, capacity: 3, in_use: 2, maintenance: true, claim_next_at: now, action_next_at: now},
    {id: 'other', granted: true, state: 'reserved', capacity: 1, in_use: 1},
  ]});
  const html = diagnosticDetail(check(page), operator);
  assert.match(diagnosticList(page, operator), /No worker assigned · Capacity reserved/);
  assert.equal(html.match(/Reserved by this run/g).length, 2);
  assert.match(html, /No worker assigned/);
  assert.match(html, /No worker lease/);
  assert.match(html, /2 \/ 3 in use/);
  assert.match(html, /Another reservation/);
  assert.match(html, /Maintenance hold/);
  assert.match(html, /Action eligibility/);
  assert.doesNotMatch(html, /Claim eligibility|confirm physical quiescence|href="#\/resources/);
  Object.assign(run.resources[0], {owner_tenant_id: tenant, owner_run_id: run.run_id});
  assert.equal(diagnosticDetail(page, platform).match(/Reserved by this run/g).length, 2);
  assert.throws(() => check(page));
});
