import {escapeHTML as e, displayTime} from './model.js';
import {routeHref} from './routing.js';

// These are observations on a replica. Only a committed state transition can
// change a grant, authorize an effect, or establish that a device is quiet.
const gates = {
  unknown: ['Outcome unresolved', 'Verify the external outcome before recording a resolution. Check blocked resources separately.'],
  terminal: ['Execution finished', 'Review the recorded outcome and any remaining resource cleanup.'],
  stopped: ['Grant stopped', 'A stop was recorded. An owner may still need to record an authorized result or close its driver.'],
  expired: ['Deadline reached', 'The effective stop time is due or an expiry was recorded. Check the grant and owner before acting.'],
  lease_due: ['Lease time reached', 'The worker lease is due. Lease expiry alone cannot establish that the driver stopped.'],
  cancelling: ['Cancellation requested', 'Wait for the recorded outcome and cleanup. An authorized action can still finish.'],
  paused: ['Paused at checkpoint', 'The controller must resume this run before work can continue. Its lifecycle clocks still apply.'],
  pause_requested: ['Pause requested', 'The owner must reach a safe checkpoint. Already authorized work can finish.'],
  session_lost: ['Session lost', 'Reconcile the driver session and check resource quiescence. Do not repeat the action.'],
  effect_unknown: ['Action outcome unknown', 'Independently verify the effect before resolving the run.'],
  effect_pending: ['Action authorized', 'The action is awaiting a recorded outcome. A repeat could duplicate its effect.'],
  dependency: ['Waiting for a job', 'The prerequisite must reach a known outcome. An unknown outcome cannot release this wait.'],
  wait_event: ['Waiting for input', 'The worker needs a matching inbox event before this step can advance.'],
  wait_timer: ['Waiting for a timer', 'The wake time has not arrived on this controller.'],
  wait_event_or_timer: ['Waiting for input or time', 'A matching inbox event or the scheduled wake time can make the run eligible.'],
  timer_due: ['Wake time reached', 'The clock has reached the wake time. Dispatch still requires a committed transition.'],
  resource_denied: ['Resource access missing', 'Inspect the tenant grant for each required resource.'],
  resource_maintenance: ['Maintenance hold', 'New reservations wait until a platform operator reopens the resource. Existing owners can drain.'],
  resource_rate_claim: ['Claim rate limited', 'The shared claim budget has no permit yet. Check the observed eligibility time and the run deadline.'],
  resource_rate_action: ['Action rate limited', 'The next external action must wait for a permit. Existing lease and lifecycle limits still apply.'],
  resource_blocked: ['Resource blocked', 'A platform operator must independently establish quiescence before clearing the block.'],
  resource_busy: ['Resource occupied', 'Another reservation must release the required resource before this job can claim it.'],
  gateway_busy: ['Gateway unavailable', 'A separate channel reservation prevents this claim. Inspect the gateway authority.'],
  tenant_full: ['Tenant concurrency full', 'The tenant running limit is occupied. Inspect concurrent runs.'],
  group_full: ['Group concurrency full', 'The pinned group has no free concurrency slot.'],
  lifecycle_capacity: ['Tenant budget reached', 'The claim needs additional tenant capacity. Compare current usage with the admission ceilings.'],
  claim_budget: ['History budget too small', 'There is insufficient history allowance to fund another claim. Extending time cannot restore that allowance.'],
  attempts_exhausted: ['Attempt budget reached', 'The pinned attempt allowance has been consumed.'],
  clock_behind: ['Observation predates progress', 'This controller clock is behind recorded work. Check clock health before acting.'],
  ready: ['Ready for dispatch', 'No known database gate prevents dispatch. Check eligible worker registrations and controller admission.'],
  running: ['Worker owns the run', 'Inspect the owner, lease and last progress. A heartbeat alone does not establish progress.'],
};
const capacity = [
  ['Running', 'running', 'max_running'], ['Paused', 'paused', 'max_paused'],
  ['Pending', 'pending', 'max_pending'], ['Resources held', 'held_resources', 'max_held_resources'],
  ['Actions', 'actions', 'max_tenant_actions'], ['History bytes', 'history_bytes', 'max_tenant_history_bytes'],
];
const terminal = r => ['unknown', 'succeeded', 'failed', 'cancelled'].includes(r.status);
const platform = identity => identity.role === 'operator' && !identity.tenant_id;
const uint = value => typeof value === 'string' && /^(0|[1-9]\d{0,19})$/.test(value) && BigInt(value) <= 18446744073709551615n;
const time = value => e(displayTime(value));
const reason = value => e((value || 'undetermined').replaceAll('_', ' '));
const titleFor = key => Object.hasOwn(gates, key) ? gates[key][0] : 'Unclassified state';
const link = (page, tenant, id, label, cls = 'record-link') =>
  `<a class="${cls}" data-record-link href="${e(routeHref(page, tenant, id))}">${e(label)}</a>`;
const facts = rows => `<dl class="facts">${rows.map(([name, value]) => `<div><dt>${e(name)}</dt><dd>${value}</dd></div>`).join('')}</dl>`;
const opNames = {adopt: 'Adopt lifecycle', extend: 'Renew grant', revoke: 'Revoke grant'};

export function checkDiagnostics(page, tenant, id, identity) {
  if (!tenant || identity.tenant_id && tenant !== identity.tenant_id || page?.tenant_id !== tenant ||
      page.policy?.tenant_id !== tenant || page.usage?.tenant_id !== tenant ||
      !uint(page.applied_index) || !Number.isFinite(Date.parse(page.observed_at)) ||
      !Array.isArray(page.runs) || page.runs.length > 16 ||
      (id && (page.runs.length !== 1 || page.runs[0]?.run_id !== id || page.next_page_token)) ||
      (page.next_page_token != null && typeof page.next_page_token !== 'string') ||
      capacity.some(([, used, max]) => !uint(page.usage[used]) || !uint(page.policy[max]) || page.policy[max] === '0')) {
    throw new Error('Invalid diagnostic snapshot for this tenant. Refresh before acting.');
  }
  const seen = new Set();
  for (const r of page.runs) {
    if (!r?.run_id || seen.has(r.run_id) || r.tenant_id !== tenant || r.legacy !== !r.lifecycle ||
        !Array.isArray(r.gates) || r.gates.length === 0 || r.gates.some(g => typeof g !== 'string') ||
        !['ready', 'running', 'waiting', 'paused', 'succeeded', 'failed', 'cancelled', 'unknown'].includes(r.status) ||
        (r.lifecycle && (!uint(r.lifecycle.revision) || r.lifecycle.revision === '0' ||
          r.lifecycle.policy?.tenant_id !== tenant || !Number.isFinite(Date.parse(r.lifecycle.deadline)))) ||
        (r.resources && (!Array.isArray(r.resources) || !platform(identity) && r.resources.some(x => x.owner_tenant_id || x.owner_run_id)))) {
      throw new Error('Invalid run in diagnostic snapshot. Refresh before acting.');
    }
    seen.add(r.run_id);
  }
  return page;
}

export function lifecycleActions(r, policy, identity, observedAt) {
  if (identity?.role !== 'operator' || (identity.tenant_id && identity.tenant_id !== r.tenant_id) ||
      terminal(r) || r.cancel_requested || policy.tenant_id !== r.tenant_id) return [];
  if (r.legacy) return platform(identity) && !r.lifecycle ? ['adopt'] : [];
  const g = r.lifecycle;
  if (!g || g.stopped || g.elapsed || !uint(g.revision) || g.revision === '0' || g.revision === '18446744073709551615') return [];
  const canExtend = !r.parent_id && Date.parse(g.deadline) > Date.parse(observedAt) &&
    ['renewable', 'continuous'].includes(g.policy.class) && policy.class === g.policy.class &&
    policy.grant_definition_id === r.definition_id;
  return canExtend ? ['extend', 'revoke'] : ['revoke'];
}

function duration(ms) {
  if (ms < 1000) return '<1s';
  if (ms < 60000) return `${Math.floor(ms / 1000)}s`;
  if (ms < 3600000) return `${Math.floor(ms / 60000)}m`;
  const hours = Math.floor(ms / 3600000), minutes = Math.floor(ms / 60000) % 60;
  return `${hours}h${minutes ? ` ${minutes}m` : ''}`;
}
function progressAge(r, now) {
  const ms = now - Date.parse(r.lifecycle?.last_progress);
  return Number.isFinite(ms) && ms >= 0 ? ms : null;
}
function deadline(r, now) {
  const g = r.lifecycle;
  if (!g) return '<span class="status paused">Legacy</span><small>No lifecycle grant</small>';
  const left = Date.parse(g.deadline) - now;
  const label = g.expiry_cause ? `Expired · ${reason(g.expiry_cause)}` : g.stopped ? 'Stopped' : g.elapsed ? 'Elapsed'
    : terminal(r) ? 'Finished' : left <= 0 ? 'Due' : `${e(duration(left))} left`;
  const urgent = !terminal(r) && left <= 3600000;
  return `<strong class="${urgent ? 'limit-full' : ''}">${label}</strong><small>${time(g.deadline)}</small>`;
}

// Filter only this page. Inactivity is an observation, never proof of a stuck worker.
export const views = [
  ['All runs', () => true],
  ['Due within 1h', (r, now) => !terminal(r) && r.lifecycle && !r.lifecycle.stopped && Date.parse(r.lifecycle.deadline) - now <= 3600000],
  ['Paused', r => r.status === 'paused' || r.pause_requested && !terminal(r)],
  ['Waiting', r => r.status === 'waiting'],
  ['No progress for 15m', (r, now) => !terminal(r) && progressAge(r, now) >= 900000],
  ['Contention', r => r.gates.some(g => ['resource_denied','resource_blocked','resource_busy','resource_maintenance','resource_rate_claim','resource_rate_action','gateway_busy','tenant_full','group_full','lifecycle_capacity'].includes(g))],
  ['Unresolved', r => r.status === 'unknown' || r.gates.includes('effect_unknown') || r.resources?.some(x => x.state === 'blocked' || x.blocked > 0)],
  ['Legacy', r => r.legacy],
];

function capacityPanel(page) {
  const meters = capacity.map(([name, key, max]) => {
    const used = BigInt(page.usage[key]), limit = BigInt(page.policy[max]);
    const fill = Number(used * 10000n / limit) / 100;
    return `<div class="${used >= limit ? 'limit-full' : ''}"><span>${name}</span>
      <strong>${used.toLocaleString('en-US')} <span>/ ${limit.toLocaleString('en-US')}</span></strong>
      <meter aria-label="${name}" min="0" max="100" value="${Math.min(100, fill)}">${fill}%</meter></div>`;
  }).join('');
  return `<section aria-label="Tenant capacity" class="diag-panel">
    <div class="diag-title"><h2>Tenant capacity</h2>${link('usage', page.tenant_id, '', 'Usage & limits')}</div>
    <div class="diag-meters">${meters}</div>
    <p class="hint">All governed runs in this tenant. History is charged in logical bytes. Physical disk use and retained inbox limits are separate.</p></section>`;
}

export function diagnosticList(page, identity, filter = 0, token = '') {
  const now = Date.parse(page.observed_at), tenant = page.tenant_id;
  const matches = views.map(([, test]) => page.runs.filter(r => test(r, now)));
  const controls = views.map(([label], i) => `<button type="button" data-action="diag-filter" data-filter="${i}" aria-pressed="${i === filter}">${label} <span>${matches[i].length}</span></button>`).join('');
  const key = r => !terminal(r) && r.lifecycle ? Date.parse(r.lifecycle.deadline) : Infinity;
  const rows = matches[filter].sort((a, b) => key(a) - key(b)).map(r => {
    const age = progressAge(r, now);
    return `<tr><th scope="row">${link('diagnostics', tenant, r.run_id, r.run_id)}<small>${e(r.definition_id)} · v${e(r.definition_revision)}</small></th>
      <td><span class="status ${e(r.status)}">${e(r.status)}</span></td>
      <td>${e(titleFor(r.gates[0]))}<small>${r.owner_id ? 'Owner ' + e(r.owner_id) : 'No worker assigned'}${r.resources?.some(x => x.reserved) ? ' · Capacity reserved' : ''}</small></td>
      <td>${deadline(r, now)}</td><td>${age == null ? 'Unavailable' : e(duration(age)) + ' ago'}<small>Step ${e(r.step)}</small></td></tr>`;
  }).join('');
  return `${capacityPanel(page)}
    <div class="diag-title"><h2>Runs on this page</h2><span class="hint" role="status">${matches[filter].length} of ${page.runs.length} shown · earliest deadline first</span></div>
    <div class="actions history-views" aria-label="Filter this page">${controls}</div>
    ${rows ? `<div class="table-scroll"><table aria-label="Run diagnostics"><thead><tr><th>Run / definition</th><th>Status</th><th>Progress</th><th>Effective deadline</th><th>Last progress</th></tr></thead><tbody>${rows}</tbody></table></div>` :
      `<p class="empty">${page.runs.length ? 'No matching runs on this page.' : 'No runs on this page.'}</p>`}
    <div class="pagination"><span>Filters apply to this page only. Each page is a new observation.</span>
      <div class="actions">${token ? '<button data-action="diag-first">First page</button>' : ''}${page.next_page_token ? '<button data-action="diag-next">Next page</button>' : ''}</div></div>`;
}

function resourcePanel(r, identity) {
  if (!r.resources?.length) return '';
  const rows = r.resources.map(x => {
    const name = platform(identity) ? link('resources', r.tenant_id, x.id, x.id) : e(x.id);
    let owner = x.reserved ? 'Reserved by this run' : x.held ? 'This run' : ['owned', 'reserved'].includes(x.state) ? 'Another reservation' : '—';
    if (platform(identity) && x.owner_run_id && x.owner_tenant_id && !x.held && !x.reserved) {
      owner = link('diagnostics', x.owner_tenant_id, x.owner_run_id, `${x.owner_tenant_id} / ${x.owner_run_id}`);
    }
    return `<tr><th scope="row">${name}</th><td>${x.granted ? 'Granted' : 'No grant'}</td>
      <td><span class="status ${e(x.state)}">${e(x.state)}</span>${x.gateway_busy ? ' · Gateway busy' : ''}${x.maintenance ? ' · Maintenance hold' : ''}
      ${x.capacity ? `<small>${e(x.in_use || 0)} / ${e(x.capacity)} in use · ${e(x.blocked || 0)} blocked</small>` : ''}
      ${x.claim_next_at && !x.reserved ? `<small>Claim eligibility ${e(x.claim_next_at)}</small>` : ''}
      ${x.action_next_at ? `<small>Action eligibility ${e(x.action_next_at)}</small>` : ''}</td><td>${owner}</td></tr>`;
  }).join('');
  return `<section class="diag-section"><h2>Resource ownership</h2>
    <div class="table-scroll"><table aria-label="Resource ownership"><thead><tr><th>Resource</th><th>Access</th><th>State</th><th>Reservation</th></tr></thead><tbody>${rows}</tbody></table></div>
    ${r.resources.some(x => x.reserved) ? '<p class="notice">This run retains capacity without a worker or a worker lease. It resumes on its existing allocations.</p>' : ''}
    ${r.resources.some(x => x.state === 'blocked' || x.blocked > 0) ? '<p class="warning">Resolving a run does not release a blocked resource. A platform operator must confirm physical quiescence separately.</p>' : ''}</section>`;
}

export function diagnosticDetail(page, identity) {
  const r = page.runs[0], tenant = r.tenant_id, g = r.lifecycle;
  const actions = lifecycleActions(r, page.policy, identity, page.observed_at).map(action =>
    `<button type="button" data-action="diag-edit" data-operation="${action}">${opNames[action]}</button>`).join('');
  const progress = r.gates.map(key => `<li><strong>${e(titleFor(key))}</strong><p>${e(Object.hasOwn(gates, key) ? gates[key][1] : 'Refresh and inspect the run history before acting.')}</p></li>`).join('');
  const execution = [
    ['Worker owner', e(r.owner_id || 'No worker assigned')],
    ['Worker lease', !r.lease_until && r.resources?.some(x => x.reserved) ? 'No worker lease' : time(r.lease_until)],
    ['Controller', r.controller ? `${e(r.controller)} · revision ${e(r.control_revision)}` : 'No designated controller'],
    ['Current attempt', e(r.attempt_id || 'None')],
    ['Handler', e(r.handler)], ['Pending action', e(r.pending_action_status || 'None')],
    ['Last transition', time(r.last_transition)], ['Ready since', time(r.ready_since)],
  ];
  if (r.wait_key) execution.push(['Wait key', `<code>${e(r.wait_key)}</code>`]);
  if (r.wake_at) execution.push(['Scheduled wake', time(r.wake_at)]);
  if (r.dependency_id) execution.push(['Prerequisite', `${link('diagnostics', tenant, r.dependency_id, r.dependency_id)} · ${e(r.dependency_status || 'Pending')}`]);
  if (r.parent_id) execution.push(['Parent', link('diagnostics', tenant, r.parent_id, r.parent_id)]);
  if (r.group_id) execution.push(['Group', link('groups', tenant, r.group_id, r.group_id)]);
  if (r.worker_release) execution.push(['Worker release', link('deployments', tenant, r.worker_release, r.worker_release)]);
  const lifecycle = g ? facts([
    ['Grant', `${e(g.policy.class)} · revision ${e(g.revision)}`],
    ['Effective deadline', deadline(r, Date.parse(page.observed_at))],
    ['Grant expires', time(g.expires_at)],
    [g.expiry_cause ? 'Recorded expiry cause' : 'Limiting clock or budget', reason(g.expiry_cause || r.deadline_cause)],
    ['Last progress', time(g.last_progress)], ['Paused since', time(g.paused_at)],
    ['Resource held since', time(g.held_at)], ['Earliest next poll', time(g.next_poll_at)],
    ['Steps', `${e(r.step)} / ${e(g.policy.max_steps)}`],
    ['Attempts', `${e(r.attempt_count)} / ${e(g.policy.max_attempts)}`],
    ['Actions', `${e(r.action_count)} / ${e(g.policy.max_actions)}`],
    ['History bytes', `${e(g.history_bytes)} / ${e(g.policy.max_history_bytes)}`],
  ]) : '<p class="warning">Legacy run without a lifecycle grant. A platform operator can adopt an active run under the current policy.</p>';
  return `<div class="diag-title"><h2>${e(r.run_id)} <span class="status ${e(r.status)}">${e(r.status)}</span></h2>
    ${link('diagnostics', tenant, '', 'All diagnostics')}</div>
    <p class="hint">${e(r.definition_id)} · revision ${e(r.definition_revision)} · created ${time(r.created_at)}</p>
    <section class="diag-panel"><h3>What determines progress?</h3><ul class="diag-gates">${progress}</ul>
      <div class="actions">${link('runs', tenant, r.run_id, r.status === 'unknown' ? 'Review unresolved outcome' : 'Open run history', 'button')}
      ${link('workers', tenant, '', 'Check workers', 'button')}</div></section>
    <div class="diag-columns"><section class="diag-panel"><div class="diag-title"><h2>Lifecycle</h2></div>${lifecycle}
      <div class="actions">${actions}</div></section><section class="diag-panel"><h2>Execution</h2>${facts(execution)}</section></div>
    ${resourcePanel(r, identity)}${capacityPanel(page)}`;
}

function validateEditor(action, tenant, record, identity) {
  if (!Object.hasOwn(opNames, action) || identity.role !== 'operator' ||
      (identity.tenant_id && identity.tenant_id !== tenant) || !record?.run_id || record.tenant_id !== tenant ||
      !uint(record.revision) || (action === 'adopt' ? !platform(identity) || record.revision !== '0' : record.revision === '0')) {
    throw new Error('Refresh the grant with an authorized operator account.');
  }
}

export function lifecycleEditor(action, tenant, record, identity) {
  validateEditor(action, tenant, record, identity);
  const help = {
    adopt: 'Apply the current tenant policy to this legacy run. Existing work counts remain. The controller starts its clocks on adoption.',
    extend: 'Add time to the current grant expiry. This cannot reset idle, pause, resource or work limits. The controller rechecks both policies.',
    revoke: 'Stop new work under this grant. An authorized action can still finish. Check the outcome and resource ownership after revocation.',
  };
  return [opNames[action], `<p>${help[action]}</p>${facts([['Tenant', e(tenant)], ['Run', e(record.run_id)], ['Expected grant revision', e(record.revision)], ['Grant expires', time(record.expires_at)]])}
    <form id="mutation-form">${action === 'extend' ? '<div class="field"><label for="diag-duration">Additional seconds</label><input id="diag-duration" name="seconds" type="number" min="1" max="31536000" step="1" required></div>' : ''}
    <div class="field"><label for="diag-reason">Audit reason</label><textarea id="diag-reason" name="reason" required maxlength="4096"></textarea></div>
    <div class="dialog-actions"><button type="button" data-action="close">Cancel</button><button type="submit" class="primary">Review request</button></div></form>`];
}

export function lifecycleRequest(context, fields, identity) {
  const {action, record, tenant} = context;
  validateEditor(action, tenant, record, identity);
  const reason = fields.get('reason')?.trim();
  if (!reason || new TextEncoder().encode(reason).length > 4096) throw new Error('Provide an audit reason of 1 to 4096 UTF-8 bytes.');
  const change = {expected_revision: record.revision, reason};
  if (action === 'extend') {
    const seconds = fields.get('seconds');
    if (!/^[1-9]\d{0,7}$/.test(seconds) || Number(seconds) > 31536000) throw new Error('Use whole seconds from 1 through 31536000.');
    // Whole seconds within one year are exact multiples of 10^9. Check
    // the serialized integer as well, even above Number.MAX_SAFE_INTEGER.
    const ns = BigInt(seconds) * 1000000000n;
    change.extend_ns = Number(ns);
    if (JSON.stringify(change.extend_ns) !== String(ns)) throw new Error('Duration cannot be represented exactly.');
  } else change[action] = true;
  return {tenant_id: tenant, run_id: record.run_id, change};
}

export function auditView(audit, tenant, requestID, pending) {
  const change = pending?.request?.change;
  const operation = change?.adopt ? 'adopt' : change?.revoke ? 'revoke' : 'extend';
  if (!audit?.actor || audit.tenant_id !== tenant || audit.request_id !== requestID ||
      !uint(audit.revision) || !Number.isFinite(Date.parse(audit.at)) ||
      (pending && (pending.request_id !== requestID || pending.request.run_id !== audit.run_id ||
        audit.operation !== operation || audit.reason !== change.reason))) {
    throw new Error('Audit does not match the requested change. Refresh before acting.');
  }
  return facts([['Request', e(requestID)], ['Tenant', e(tenant)],
    ['Run', audit.run_id ? link('diagnostics', tenant, audit.run_id, audit.run_id) : 'Tenant policy'],
    ['Operation', e(audit.operation)], ['Operator', e(audit.actor)], ['Recorded at', time(audit.at)],
    ['Resulting revision', e(audit.revision)], ['Grant expires', time(audit.expires_at)], ['Reason', e(audit.reason)]]) +
    (pending ? '<button data-action="pending">Back to review</button>' : '');
}
