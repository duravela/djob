import {integer, encodeBytes, nanoseconds} from './model.js';

function checkpoint(value, positive = false) {
  if (typeof value !== 'string') throw new Error('Reload the record to obtain an exact checkpoint.');
  return integer(value, positive);
}
function runSnapshot(record) {
  const reference = record?.reference, run = record?.run;
  if (reference?.kind !== 'RUN' || !reference.tenant_id || !reference.id || run?.id !== reference.id || run.status !== 'unknown' || run.owner_id) throw new Error('Open an unknown run with no current execution owner.');
  const step = checkpoint(run.step ?? '0');
  if (step === '18446744073709551615') throw new Error('The run checkpoint cannot advance.');
  return {reference, run, step};
}
function resourceSnapshot(record) {
  const reference = record?.reference, resource = record?.resource;
  if (reference?.kind !== 'RESOURCE' || reference.tenant_id || !reference.id || resource?.spec?.id !== reference.id) throw new Error('Open the exact global resource.');
  return {reference, resource};
}

// Older controllers return the exclusive owner directly on the resource.
// The epoch on a pool is a high-water mark, never a recovery target.
export function resourceAllocations(resource) {
  if ((resource.spec?.capacity ?? 1) === 1 && resource.state === 'reserved' && !resource.allocations?.length) return [resource];
  if (Array.isArray(resource.allocations)) return resource.allocations;
  return (resource.spec?.capacity ?? 1) === 1 && ['owned', 'blocked'].includes(resource.state) ? [resource] : [];
}
export function blockedAllocation(record, selectedEpoch) {
  const {resource} = resourceSnapshot(record);
  const epoch = checkpoint(selectedEpoch ?? ((resource.spec.capacity ?? 1) === 1 ? resource.epoch : undefined), true);
  const matches = resourceAllocations(resource).filter(a => a.epoch === epoch);
  if (matches.length !== 1 || matches[0].state !== 'blocked' || BigInt(epoch) > BigInt(checkpoint(resource.epoch, true))) {
    throw new Error('Select one blocked allocation to confirm quiescence.');
  }
  return matches[0];
}
function resourceRevision(record) {
  const {reference, resource} = resourceSnapshot(record);
  const expected_revision = checkpoint(resource.revision, true);
  if (expected_revision === '18446744073709551615') throw new Error('The resource revision cannot advance.');
  return {resource_id: reference.id, expected_revision};
}
export function canConfigureResource(identity, record) {
  try { resourceRevision(record); return identity?.role === 'operator' && !identity.tenant_id; }
  catch { return false; }
}
export function buildMaintenanceMutation(fields, record) {
  const reason = String(fields.get('reason') ?? '').trim();
  if (!reason || new TextEncoder().encode(reason).length > 4096) throw new Error('Provide a maintenance reason within 4096 UTF-8 bytes.');
  return {set_maintenance: {...resourceRevision(record), hold: !record.resource.maintenance, reason}};
}
function ratePolicyMatches(actual, requested) {
  return ['claim_interval_ns', 'claim_burst', 'action_interval_ns', 'action_burst']
    .every(field => requested?.[field] != null && actual?.[field] === requested[field]);
}
export function buildRateMutation(fields, record) {
  const reason = String(fields.get('reason') ?? '').trim();
  if (!reason || new TextEncoder().encode(reason).length > 4096) throw new Error('Provide a rate change reason within 4096 UTF-8 bytes.');
  const policy = {};
  for (const lane of ['claim', 'action']) {
    const interval = nanoseconds(String(fields.get(lane + '_interval') ?? '').trim(), false);
    const burst = Number(integer(String(fields.get(lane + '_burst') ?? '').trim()));
    if (interval === '0' ? burst !== 0 : BigInt(interval) < 1000000n || BigInt(interval) > 86400000000000n || burst < 1 || burst > 10000) {
      throw new Error('For each limit use an interval of 0.001 to 86400 seconds and a burst of 1 to 10000. Use two zeros to disable it.');
    }
    policy[lane + '_interval_ns'] = interval;
    policy[lane + '_burst'] = burst;
  }
  if (!policy.claim_burst && !policy.action_burst && !record?.resource?.rate) throw new Error('Enable a claim or action limit.');
  if (ratePolicyMatches(record?.resource?.rate, policy)) throw new Error('Change at least one rate limit.');
  return {set_rate: {...resourceRevision(record), policy, reason}};
}
export function checkResourceAudit(pending, audit) {
  const {set_maintenance: change, resolve_resource: resolution, set_rate: rate} = pending.request;
  const operation = change || resolution || rate;
  if (!operation) return;
  let valid = audit?.actor && audit.request_id === pending.request_id && audit.resource_id === operation.resource_id && audit.reason === operation.reason;
  if (change || rate) valid &&= audit.resource_revision === (BigInt(checkpoint(operation.expected_revision, true)) + 1n).toString();
  if (change) valid &&= audit.maintenance_operation === (change.hold ? 'hold' : 'reopen');
  if (resolution) valid &&= audit.quiescent && audit.epoch === resolution.expected_epoch;
  if (rate) {
    const enabled = rate.policy?.claim_burst || rate.policy?.action_burst;
    valid &&= enabled ? audit.rate_operation === 'set' && ratePolicyMatches(audit.rate, rate.policy)
      : audit.rate_operation === 'clear' && !audit.rate &&
        ratePolicyMatches(rate.policy, {claim_interval_ns: '0', claim_burst: 0, action_interval_ns: '0', action_burst: 0});
  }
  if (!valid) throw new Error('Resource audit does not match the reviewed request.');
}
export function canResolveRun(identity, record) {
  try {
    const {reference} = runSnapshot(record);
    return identity?.role === 'operator' && (!identity.tenant_id || identity.tenant_id === reference.tenant_id);
  } catch { return false; }
}
export function canResolveResource(identity, record, selectedEpoch) {
  try { blockedAllocation(record, selectedEpoch); return identity?.role === 'operator' && !identity.tenant_id; }
  catch { return false; }
}

export function buildRecoveryMutation(kind, fields, record, selectedEpoch) {
  const reason = String(fields.get('reason') ?? '').trim();
  if (!reason || new TextEncoder().encode(reason).length > 4096) throw new Error('Provide the evidence and reason within 4096 UTF-8 bytes.');
  if (fields.get('attested') !== 'on') throw new Error('Confirm the independent verification before preparing this recovery.');
  if (kind === 'resolve_run') {
    const {reference, step} = runSnapshot(record);
    const status = String(fields.get('status') ?? '');
    if (!['succeeded', 'failed', 'cancelled'].includes(status)) throw new Error('Choose the independently confirmed terminal outcome.');
    return {tenant_id: reference.tenant_id, resolve_run: {run_id: reference.id, expected_step: step, status, reason, result: encodeBytes(String(fields.get('payload') ?? ''), String(fields.get('encoding') ?? 'text'))}};
  }
  if (kind === 'resolve_resource') {
    const {epoch} = blockedAllocation(record, selectedEpoch);
    return {resolve_resource: {resource_id: record.reference.id, expected_epoch: epoch, quiescent: true, reason}};
  }
  throw new Error('Unsupported recovery action.');
}

function purgeSnapshot(record) {
 const ref=record?.reference, deletion=ref?.kind==='DELETION', value=deletion?record.deletion:record?.run;
 if (!['RUN','DELETION'].includes(ref?.kind) || !ref.tenant_id || !ref.id || !value || (deletion?value.run_id:value.id)!==ref.id || !['succeeded','failed','cancelled'].includes(value.status) || value.owner_id || deletion&&value.cleanup_complete) throw new Error('Open a completed, ownerless run or an unfinished deletion audit.');
 const cutoff=deletion?value.finished_at:value.last_transition;
 if(typeof cutoff!=='string'||!Number.isFinite(Date.parse(cutoff))) throw new Error('Read the exact completion cutoff before deleting history.');
 return {ref,step:checkpoint(value.step??'0'),cutoff};
}
export function canPurgeRun(identity,record) {try {const {ref}=purgeSnapshot(record);return identity?.role==='operator'&&(!identity.tenant_id||identity.tenant_id===ref.tenant_id);} catch {return false;}}
export function buildPurgeMutation(fields,record) {
 const {ref,step,cutoff}=purgeSnapshot(record),reason=String(fields.get('reason')??'').trim();
 if(fields.get('attested')!=='on'||!reason||new TextEncoder().encode(reason).length>4096)throw new Error('Confirm permanent history deletion and provide an audited reason within 4096 UTF-8 bytes.');
 return {tenant_id:ref.tenant_id,purge:{run_id:ref.id,expected_step:step,finished_before:cutoff,batch_size:128,reason}};
}
