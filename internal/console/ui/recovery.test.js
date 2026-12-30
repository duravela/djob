import test from 'node:test';
import assert from 'node:assert/strict';
import {canResolveRun, canResolveResource, buildRecoveryMutation, resourceAllocations,
  canSetMaintenance, buildMaintenanceMutation, checkResourceAudit} from './recovery.js';

const run = {reference: {kind: 'RUN', tenant_id: 'alpha', id: 'job'}, run: {id: 'job', status: 'unknown', step: '9007199254740993'}};
const resource = {reference: {kind: 'RESOURCE', id: 'bus'}, resource: {spec: {id: 'bus'}, state: 'blocked', epoch: '18446744073709551615'}};
const platform = {role: 'operator'}, operator = {role: 'operator', tenant_id: 'alpha'};
const fields = (extra = {}) => new Map(Object.entries({reason: ' Independently reconciled ', attested: 'on', status: 'failed', ...extra}));

test('recovery actions require the authorized operator and an eligible exact snapshot', () => {
  for (const role of ['reader', 'writer']) {
    assert.equal(canResolveRun({role}, run), false);
    assert.equal(canResolveResource({role}, resource), false);
  }
  assert.equal(canResolveRun(platform, run), true);
  assert.equal(canResolveRun(operator, run), true);
  assert.equal(canResolveRun({...operator, tenant_id: 'beta'}, run), false);
  assert.equal(canResolveResource(operator, resource), false);
  assert.equal(canResolveResource(platform, resource), true);
  for (const patch of [{step: 9007199254740992}, {step: '18446744073709551615'}, {status: 'running'}, {owner_id: 'worker'}, {id: 'other'}]) {
    assert.equal(canResolveRun(platform, {...run, run: {...run.run, ...patch}}), false);
  }
  for (const patch of [{epoch: 1}, {epoch: '0'}, {state: 'owned'}, {spec: {id: 'other'}}]) {
    assert.equal(canResolveResource(platform, {...resource, resource: {...resource.resource, ...patch}}), false);
  }
});

test('review binds the retained snapshot and byte result, ignoring edited identity and checkpoint fields', () => {
  const q = buildRecoveryMutation('resolve_run', fields({run_id: 'other', expected_step: '8', tenant_id: 'beta', encoding: 'json', payload: '{"n":9007199254740993}'}), run);
  assert.deepEqual(q, {tenant_id: 'alpha', resolve_run: {run_id: 'job', expected_step: '9007199254740993', status: 'failed', reason: 'Independently reconciled', result: Buffer.from('{"n":9007199254740993}').toString('base64')}});
  assert.deepEqual(buildRecoveryMutation('resolve_resource', fields({resource_id: 'other', expected_epoch: '2'}), resource), {resolve_resource: {resource_id: 'bus', expected_epoch: '18446744073709551615', quiescent: true, reason: 'Independently reconciled'}});
  const zero = {...run, run: {...run.run}}; delete zero.run.step;
  assert.equal(buildRecoveryMutation('resolve_run', fields(), zero).resolve_run.expected_step, '0');
});

test('recovery requires independent attestation, a terminal outcome and a bounded UTF-8 reason', () => {
  for (const extra of [{attested: ''}, {reason: ' '}, {reason: '界'.repeat(1366)}, {status: 'unknown'}, {encoding: 'json', payload: '{'}, {encoding: 'base64', payload: '??'}]) {
    assert.throws(() => buildRecoveryMutation('resolve_run', fields(extra), run));
  }
  assert.throws(() => buildRecoveryMutation('resolve_resource', fields({attested: ''}), resource));
  assert.equal(buildRecoveryMutation('resolve_resource', fields({reason: '界'.repeat(1365)}), resource).resolve_resource.reason.length, 1365);
});

test('history deletion binds exact known terminal checkpoint and completion cutoff', async()=>{
 const {canPurgeRun,buildPurgeMutation}=await import('./recovery.js');
 const record={reference:{kind:'RUN',tenant_id:'alpha',id:'done'},run:{id:'done',status:'failed',step:'9007199254740993',last_transition:'2026-11-12T12:00:00.123456789Z'}};
 assert.equal(canPurgeRun(operator,record),true);assert.equal(canPurgeRun({role:'writer',tenant_id:'alpha'},record),false);
 const q=buildPurgeMutation(fields(),record);assert.equal(q.purge.expected_step,'9007199254740993');assert.equal(q.purge.finished_before,record.run.last_transition);assert.equal(q.purge.batch_size,128);
 assert.equal(canPurgeRun(platform,{...record,run:{...record.run,status:'unknown'}}),false);
 assert.equal(canPurgeRun(platform,{...record,run:{...record.run,owner_id:'still-cleaning'}}),false);
 assert.throws(()=>buildPurgeMutation(fields({attested:''}),record));
 const audit={reference:{kind:'DELETION',tenant_id:'alpha',id:'done'},deletion:{run_id:'done',status:'failed',step:'9007199254740993',finished_at:record.run.last_transition}};
 assert.equal(canPurgeRun(platform,audit),true);assert.equal(canPurgeRun(platform,{...audit,deletion:{...audit.deletion,cleanup_complete:true}}),false);
});

const pool = {reference: {kind: 'RESOURCE', id: 'pool'}, resource: {
  spec: {id: 'pool', capacity: 4}, revision: '9007199254740993', state: 'owned', epoch: '9007199254741002',
  allocations: [
    {epoch: '9007199254740993', state: 'blocked', owner_tenant_id: 'alpha'},
    {epoch: '9007199254740994', state: 'blocked', owner_tenant_id: 'beta'},
    {epoch: '9007199254740996', state: 'owned', owner_tenant_id: 'alpha'},
  ],
}};

test('pool recovery requires an exact blocked epoch independent of the latest reservation and of any hold', () => {
  const held = {...pool, resource: {...pool.resource, maintenance: {actor: 'platform', reason: 'Repair'}}};
  assert.deepEqual(resourceAllocations(held.resource), pool.resource.allocations);
  assert.deepEqual(resourceAllocations(resource.resource), [resource.resource]);
  assert.deepEqual(resourceAllocations({...pool.resource, state: 'blocked', allocations: undefined}), []);
  for (const invalid of [undefined, '9007199254740996', '9007199254740992', 9007199254740994, pool.resource.epoch]) {
    assert.equal(canResolveResource(platform, held, invalid), false);
    assert.throws(() => buildRecoveryMutation('resolve_resource', fields(), held, invalid));
  }
  for (const {epoch} of pool.resource.allocations.slice(0, 2)) {
    assert.equal(canResolveResource(platform, held, epoch), true);
    assert.equal(canResolveResource(operator, held, epoch), false);
    const q = buildRecoveryMutation('resolve_resource', fields({expected_epoch: pool.resource.epoch}), held, epoch);
    assert.deepEqual(q.resolve_resource, {resource_id: 'pool', expected_epoch: epoch, reason: 'Independently reconciled', quiescent: true});
    const pending = {request: q, request_id: 'resolve'};
    const audit = {actor: 'op', request_id: 'resolve', resource_id: 'pool', epoch, quiescent: true, reason: q.resolve_resource.reason};
    checkResourceAudit(pending, audit);
    assert.throws(() => checkResourceAudit(pending, {...audit, epoch: pool.resource.epoch}));
  }
  const duplicate = {...pool, resource: {...pool.resource, allocations: [...pool.resource.allocations, pool.resource.allocations[0]]}};
  assert.equal(canResolveResource(platform, duplicate, '9007199254740993'), false);
});

test('hold and reopen bind authenticated platform snapshots, require byte-bounded reasons and verify audit correspondence', () => {
  assert.equal(canSetMaintenance(platform, pool), true);
  for (const actor of [operator, {role: 'reader'}, {role: 'writer'}]) assert.equal(canSetMaintenance(actor, pool), false);
  for (const revision of [undefined, '0', 1234, '18446744073709551615']) {
    assert.equal(canSetMaintenance(platform, {...pool, resource: {...pool.resource, revision}}), false);
  }
  for (const reason of [' ', '界'.repeat(1366)]) assert.throws(() => buildMaintenanceMutation(fields({reason}), pool));
  for (const maintenance of [undefined, {actor: 'platform', reason: 'Repair'}]) {
    const record = {...pool, resource: {...pool.resource, maintenance}};
    const request = buildMaintenanceMutation(fields({reason: ' scheduled ', hold: !maintenance ? 'false' : 'true', expected_revision: '2', resource_id: 'other'}), record);
    assert.deepEqual(request, {set_maintenance: {resource_id: 'pool', expected_revision: '9007199254740993', hold: !maintenance, reason: 'scheduled'}});
    const pending = {request, request_id: 'ticket'};
    const audit = {actor: 'op', request_id: 'ticket', resource_id: 'pool', maintenance_operation: maintenance ? 'reopen' : 'hold', resource_revision: '9007199254740994', reason: 'scheduled'};
    checkResourceAudit(pending, audit);
    for (const patch of [{request_id: 'other'}, {resource_id: 'other'}, {resource_revision: '9007199254740993'}, {maintenance_operation: 'invalid'}, {reason: 'different'}]) {
      assert.throws(() => checkResourceAudit(pending, {...audit, ...patch}));
    }
  }
});
