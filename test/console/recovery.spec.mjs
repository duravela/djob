import {test, expect} from '@playwright/test';
const controller = () => 'http://127.0.0.1:' + process.env.DJOB_CONSOLE_TEST_HTTP_PORT;
const target = () => 'http://127.0.0.1:' + process.env.DJOB_CONSOLE_TEST_TARGET_PORT;
const bytes = value => Buffer.from(JSON.stringify(value)).toString('base64');
async function mutate(page, id, operation, value, tenant = 'alpha') {
  const response = await page.request.post(controller() + '/api/jobs/v1/mutate', {headers: {Authorization: 'Bearer ' + process.env.DJOB_CONSOLE_PLATFORM_TOKEN}, data: {tenant_id: operation === 'put_resource' ? '' : tenant, command: {request_id: 'recovery-fixture/' + id, at: new Date().toISOString()}, [operation]: value}});
  expect(response.ok(), await response.text()).toBeTruthy();
}
async function getRun(page, id, tenant = 'alpha') {
  const token = tenant === 'alpha' ? process.env.DJOB_CONSOLE_READER_TOKEN : process.env.DJOB_CONSOLE_PLATFORM_TOKEN;
  const response = await page.request.post(controller() + '/api/jobs/v1/get', {headers: {Authorization: 'Bearer ' + token}, data: {reference: {kind: 'RUN', tenant_id: tenant, id}}});
  expect(response.ok()).toBeTruthy(); return (await response.json()).run;
}
async function unknown(page, id) {
  await mutate(page, id + '-binding', 'put_binding', {binding: {id, driver: 'http', driver_version: '1', config: bytes({operations: [{name: 'execute', method: 'POST', url: target() + '/effects/uncertain'}]})}});
  await mutate(page, id + '-definition', 'put_definition', {definition: {id, runtime: 'steps/v1', handler: 'invoke', handler_version: '1', binding_id: id, input: bytes({command: 'synthetic'})}});
  await mutate(page, id + '-launch', 'launch', {definition_id: id, definition_revision: '1', run_id: id});
  await expect.poll(async () => (await getRun(page, id)).status).toBe('unknown');
}
async function signIn(page, id, role = 'PLATFORM') {
  await page.goto('/#/runs?tenant=alpha&id=' + id);
  await page.getByLabel('API credential', {exact: true}).fill(process.env['DJOB_CONSOLE_' + role + '_TOKEN']);
  await page.getByRole('button', {name: 'Sign in', exact: true}).click();
  await expect(page.getByRole('dialog').getByRole('heading', {name: id, exact: true})).toBeVisible();
}
async function prepare(page) {
  await page.getByRole('button', {name: 'Resolve unknown outcome', exact: true}).click();
  await expect(page.getByLabel('Expected checkpoint', {exact: true})).toHaveAttribute('readonly', '');
  await page.getByLabel('Confirmed outcome', {exact: true}).selectOption('failed');
  await page.getByLabel('Evidence and reason', {exact: true}).fill('Device log independently confirms the command failed.');
  await page.getByLabel('Verified result (optional)', {exact: true}).fill('Reconciled device log');
  await page.getByLabel('I independently verified this terminal outcome.', {exact: true}).check();
  await page.getByRole('button', {name: 'Review request', exact: true}).click();
  await expect(page.getByRole('heading', {name: 'Review changes', exact: true})).toBeVisible();
  return JSON.parse(await page.getByRole('dialog').locator('pre').first().innerText());
}

test('operator resolves a real unknown outcome and inspects its audit without replaying the effect', async ({page, browser}, testInfo) => {
  const id = 'recovery-verified';
  await unknown(page, id);
  const before = await getRun(page, id);
  const counts = await (await page.request.get(target() + '/counts')).json();
  const reader = await browser.newContext();
  const readerPage = await reader.newPage();
  await signIn(readerPage, id, 'READER');
  await expect(readerPage.getByRole('button', {name: 'Resolve unknown outcome', exact: true})).toHaveCount(0);
  await expect(readerPage.getByRole('button', {name: 'Request cancellation', exact: true})).toHaveCount(0);
  await reader.close();
  await signIn(page, id);
  await page.getByRole('dialog').getByRole('link', {name: 'Run diagnostics'}).click();
  await expect(page.getByText('Outcome unresolved', {exact: true})).toBeVisible();
  await expect(page.getByRole('button', {name: 'Renew grant'})).toHaveCount(0);
  await page.getByRole('link', {name: 'Review unresolved outcome'}).click();
  const q = await prepare(page);
  expect(q.resolve_run.expected_step || '0').toBe(before.step || '0');
  expect(q.resolve_run.status).toBe('failed');
  const explanation = await page.getByRole('dialog').locator('.dialog-body > p').nth(1).boundingBox();
  const header = await page.getByRole('dialog').locator('.dialog-heading').boundingBox();
  expect(explanation.y).toBeGreaterThanOrEqual(header.y + header.height);
  await page.screenshot({path: testInfo.outputPath('desktop-recovery-review.png'), fullPage: true});
  await page.getByRole('button', {name: 'Confirm and submit', exact: true}).click();
  await expect(page.getByRole('heading', {name: 'Change confirmed', exact: true})).toBeVisible();
  let release, received;
  const gate = new Promise(done => { release = done; });
  const held = new Promise(done => { received = done; });
  await page.route('**/api/console/v1/query/get', async route => {
    if (route.request().postDataJSON().reference.kind !== 'RESOLUTION') return route.continue();
    const response = await route.fetch(); received();
    await gate; await route.fulfill({response});
  }, {times: 1});
  await page.getByRole('button', {name: 'Inspect recovery audit', exact: true}).click();
  await held;
  await page.getByRole('button', {name: 'Close dialog', exact: true}).click();
  await page.getByRole('button', {name: 'Open review', exact: true}).click();
  const late = page.waitForResponse(response => response.url().endsWith('/query/get') && response.request().postDataJSON().reference.kind === 'RESOLUTION');
  release(); await late;
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
  await expect(page.getByRole('heading', {name: 'Change confirmed', exact: true})).toBeVisible();
  await page.getByRole('button', {name: 'Inspect recovery audit', exact: true}).click();
  await expect(page.getByRole('heading', {name: 'Recovery audit', exact: true})).toBeVisible();
  await expect(page.getByRole('dialog')).toContainText('console/platform');
  await expect(page.getByRole('dialog')).toContainText(q.resolve_run.reason);
  await expect(page.getByRole('dialog')).toContainText(q.command.request_id);
  await page.setViewportSize({width: 390, height: 844});
  expect(await page.getByRole('dialog').evaluate(node => node.scrollWidth <= node.clientWidth)).toBeTruthy();
  await page.screenshot({path: testInfo.outputPath('mobile-recovery-audit.png'), fullPage: true});
  await page.getByRole('button', {name: 'Back to review', exact: true}).click();
  await page.getByRole('button', {name: 'Done', exact: true}).click();
  const after = await getRun(page, id);
  expect(after.status).toBe('failed');
  expect(BigInt(after.step)).toBe(BigInt(before.step || '0') + 1n);
  expect(after.result).toBe(Buffer.from('Reconciled device log').toString('base64'));
  expect((await (await page.request.get(target() + '/counts')).json())['/effects/uncertain']).toBe(counts['/effects/uncertain']);
  const action = await page.request.post(controller() + '/api/jobs/v1/get', {headers: {Authorization: 'Bearer ' + process.env.DJOB_CONSOLE_READER_TOKEN}, data: {reference: {kind: 'ACTION', tenant_id: 'alpha', run_id: id, sequence: '1'}}});
  expect((await action.json()).action.status).toBe('unknown');

});

test('a stale reviewed recovery is rejected without rebasing its checkpoint', async ({page}) => {
  const id = 'recovery-stale';
  await unknown(page, id);
  await signIn(page, id);
  const q = await prepare(page);
  await mutate(page, id + '-elsewhere', 'resolve_run', {...q.resolve_run, status: 'cancelled', reason: 'Independently reconciled by another operator'});
  await page.getByRole('button', {name: 'Confirm and submit', exact: true}).click();
  await expect(page.getByRole('heading', {name: 'Request rejected', exact: true})).toBeVisible();
  expect(JSON.parse(await page.getByRole('dialog').locator('pre').first().innerText())).toEqual(q);
  expect((await getRun(page, id)).status).toBe('cancelled');
});


test('resource recovery binds a global epoch and rejects a stale blocked snapshot', async ({page}) => {
  const id = 'recovery-resource-stale';
  await mutate(page, id, 'put_resource', {spec: {id, duplex: 'half', capacity: 1}});
  await page.route('**/api/console/v1/query/get', async route => {
    const reference = route.request().postDataJSON().reference;
    if (reference.kind === 'RESOURCE' && reference.id === id) {
      // A lagging replica can still report an old blocked epoch.
      await route.fulfill({json: {reference: {kind: 'RESOURCE', id}, resource: {spec: {id, duplex: 'half', capacity: 1}, state: 'blocked', epoch: '9007199254740993'}}});
      return;
    }
    await route.continue();
  });
  await page.goto('/#/resources?tenant=alpha&id=' + id);
  await page.getByLabel('API credential', {exact: true}).fill(process.env.DJOB_CONSOLE_PLATFORM_TOKEN);
  await page.getByRole('button', {name: 'Sign in', exact: true}).click();
  await page.getByRole('button', {name: 'Confirm quiescence', exact: true}).click();
  await expect(page.getByLabel('Expected resource epoch', {exact: true})).toHaveValue('9007199254740993');
  await expect(page.getByLabel('Expected resource epoch', {exact: true})).toHaveAttribute('readonly', '');
  await page.getByLabel('Evidence and reason', {exact: true}).fill('Independently verified prior access and device activity have stopped.');
  await page.getByLabel('I independently verified that prior access and device activity have stopped.', {exact: true}).check();
  await page.getByRole('button', {name: 'Review request', exact: true}).click();
  const q = JSON.parse(await page.getByRole('dialog').locator('pre').first().innerText());
  expect(q.tenant_id).toBeUndefined();
  expect(q.resolve_resource).toEqual({resource_id: id, expected_epoch: '9007199254740993', reason: 'Independently verified prior access and device activity have stopped.', quiescent: true});
  await page.getByRole('button', {name: 'Confirm and submit', exact: true}).click();
  await expect(page.getByRole('heading', {name: 'Request rejected', exact: true})).toBeVisible();
  expect(JSON.parse(await page.getByRole('dialog').locator('pre').first().innerText())).toEqual(q);
  const actual = await page.request.post(controller() + '/api/jobs/v1/get', {headers: {Authorization: 'Bearer ' + process.env.DJOB_CONSOLE_PLATFORM_TOKEN}, data: {reference: {kind: 'RESOURCE', id}}});
  const resource = (await actual.json()).resource;
  expect(resource.state).toBe('available');
  expect(resource.epoch || '0').toBe('0');
});

test('platform holds a real pool, lets existing conversations drain and reopens queued admission', async ({page, browser}) => {
  const id = 'recovery-pool';
  const dialog = page.getByRole('dialog');
  const click = name => page.getByRole('button', {name, exact: true}).click();
  const open = () => page.getByRole('link', {name: id, exact: true}).click();
  const review = async () => {
    await click('Review request');
    await expect(dialog.getByRole('heading', {name: 'Review changes', exact: true})).toBeVisible();
    return JSON.parse(await dialog.locator('pre').first().innerText());
  };
  const submit = async audit => {
    await click('Confirm and submit');
    await expect(dialog.getByRole('heading', {name: 'Change confirmed', exact: true})).toBeVisible();
    if (audit) {
      await click('Inspect ' + audit + ' audit');
      await expect(dialog.getByText('console/platform', {exact: true})).toBeVisible();
      await click('Back to review');
    }
    await click('Done');
    await expect(dialog).not.toBeVisible();
  };
  const maintenance = async (hold, expected_revision) => {
    await click(hold ? 'Place maintenance hold' : 'Reopen resource');
    const reason = hold ? 'Replace the storage array' : 'Replacement verified';
    await page.getByLabel('Maintenance reason').fill(reason);
    const q = await review();
    expect(q.tenant_id).toBeUndefined();
    expect(q.set_maintenance).toEqual({resource_id: id, hold, reason, expected_revision});
    await submit('maintenance');
  };
  await page.goto('/#/resources?tenant=alpha');
  await page.getByLabel('API credential', {exact: true}).fill(process.env.DJOB_CONSOLE_PLATFORM_TOKEN);
  await click('Sign in');
  await click('New resource');
  await page.getByLabel('ID', {exact: true}).fill(id);
  await page.getByLabel('Capacity', {exact: true}).fill('2');
  await page.getByLabel('Duplex profile').selectOption('half');
  await click('Review request');
  await expect(dialog).toContainText('require a capacity of 1');
  await page.getByLabel('Duplex profile').selectOption('none');
  expect((await review()).put_resource.spec.capacity).toBe(2);
  await submit();
  await open();
  await click('Edit');
  await expect(page.getByLabel('Capacity', {exact: true})).toHaveValue('2');
  await page.getByLabel('Capacity', {exact: true}).fill('3');
  const edit = (await review()).put_resource;
  expect(edit.expected_revision).toBe('1');
  expect(edit.spec.capacity).toBe(3);
  await submit();

  const peer = id + '-peer';
  await mutate(page, peer, 'put_tenant', {max_running: '1'}, peer);
  const tenant = key => key === '-second' ? peer : 'alpha';

  // This fixture only waits for a finish command. It never dispatches an
  // external operation through the resource-free HTTP driver.
  for (const owner of ['alpha', peer]) {
    await mutate(page, id + '-grant-' + owner, 'put_grant', {resource_id: id, allowed: true}, owner);
    await mutate(page, id + '-binding-' + owner, 'put_binding', {binding: {id, driver: 'http', driver_version: '1', config: bytes({operations: [{name: 'execute', method: 'POST', url: target() + '/effects/unused'}]})}}, owner);
    await mutate(page, id + '-definition-' + owner, 'put_definition', {definition: {id, runtime: 'steps/v1', handler: 'conversation', handler_version: '1', binding_id: id, resources: [id], input: bytes({operations: ['execute'], max_actions: 1, idle_timeout_ns: 60000000000})}}, owner);
  }
  const launch = async key => mutate(page, id + '-launch-' + key, 'launch', {definition_id: id, definition_revision: '1', run_id: id + key}, tenant(key));
  const wait = async (key, status) => expect.poll(async () => (await getRun(page, id + key, tenant(key))).status).toBe(status);
  const finish = async key => {
    await mutate(page, id + '-finish-' + key, 'signal', {run_id: id + key, event_id: 'conversation/1/1', key: 'conversation/1/1', data: bytes({finish: true})}, tenant(key));
    await wait(key, 'succeeded');
  };
  await launch('-first'); await wait('-first', 'waiting');
  await launch('-second'); await wait('-second', 'waiting');
  await open();
  await expect(dialog).toContainText('2 / 3 · 0 blocked');
  await expect(dialog.getByRole('button', {name: 'Edit', exact: true})).toHaveCount(0);
  await maintenance(true, '2');
  await open();
  await expect(dialog.getByText('Replace the storage array', {exact: true})).toBeVisible();
  await expect(dialog.getByText('console/platform', {exact: true})).toBeVisible();
  const table = dialog.getByRole('table', {name: 'Resource allocations'});
  await expect(table).toContainText(id + '-first');
  await expect(table).toContainText(id + '-second');
  await page.setViewportSize({width: 390, height: 844});
  expect(await dialog.evaluate(node => node.scrollWidth <= node.clientWidth)).toBeTruthy();
  await launch('-third');
  await finish('-first');
  await dialog.getByRole('button', {name: 'Refresh', exact: true}).click();
  await expect(dialog).toContainText('1 / 3 · 0 blocked');
  await expect(dialog).toContainText('New claims on hold');
  await expect(table).toContainText(id + '-second');
  await expect(table).not.toContainText(id + '-first');
  expect((await getRun(page, id + '-third')).status).toBe('ready');
  const reader = await browser.newContext();
  try {
    const scoped = await reader.newPage();
    await scoped.goto('/#/diagnostics?tenant=alpha&id=' + id + '-third');
    await scoped.getByLabel('API credential', {exact: true}).fill(process.env.DJOB_CONSOLE_READER_TOKEN);
    await scoped.getByRole('button', {name: 'Sign in', exact: true}).click();
    const ownership = scoped.getByRole('table', {name: 'Resource ownership'});
    await expect(ownership).toContainText('Maintenance hold');
    await expect(ownership).toContainText('1 / 3 in use');
    await expect(scoped.getByText('Maintenance hold', {exact: true})).toBeVisible();
    await expect(scoped.locator('body')).not.toContainText(peer);
    await expect(scoped.locator('body')).not.toContainText('Replace the storage array');
    await expect(ownership.getByRole('link')).toHaveCount(0);
  } finally { await reader.close(); }
  await maintenance(false, '3');
  await wait('-third', 'waiting');
  await open();
  await expect(dialog.getByRole('button', {name: 'Place maintenance hold'})).toBeVisible();
  await expect(table).toContainText(id + '-third');
  await finish('-second'); await finish('-third');
});

test('mixed pool recovery selects one exact blocked epoch and rejects stale evidence', async ({page}) => {
  const id = 'recovery-pool-stale';
  const spec = {id, duplex: 'none', capacity: 4};
  await mutate(page, id, 'put_resource', {spec});
  // Model an old replica that shows two blocks and one unrelated live owner.
  const selected = '9007199254740993', latest = '9007199254740999';
  await page.route('**/api/console/v1/query/get', async route => {
    const {reference} = route.request().postDataJSON();
    if (reference.kind !== 'RESOURCE' || reference.id !== id) return route.continue();
    await route.fulfill({json: {reference, resource: {spec, revision: '1', state: 'owned', epoch: latest,
      maintenance: {actor: 'platform', reason: '<inspection>'},
      allocations: [
        {state: 'blocked', epoch: selected, owner_tenant_id: 'alpha', run_id: 'verify-this'},
        {state: 'blocked', epoch: '9007199254740995', owner_tenant_id: 'beta', run_id: 'other-block'},
        {state: 'owned', epoch: latest, owner_tenant_id: 'gamma', run_id: 'still-active'},
      ],
    }}});
  });
  await page.goto('/#/resources?tenant=alpha&id=' + id);
  await page.getByLabel('API credential', {exact: true}).fill(process.env.DJOB_CONSOLE_PLATFORM_TOKEN);
  const click = name => page.getByRole('button', {name, exact: true}).click();
  await click('Sign in');
  const dialog = page.getByRole('dialog');
  await expect(dialog).toContainText('3 / 4 · 2 blocked');
  await expect(dialog.getByText('<inspection>', {exact: true})).toBeVisible();
  await expect(dialog.getByRole('button', {name: /Confirm quiescence/})).toHaveCount(2);
  await click('Confirm quiescence for epoch ' + selected);
  await expect(page.getByLabel('Expected resource epoch')).toHaveValue(selected);
  await expect(dialog).toContainText('verify-this');
  await expect(dialog).not.toContainText('other-block');
  await page.getByLabel('Evidence and reason').fill('Verified the first connection is closed.');
  await page.getByLabel('I independently verified that prior access and device activity have stopped.').check();
  await click('Review request');
  await expect(dialog.getByRole('heading', {name: 'Review changes'})).toBeVisible();
  const envelope = JSON.parse(await dialog.locator('pre').first().innerText());
  expect(envelope.resolve_resource.expected_epoch).toBe(selected);
  await click('Confirm and submit');
  await expect(dialog.getByRole('heading', {name: 'Request rejected'})).toBeVisible();
  expect(JSON.parse(await dialog.locator('pre').first().innerText())).toEqual(envelope);
});

test('platform reviews, inspects and clears independent rate limits on a real resource', async ({page}) => {
  const id = 'recovery-rate';
  const dialog = page.getByRole('dialog');
  const click = name => page.getByRole('button', {name, exact: true}).click();
  const open = () => page.getByRole('link', {name: id, exact: true}).click();
  const field = name => dialog.getByLabel(name, {exact: true});
  const edit = async (clear) => {
    await click('Edit rate limits');
    await expect(field('Claim interval (seconds)')).toHaveValue(clear ? '0.001000001' : '0');
    await expect(field('Action burst')).toHaveValue(clear ? '7' : '0');
    const reason = clear ? 'Release limits after migration' : 'Protect the upstream service';
    await field('Rate change reason').fill(reason);
    await field('Claim interval (seconds)').fill(clear ? '0' : '0.001000001');
    await click('Review request');
    await expect(page.getByText('For each limit use an interval', {exact: false})).toBeVisible();
    await field('Claim burst').fill(clear ? '0' : '3');
    await field('Action interval (seconds)').fill(clear ? '0' : '86400');
    await field('Action burst').fill(clear ? '0' : '7');
    await click('Review request');
    await expect(dialog.getByRole('heading', {name: 'Review changes', exact: true})).toBeVisible();
    const q = JSON.parse(await dialog.locator('pre').first().innerText());
    expect(q.tenant_id).toBeUndefined();
    expect(q.set_rate).toEqual({resource_id: id, expected_revision: clear ? '2' : '1', reason, policy: {
      claim_interval_ns: clear ? '0' : '1000001', claim_burst: clear ? 0 : 3,
      action_interval_ns: clear ? '0' : '86400000000000', action_burst: clear ? 0 : 7
    }});
    await click('Confirm and submit');
    await expect(dialog.getByRole('heading', {name: 'Change confirmed', exact: true})).toBeVisible();
    await click('Inspect rate audit');
    await expect(dialog).toContainText(clear ? 'Rate policy cleared at revision 3.' : 'Rate policy set at revision 2.');
    await expect(dialog.getByText('console/platform', {exact: true})).toBeVisible();
    await click('Back to review');
    await click('Done');
    await expect(dialog).not.toBeVisible();
  };
  await mutate(page, id + '-create', 'put_resource', {spec: {id, capacity: 3, duplex: 'none'}});
  await page.goto('/#/resources?tenant=alpha');
  await page.getByLabel('API credential', {exact: true}).fill(process.env.DJOB_CONSOLE_PLATFORM_TOKEN);
  await click('Sign in');
  await open();
  await edit(false);
  await open();
  await expect(dialog).toContainText('1 per 0.001000001 s · burst 3');
  await expect(dialog).toContainText('1 per 86400 s · burst 7');
  await edit(true);
  await open();
  await expect(dialog).toContainText('Claim rateOff');
  await expect(dialog).toContainText('Action rateOff');
});

test('worker-free reservations retain capacity without exposing recovery or resize', async ({page}) => {
  // The bundled HTTP driver intentionally refuses resource-backed effects.
  // Model the resource snapshots returned for a reservation-capable driver.
  const slot = {state: 'reserved', epoch: '9007199254740993', owner_tenant_id: 'alpha', run_id: 'report', attempt_id: 'submitted'};
  const record = (id, capacity, allocation) => ({reference: {kind: 'RESOURCE', id},
    resource: {spec: {id, duplex: 'none', capacity}, revision: '2', ...allocation}});
  const records = [
    record('single', 1, slot),
    record('pool', 3, {state: 'owned', epoch: '9007199254740994', allocations: [slot,
      {state: 'blocked', epoch: '9007199254740994', owner_tenant_id: 'beta', run_id: 'blocked-run'}]}),
  ];
  await page.route('**/api/console/v1/query/list', async route => {
    if (route.request().postDataJSON().kind !== 'RESOURCE') return route.continue();
    await route.fulfill({json: {records}});
  });
  await page.route('**/api/console/v1/query/get', async route => {
    const {reference} = route.request().postDataJSON();
    if (reference.kind !== 'RESOURCE') return route.continue();
    await route.fulfill({json: records.find(r => r.reference.id === reference.id)});
  });
  await page.goto('/#/resources?tenant=alpha');
  await page.getByLabel('API credential', {exact: true}).fill(process.env.DJOB_CONSOLE_PLATFORM_TOKEN);
  await page.getByRole('button', {name: 'Sign in', exact: true}).click();
  const dialog = page.getByRole('dialog');
  for (const [id, usage, blocked] of [['single', '1 / 1 · 1 reserved', 0], ['pool', '2 / 3 · 1 reserved', 1]]) {
    const link = page.getByRole('link', {name: id, exact: true});
    await expect(page.getByRole('row').filter({has: link})).toContainText(usage);
    await link.click();
    await expect(dialog).toContainText(usage + ' · ' + blocked + ' blocked');
    const row = dialog.getByRole('row').filter({hasText: slot.epoch});
    await expect(row.getByRole('link', {name: slot.run_id})).toBeVisible();
    await expect(row).toContainText('Last attempt submitted');
    await expect(row).toContainText('No worker lease');
    await expect(row.getByRole('button')).toHaveCount(0);
    await expect(dialog.getByRole('button', {name: 'Edit', exact: true})).toHaveCount(0);
    await expect(dialog.getByRole('button', {name: /Confirm quiescence/})).toHaveCount(blocked);
    await page.keyboard.press('Escape');
    await expect(dialog).not.toBeVisible();
  }
});
