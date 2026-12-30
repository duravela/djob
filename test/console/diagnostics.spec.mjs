import {test, expect} from '@playwright/test';

const command = id => ({request_id: 'diagnostics/' + id, at: new Date().toISOString()});
async function jobs(page, tenant, path, body) {
  const url = `http://127.0.0.1:${process.env.DJOB_CONSOLE_TEST_HTTP_PORT}/api/jobs/v1/`;
  const response = await page.request.post(url + path, {
    headers: {Authorization: 'Bearer ' + process.env.DJOB_CONSOLE_PLATFORM_TOKEN},
    data: {tenant_id: tenant, ...body},
  });
  expect(response.ok(), await response.text()).toBeTruthy();
  return response.json();
}
async function seed(page, tenant, count) {
  const put = (id, body) => jobs(page, tenant, 'mutate', {command: command(`${tenant}/${id}`), ...body});
  if (tenant !== 'alpha') await put('tenant', {put_tenant: {max_running: '4'}});
  await put('define', {put_definition: {definition: {
    id: 'diagnostic-export', runtime: 'steps/v1', handler: 'sha256', handler_version: '1',
    input: Buffer.from('hidden report data').toString('base64'),
  }}});
  if (tenant !== 'alpha') {
    const {policy} = await jobs(page, tenant, 'lifecycle', {});
    delete policy.tenant_id;
    delete policy.revision;
    policy.class = 'renewable';
    policy.grant_definition_id = 'diagnostic-export';
    await jobs(page, tenant, 'lifecycle/change', {command: command('policy'),
      change: {expected_revision: '0', policy, reason: 'Enable export extensions'}});
  }
  for (let i = 0; i < count; ++i) {
    await jobs(page, tenant, 'control', {command: command(`${tenant}/${i}`),
      run_id: 'export-' + String(i).padStart(2, '0'), change: {expected_revision: '0',
        launch: {definition_id: 'diagnostic-export', definition_revision: '1', paused: true}}});
  }
}
async function login(page, tenant, role, id) {
  await page.goto('/#/diagnostics?' + new URLSearchParams({tenant, ...(id ? {id} : {})}));
  await page.getByLabel('API credential', {exact: true}).fill(process.env['DJOB_CONSOLE_' + role + '_TOKEN']);
  await page.getByRole('button', {name: 'Sign in', exact: true}).click();
  await expect(page.getByRole('heading', {name: 'Run diagnostics', exact: true})).toBeVisible();
}
const button = (page, name) => page.getByRole('button', {name, exact: true});

test('inspect paged runs, extend a paused grant, verify the audit and reject a stale revocation', async ({page}, testInfo) => {
  const tenant = 'diagnostic-tenant', run_id = 'export-16';
  await seed(page, tenant, 17);
  await login(page, tenant, 'PLATFORM');
  const table = page.getByRole('table', {name: 'Run diagnostics'});
  await expect(table.getByRole('rowheader')).toHaveCount(16);
  await expect(page.getByRole('region', {name: 'Tenant capacity'})).toContainText('17 / 256');
  await page.screenshot({path: testInfo.outputPath('diagnostics-queue.png')});
  await button(page, 'Paused 16').click();
  await button(page, 'Next page').click();
  await expect(table.getByRole('rowheader')).toHaveCount(1);
  await table.getByRole('link', {name: run_id}).click();
  await expect(page.getByText('Paused at checkpoint')).toBeVisible();
  await expect(page.getByText('No worker assigned')).toBeVisible();
  await page.screenshot({path: testInfo.outputPath('diagnostics-run.png'), fullPage: true});
  const current = () => jobs(page, tenant, 'lifecycle', {run_id});
  const first = (await current()).lifecycle;
  // A grant can only extend into time already consumed from its original window.
  await expect.poll(() => Date.now() - Date.parse(first.started_at)).toBeGreaterThan(1100);
  await button(page, 'Renew grant').click();
  await page.getByLabel('Additional seconds').fill('1');
  await page.getByLabel('Audit reason').fill('Provider confirmed an outstanding export');
  await button(page, 'Review request').click();
  const dialog = page.getByRole('dialog');
  await expect(dialog.getByText('Review changes')).toBeVisible();
  const envelope = JSON.parse(await dialog.locator('pre').first().innerText());
  expect(envelope.change.expected_revision).toBe(first.revision);
  expect(envelope.change.extend_ns).toBe(1000000000);
  expect((await current()).lifecycle.revision).toBe(first.revision);
  await page.reload();
  await button(page, 'Open review').click();
  expect(JSON.parse(await dialog.locator('pre').first().innerText())).toEqual(envelope);
  await button(page, 'Confirm and submit').click();
  await button(page, 'Inspect lifecycle audit').click();
  await expect(dialog).toContainText(envelope.command.request_id);
  await expect(dialog).toContainText('console/platform');
  await expect(dialog).toContainText(envelope.change.reason);
  const extended = (await current()).lifecycle;
  expect(extended.revision).toBe('2');
  expect(extended.deadline).toBe(first.deadline);
  expect(Date.parse(extended.expires_at) - Date.parse(first.expires_at)).toBe(1000);
  await button(page, 'Back to review').click();
  await button(page, 'Done').click();
  await expect(page.getByText('renewable · revision 2')).toBeVisible();
  await button(page, 'Revoke grant').click();
  await page.getByLabel('Audit reason').fill('Stop outstanding export');
  await button(page, 'Review request').click();
  await expect(dialog.getByText('Review changes')).toBeVisible();
  await jobs(page, tenant, 'lifecycle/change', {run_id, command: command('concurrent'),
    change: {expected_revision: '2', extend_ns: 1, reason: 'Simulate another operator'}});
  await button(page, 'Confirm and submit').click();
  await expect(dialog.getByText('Request rejected')).toBeVisible();
  expect((await current()).lifecycle.stopped).toBe(false);
  await button(page, 'Done').click();
  await expect(page.getByText('renewable · revision 3')).toBeVisible();
  await button(page, 'Revoke grant').click();
  await page.getByLabel('Audit reason').fill('Stop after refresh');
  await button(page, 'Review request').click();
  await button(page, 'Confirm and submit').click();
  await button(page, 'Inspect lifecycle audit').click();
  await expect(dialog).toContainText('Stop after refresh');
  expect((await current()).lifecycle.stopped).toBe(true);
});

test('a reader can follow a diagnostic link and inspect history without operator controls', async ({page}) => {
  await seed(page, 'alpha', 1);
  await login(page, 'alpha', 'READER', 'export-00');
  await expect(page.getByText('Paused at checkpoint')).toBeVisible();
  await expect(button(page, 'Revoke grant')).toHaveCount(0);
  await expect(button(page, 'Find audit')).toHaveCount(0);
  await page.getByRole('link', {name: 'Open run history'}).click();
  await page.getByRole('dialog').getByRole('link', {name: 'Run diagnostics'}).click();
  await expect(page.getByText('Paused at checkpoint')).toBeVisible();
  await page.setViewportSize({width: 390, height: 844});
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBeTruthy();
  await page.goto('/#/diagnostics?tenant=elsewhere&id=export-16');
  await expect(page.getByRole('alert')).toContainText('another tenant');
  await expect(page.getByText('export-16')).toHaveCount(0);
});
