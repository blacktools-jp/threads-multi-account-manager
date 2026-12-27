import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { chromium } from 'playwright';

const baseUrl = process.env.MANUAL_BASE_URL;
const username = process.env.MANUAL_ADMIN_USERNAME;
const password = process.env.MANUAL_ADMIN_PASSWORD;
if (!baseUrl || !username || !password) {
  throw new Error('Set MANUAL_BASE_URL, MANUAL_ADMIN_USERNAME, and MANUAL_ADMIN_PASSWORD.');
}

const outputDir = path.resolve(
  process.env.MANUAL_OUTPUT_DIR ?? path.join(import.meta.dirname, '..', 'manual-output'),
);
const ignoreHTTPSErrors = process.env.MANUAL_IGNORE_HTTPS_ERRORS === 'true';
await mkdir(outputDir, { recursive: true });
const browser = await chromium.launch({ headless: true });
try {
  const context = await browser.newContext({
    viewport: { width: 1280, height: 800 },
    ignoreHTTPSErrors,
    reducedMotion: 'reduce',
  });
  const page = await context.newPage();
  await page.goto(new URL('/login', baseUrl).toString(), { waitUntil: 'domcontentloaded' });
  await page.locator('input[name="username"]').fill(username);
  await page.locator('input[name="password"]').fill(password);
  const [loginResponse] = await Promise.all([
    page.waitForResponse((res) => new URL(res.url()).pathname === '/login' && res.request().method() === 'POST'),
    page.locator('button[type="submit"]').click(),
  ]);
  if (loginResponse.status() === 401 || loginResponse.status() === 429) {
    throw new Error(`Login failed with HTTP ${loginResponse.status()}. Check credentials or APP_COOKIE_SECURE.`);
  }
  await page.waitForURL((url) => url.pathname === '/', { timeout: 15000 });

  const routes = [
    ['dashboard', '/'],
    ['accounts', '/accounts'],
    ['posts', '/posts'],
    ['recurring', '/recurring'],
    ['analytics', '/analytics'],
    ['errors', '/errors'],
  ];
  const manual = [
    '# Threads マルチアカウント管理画面',
    '',
    `生成日時: ${new Date().toISOString()}`,
    '',
    '## 画面一覧',
    '',
  ];
  for (const [name, route] of routes) {
    const url = new URL(route, baseUrl).toString();
    const response = await page.goto(url, { waitUntil: 'domcontentloaded' });
    if (!response?.ok()) throw new Error(`Could not open ${route} (HTTP ${response?.status() ?? 'unknown'}).`);
    const currentPath = new URL(page.url()).pathname;
    if (currentPath === '/login') {
      throw new Error(`Session expired or cookie rejected while opening ${route} (redirected to /login).`);
    }
    const heading = page.locator('main h1').first();
    const title = (await heading.count()) > 0 ? await heading.textContent() : name;
    const screenshot = `${name}.png`;
    await page.screenshot({ path: path.join(outputDir, screenshot), fullPage: true });
    manual.push(`### ${title?.trim() || name}`, '', `![${name}](${screenshot})`, '');
  }
  await writeFile(path.join(outputDir, 'README.md'), `${manual.join('\n')}\n`, 'utf8');
  process.stdout.write(`Manual generated in ${outputDir}\n`);
} finally {
  await browser.close();
}
