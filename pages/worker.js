// Keep Python, the offline directory and report layout off the UI thread.
'use strict';

let runtime;
const waiting = new Map();
const base = new URL('runtime/', self.location.href);

async function initialize() {
  importScripts(new URL('pyodide.js', base).href);
  const [python, archive] = await Promise.all([
    loadPyodide({ indexURL: base.href, packages: ['jinja2'] }),
    fetch(new URL('studio.zip', base)).then(response => {
      if (!response.ok) throw new Error('Missing renderer');
      return response.arrayBuffer();
    }),
  ]);
  python.unpackArchive(archive, 'zip');
  python.runPython('from browser_report import plan, generate');
  return { plan: python.globals.get('plan'), generate: python.globals.get('generate') };
}

function statement(id, url) {
  const key = JSON.stringify([id, url]);
  return new Promise(resolve => {
    function finish(text) {
      clearTimeout(timer);
      waiting.delete(key);
      resolve([url, typeof text === 'string' ? text : null]);
    }
    const timer = setTimeout(finish, 30000);
    waiting.set(key, finish);
    postMessage({ id, type: 'fetch', url });
  });
}

self.onmessage = async ({ data }) => {
  const { id, ticker, period } = data;
  if (data.type === 'response') {
    waiting.get(JSON.stringify([id, data.url]))?.(data.error ? null : data.text);
    return;
  }

  const progress = message => postMessage({ id, type: 'progress', message });
  const fail = message => postMessage({ id, type: 'error', message });
  let api;
  try {
    progress(runtime ? '正在核对证券代码…' : '首次使用，正在载入财报生成器…');
    runtime ??= initialize();
    api = await runtime;
  } catch (error) {
    runtime = null;
    console.error(error);
    return fail('财报生成器载入失败，请刷新页面后重试。');
  }
  try {
    const plan = JSON.parse(api.plan(ticker, period));
    if (plan.message) return fail(plan.message);
    progress('正在获取' + plan.name + '的财务报表…');
    const entries = await Promise.all(plan.urls.map(url => statement(id, url)));
    progress('正在计算单季指标并排版…');
    const result = JSON.parse(api.generate(ticker, period, JSON.stringify(Object.fromEntries(entries))));
    if (result.message) return fail(result.message);
    postMessage({ id, type: 'result', ...result });
  } catch (error) {
    console.error(error);
    fail('无法生成该季度的财报，请核对公司和季度后重试。');
  }
};
