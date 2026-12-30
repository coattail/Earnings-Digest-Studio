// The worker only requests fixed financial statement endpoints. Never forward
// a visitor-supplied URL, credentials, or the referring page to a data source.
const sources = new Set([
  'https://datacenter-web.eastmoney.com/api/data/v1/get',
  'https://datacenter.eastmoney.com/securities/api/data/v1/get',
]);

async function getStatement(url, signal) {
  const target = new URL(url);
  if (!sources.has(target.origin + target.pathname) || target.username || target.password) {
    throw Error('数据源地址无效。');
  }
  const response = await fetch(target, {
    signal, cache: 'no-store', credentials: 'omit', redirect: 'error', referrerPolicy: 'no-referrer',
  });
  if (!response.ok) throw Error('数据源暂时不可用。');
  const text = await response.text();
  if (!text || text.length > 16 * 1024 * 1024) throw Error('财务报表大小异常。');
  return text;
}

let worker;
let sequence = 0;

export async function generate(ticker, period, signal, progress) {
  const id = ++sequence;
  const requests = new AbortController();
  if (!worker) progress('首次加载财报工具，可能需要数秒…');
  worker ??= new Worker(new URL('./worker.js', import.meta.url));
  const engine = worker;
  const terminate = () => {
    engine.terminate();
    if (worker === engine) worker = null;
  };
  let timeout, abort;
  try {
    return await new Promise((resolve, reject) => {
      abort = () => {
        terminate();
        reject(new DOMException('已取消', 'AbortError'));
      };
      signal.addEventListener('abort', abort, {once: true});
      timeout = setTimeout(() => {
        terminate();
        reject(Error('加载超时，请检查网络并重试。'));
      }, 90000);
      engine.onerror = () => {
        terminate();
        reject(Error('财报工具加载失败，请刷新网页或使用新版浏览器。'));
      };
      engine.onmessage = async ({data}) => {
        if (data.id !== id || signal.aborted) return;
        if (data.type === 'progress') progress(data.message);
        if (data.type === 'error') reject(Error(data.message));
        if (data.type === 'result') {
          if (data.period !== period || !data.html || !data.pages) reject(Error('所选季度与报告不符。'));
          else resolve(data);
        }
        if (data.type !== 'fetch') return;
        const reply = {type: 'response', id, url: data.url};
        const controller = new AbortController();
        const stop = () => controller.abort();
        requests.signal.addEventListener('abort', stop, {once: true});
        const timer = setTimeout(stop, 22000);
        try {
          reply.text = await getStatement(data.url, controller.signal);
        } catch {
          reply.error = '无法连接到数据源，请检查网络后重试。';
        } finally {
          clearTimeout(timer);
          requests.signal.removeEventListener('abort', stop);
        }
        if (!requests.signal.aborted) engine.postMessage(reply);
      };
      engine.postMessage({id, ticker, period});
    });
  } finally {
    requests.abort();
    clearTimeout(timeout);
    engine.onerror = engine.onmessage = null;
    signal.removeEventListener('abort', abort);
  }
}

export function autocomplete(input, list, select) {
  let directory, loading, active = -1;
  const clean = text => text.normalize('NFKC').toLowerCase().replace(/[\s.\-]/g, '');
  const markets = {SEC: '美股', HKEX: '港股', SHA: '沪市', SHE: '深市', BSE: '北交所'};
  function hide() {
    active = -1;
    input.setAttribute('aria-expanded', 'false');
    input.removeAttribute('aria-activedescendant');
    list.hidden = true;
  }
  function pick(code) {
    hide();
    select(code);
  }
  function show() {
    hide();
    const term = clean(input.value);
    if (!term || document.activeElement !== input || !directory) return;
    const exact = [], prefix = [], other = [];
    for (const entry of directory) {
      const [ticker, name, , aliases] = entry;
      const code = clean(ticker);
      if (code === term || clean(name) === term || (" " + aliases + " ").includes(" " + term + " ")) exact.push(entry);
      else if (prefix.length < 7 && (code.startsWith(term) || name.startsWith(term))) prefix.push(entry);
      else if (other.length < 7 && aliases.includes(term)) other.push(entry);
    }
    const matches = [...exact, ...prefix, ...other].slice(0, 7);
    if (!matches.length) return;
    list.replaceChildren(...matches.map(([ticker, name, market], i) => {
      const row = document.createElement('div');
      row.setAttribute('role', 'option');
      row.id = 'match-' + i;
      for (const [tag, value] of [['strong', ticker], ['span', name], ['small', markets[market]]]) {
        const node = document.createElement(tag);
        node.textContent = value;
        row.append(node);
      }
      row.onmousedown = event => event.preventDefault();
      row.onclick = () => pick(ticker);
      return row;
    }));
    input.setAttribute('aria-expanded', 'true');
    list.hidden = false;
  }
  input.onfocus = () => {
    if (!directory && !loading) {
      loading = fetch('companies.json').then(r => r.json()).then(rows => {
        directory = rows;
        show();
      }).catch(() => { loading = null; }); // Free entry still works without suggestions.
    }
  };
  input.addEventListener('input', show);
  input.onblur = hide;
  input.onkeydown = event => {
    if (event.isComposing || list.hidden) return;
    if (event.key === 'Escape') hide();
    if (event.key === 'Enter' && active >= 0) {
      event.preventDefault();
      pick(list.children[active].firstChild.textContent);
    }
    if (!['ArrowDown', 'ArrowUp'].includes(event.key)) return;
    event.preventDefault();
    const n = list.children.length;
    const delta = event.key === 'ArrowDown' ? 1 : -1;
    active = active === -1 && delta === -1 ? n - 1 : (active + n + delta) % n;
    Array.from(list.children).forEach((row, i) => row.setAttribute('aria-selected', String(i === active)));
    input.setAttribute('aria-activedescendant', list.children[active].id);
    list.children[active].scrollIntoView({block: 'nearest'});
  };
  return hide;
}
