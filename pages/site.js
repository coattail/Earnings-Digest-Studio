import {autocomplete, generate} from './generate.js';

const $ = id => document.getElementById(id);
const periodLabel = period => period.replace('Q', ' Q');
const input = $('company');
const form = $('generate-form');
const frame = $('frame');
const pdfButtons = [$('pdf'), $('reader-pdf')];
let companies = [], report, task;
let slides = [];
let current = 0;

function showPage(index) {
  if (!slides[index]) return;
  slides[current].hidden = true;
  slides[index].hidden = false;
  current = index;
  $('prev').disabled = index === 0;
  $('next').disabled = index === slides.length - 1;
  $('page').textContent = (index + 1) + ' / ' + slides.length;
}

// Scale the original 1280 × 720 page as a unit so the type never reflows.
new ResizeObserver(([entry]) => {
  frame.style.transform = 'scale(' + entry.contentRect.width / 1280 + ')';
}).observe(frame.parentElement);

frame.addEventListener('load', () => {
  if (!report || frame.contentDocument?.URL !== new URL(report.url, location.href).href) return;
  const doc = frame.contentDocument;
  slides = Array.from(doc.querySelectorAll('.page'));
  if (slides.length !== report.pages) {
    $('loading').textContent = '预览加载失败，请尝试下载报告。';
    return;
  }
  const style = doc.createElement('style');
  style.textContent = '@media screen {html,body{overflow:hidden} main{zoom:1} .page{margin:0;box-shadow:none}}';
  doc.head.append(style);
  slides.forEach(slide => slide.hidden = true);
  current = 0;
  showPage(0);
  $('loading').hidden = true;
});

function setAddress(next) {
  const url = new URL(location.href);
  if (!next) {
    for (const key of ['ticker', 'period', 'live']) url.searchParams.delete(key);
  } else {
    url.searchParams.set('ticker', next.ticker);
    url.searchParams.set('period', next.period);
    if (next.live) url.searchParams.set('live', '1');
    else url.searchParams.delete('live');
  }
  history.replaceState(null, '', url);
}

function display(next, defaultCover = false) {
  if (report?.live) {
    URL.revokeObjectURL(report.url);
    if (report.pdf) URL.revokeObjectURL(report.pdf);
  }
  report = next;
  slides = [];
  current = 0;
  const label = next.name + ' · ' + periodLabel(next.period);
  $('report-info').textContent = label + '　/　' + (next.live ? next.source + ' · 在线生成' : 'SEC · 示例快照');
  $('reader-title').textContent = label;
  $('html').href = $('standalone').href = next.url;
  $('html').download = next.ticker + '-' + next.period + '.html';
  $('export-info').textContent = '';
  for (const button of pdfButtons) {
    button.href = next.live ? '#pdf' : next.url.replace(/\.html$/, '.pdf');
    button.download = next.ticker + '-' + next.period + '.pdf';
    button.removeAttribute('aria-disabled');
  }
  $('prev').disabled = $('next').disabled = true;
  $('page').textContent = '1 / ' + next.pages;
  $('loading').textContent = '正在加载财报…';
  $('loading').hidden = false;
  frame.contentWindow.location.replace(new URL(next.url, location.href).href);
  setAddress(defaultCover ? null : next);
  for (const card of $('cards').children) {
    if (card.dataset.url === next.url) card.setAttribute('aria-current', 'true');
    else card.removeAttribute('aria-current');
  }
}

for (const button of pdfButtons) button.onclick = async event => {
  if (!report?.live || report.pdf) return;
  event.preventDefault();
  const target = report;
  if (!slides.length || target.exporting) return;
  target.exporting = true;
  for (const node of pdfButtons) node.setAttribute('aria-disabled', 'true');
  const note = $('reader').open ? $('reader-status') : $('export-info');
  try {
    note.textContent = '准备导出…';
    const {createPDF} = await import('./export.js');
    const file = await createPDF(frame.contentDocument, target, number => {
      if (report !== target) throw Error('报告已切换');
      note.textContent = '导出 PDF　' + number + ' / ' + target.pages;
    });
    if (report !== target) return;
    target.pdf = URL.createObjectURL(file);
    for (const node of pdfButtons) node.href = target.pdf;
    note.textContent = '';
    button.click();
  } catch {
    if (report !== target) return;
    note.textContent = '直接导出失败，请单独打开报告后打印为 PDF。';
  } finally {
    if (report !== target) note.textContent = '';
    target.exporting = false;
    for (const node of pdfButtons) node.removeAttribute('aria-disabled');
  }
};

function status(message = '', error = false) {
  $('feedback').textContent = message;
  $('feedback').classList.toggle('error', error);
}

function busy(value) {
  $('generate').disabled = value;
  $('generate').querySelector('span').textContent = value ? '正在生成财报' : '获取数据并生成财报';
  $('cancel').hidden = !value;
  form.setAttribute('aria-busy', String(value));
}

function cancel() {
  task?.abort();
  task = null;
  busy(false);
  status();
}
$('cancel').onclick = () => { cancel(); status('已取消本次生成。'); };

const hideMatches = autocomplete(input, $('matches'), chooseInput);
function chooseInput(code) {
  cancel();
  hideMatches();
  input.value = code;
  $('clear').hidden = !code;
}
input.addEventListener('input', () => {
  cancel();
  $('clear').hidden = !input.value;
});
$('clear').onclick = () => { chooseInput(''); input.focus(); };
document.querySelectorAll('[data-code]').forEach(button => {
  button.onclick = () => chooseInput(button.dataset.code);
});

const now = new Date();
const thisYear = now.getFullYear();
const thisQuarter = Math.floor(now.getMonth() / 3) + 1;
for (let year = thisYear; year >= 1990; year--) $('year').add(new Option(year, year));
for (const value of ['Q1', 'Q2', 'Q3', 'Q4']) {
  const label = document.createElement('label');
  label.innerHTML = '<input type="radio" name="quarter" value="' + value + '"><span>' + value + '</span>';
  $('quarters').append(label);
}

function setPeriod(period) {
  $('selected-year').textContent = $('year').value = period.slice(0, 4);
  const limit = Number($('year').value) === thisYear ? thisQuarter : 4;
  for (const radio of form.elements.quarter) {
    const q = Number(radio.value[1]);
    radio.disabled = q > limit;
    radio.checked = q === Math.min(limit, Number(period.at(-1)));
  }
}
setPeriod(thisQuarter === 1 ? (thisYear - 1) + 'Q4' : thisYear + 'Q' + (thisQuarter - 1));
$('year').onchange = () => {
  cancel();
  setPeriod($('year').value + form.elements.quarter.value);
};
$('quarters').onchange = cancel;

function selectCompany(c, period) {
  chooseInput(c.ticker);
  setPeriod(period);
  display({...c.reports.find(r => r.period === period), ticker: c.ticker, name: c.name});
}

form.onsubmit = async event => {
  event.preventDefault();
  if (task) return;
  hideMatches();
  const code = input.value.trim();
  const period = $('year').value + form.elements.quarter.value;
  if (!code) {
    status('请输入公司名称或股票代码。', true);
    input.focus();
    return;
  }
  const controller = new AbortController();
  task = controller;
  busy(true);
  status('准备查询 ' + periodLabel(period) + ' 的财务数据…');
  try {
    const result = await generate(code, period, controller.signal, status);
    if (task !== controller) return;
    const {html, ...metadata} = result;
    const url = URL.createObjectURL(new Blob([html], {type: 'text/html;charset=utf-8'}));
    display({...metadata, live: true, url});
    input.value = result.ticker;
    status('已生成 ' + result.name + ' ' + periodLabel(period) + ' 财报，共 ' + result.pages + ' 页。');
  } catch (error) {
    if (task !== controller) return;
    status(error.message || '未能获取所选季度的财报，请重新查询。', true);
    if (report) $('report-info').textContent = '保留上次预览　/　' + report.name + ' · ' + periodLabel(report.period) +
      (report.live ? ' · 在线生成' : ' · SEC 示例');
  } finally {
    if (task === controller) {
      task = null;
      busy(false);
    }
  }
};

$('prev').onclick = () => showPage(current - 1);
$('next').onclick = () => showPage(current + 1);
document.addEventListener('keydown', event => {
  if (event.altKey || event.metaKey || event.ctrlKey || event.target.matches('input,select') || document.querySelector('dialog[open]')) return;
  if (event.key === 'ArrowLeft') showPage(current - 1);
  if (event.key === 'ArrowRight') showPage(current + 1);
});

$('open-slide').onclick = $('expand').onclick = () => {
  if (!report) return;
  $('reader').showModal();
  $('document').contentWindow.location.replace($('standalone').href + '#p' + (current + 1));
};
$('document').onload = () => {
  // Keep source documents out of the embedded viewer.
  for (const link of $('document').contentDocument?.links || []) link.target = '_blank';
};
$('reader').onclose = () => $('document').contentWindow.location.replace('about:blank');
document.querySelectorAll('[data-guide]').forEach(button => button.onclick = () => $('guide').showModal());
document.querySelectorAll('[data-close]').forEach(button => button.onclick = () => button.closest('dialog').close());

// Each chart uses its own range. Avoid drawing across missing quarters.
function sparkline(values, color, ticker) {
  if (!values.every(Number.isFinite)) return '';
  const low = Math.min(...values);
  const span = Math.max(...values) - low || 1;
  const points = values.map((v, i) => (2 + 105 * i / (values.length - 1)).toFixed(1) + ',' +
    (45 - 39 * (v - low) / span).toFixed(1));
  const id = 'area-' + ticker;
  return `<svg viewBox="0 0 112 56" class="spark" aria-hidden="true">
    <defs><linearGradient id="${id}" x1="0" y1="0" x2="0" y2="1">
      <stop stop-color="${color}" stop-opacity=".23"/>
      <stop offset="1" stop-color="${color}" stop-opacity=".01"/>
    </linearGradient></defs>
    <path d="M${points.join(' L')} V55 H2 Z" fill="url(#${id})" stroke="none"/>
    <polyline points="${points.join(' ')}" stroke="${color}" stroke-width="2.1"/>
    <circle cx="107" cy="${points.at(-1).split(',')[1]}" r="3.3" fill="${color}" stroke="white" stroke-width="1"/>
  </svg>`;
}

function createCard(c, r) {
  const amount = (r.revenue / 1e8).toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
  const yoy = r.revenue_yoy;
  const growth = yoy == null ? '—' : (yoy > 0 ? '+' : '') + yoy.toFixed(1) + '%';
  const card = document.createElement('button');
  card.className = 'card';
  card.dataset.url = r.url;
  if (r.url === report?.url) card.setAttribute('aria-current', 'true');
  card.innerHTML = `
    <span class="card-head">
      <img alt="" src="icons/${c.ticker}.svg">
      <span><b>${c.name}</b><small>${c.ticker}</small></span>
      <span class="card-period">${periodLabel(r.period)}</span>
    </span>
    <span class="metrics">
      <span><small>营收 · 亿美元</small><b>${amount}</b>
        <span class="change${yoy < 0 ? ' negative' : ''}">同比 ${growth}</span>
      </span>
      ${sparkline(r.revenue_history, c.primary, c.ticker)}
    </span>`;
  card.onclick = () => {
    selectCompany(c, r.period);
    $('company').focus({preventScroll: true});
    window.scrollTo({top: 0, behavior: matchMedia('(prefers-reduced-motion: reduce)').matches ? 'instant' : 'smooth'});
  };
  return card;
}

function filterLibrary() {
  const term = $('query').value.trim().toLowerCase();
  const period = $('filter').value;
  $('filter-name').textContent = $('filter').selectedOptions[0].text;
  const cards = [];
  let total = 0;
  for (const c of companies) {
    const keywords = [c.name, c.ticker, c.english_name, c.ticker === 'GOOGL' ? 'Google' : ''];
    if (!keywords.some(word => word.toLowerCase().includes(term))) continue;
    const matches = c.reports.filter(r => !period || r.period === period);
    if (!matches.length) continue;
    total += matches.length;
    cards.push(createCard(c, matches[0]));
  }
  $('cards').replaceChildren(...cards);
  $('count').textContent = cards.length + ' 家公司 · ' + total + ' 份报告';
  $('empty').hidden = cards.length !== 0;
}

async function init() {
  const params = new URLSearchParams(location.search);
  const ticker = params.get('ticker');
  const period = params.get('period');
  const live = params.get('live') === '1' && /^[A-Z0-9.-]{1,16}$/.test(ticker || '') &&
    /^(19\d{2}|20\d{2})Q[1-4]$/.test(period || '') && Number(period.slice(0, 4)) >= 1990 &&
    period <= thisYear + 'Q' + thisQuarter;
  if (live) {
    chooseInput(ticker);
    setPeriod(period);
    $('loading').textContent = '正在获取指定报告…';
    form.requestSubmit();
  }
  const response = await fetch('manifest.json');
  if (!response.ok) throw Error(response.statusText);
  companies = (await response.json()).companies;
  const periods = new Set(companies.flatMap(c => c.reports.map(r => r.period)));
  for (const p of [...periods].sort().reverse()) $('filter').add(new Option(periodLabel(p), p));
  if (!report) {
    const match = companies.find(c => c.ticker === ticker && c.reports.some(r => r.period === period));
    if (match && !live && !task && !input.value) selectCompany(match, period);
    else {
      const first = companies[0];
      display({...first.reports[0], ticker: first.ticker, name: first.name}, true);
    }
  }
  $('filter').onchange = $('query').oninput = filterLibrary;
  $('reset').onclick = () => {
    $('query').value = $('filter').value = '';
    filterLibrary();
    $('query').focus();
  };
  filterLibrary();
}

init().catch(error => {
  console.error(error);
  $('error').hidden = false;
  if (!report) $('loading').textContent = '未能加载示例，仍可输入代码生成报告。';
});
