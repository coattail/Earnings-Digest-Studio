'use strict';

const $ = id => document.getElementById(id);
const periodLabel = period => period.replace('Q', ' Q');
const frame = $('frame');
let companies, company, report;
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

function selectPeriod(next) {
  report = next;
  const year = report.period.slice(0, 4);
  $('selected-year').textContent = $('year').value = year;
  for (const input of $('quarters').querySelectorAll('input')) {
    input.checked = year + input.value === report.period;
    input.disabled = !company.reports.some(r => r.period === year + input.value);
  }
  $('pdf').href = $('reader-pdf').href = report.url.replace(/\.html$/, '.pdf');
  $('html').href = $('standalone').href = report.url;
  $('reader-title').textContent = company.name + ' · ' + periodLabel(report.period);
  $('prev').disabled = $('next').disabled = true;
  $('page').textContent = '1 / ' + report.pages;
  $('loading').textContent = '正在加载财报…';
  $('loading').hidden = false;
  slides = [];
  current = 0;
  // Replacing the embedded document keeps Back from desynchronizing the selection.
  frame.contentWindow.location.replace(new URL(report.url, location.href).href);

  const url = new URL(location.href);
  if (report === companies[0].reports[0]) {
    url.searchParams.delete('ticker');
    url.searchParams.delete('period');
  } else {
    url.searchParams.set('ticker', company.ticker);
    url.searchParams.set('period', report.period);
  }
  history.replaceState(null, '', url);
  for (const card of $('cards').children) {
    if (card.dataset.url === report.url) card.setAttribute('aria-current', 'true');
    else card.removeAttribute('aria-current');
  }
}

function selectCompany(next, period) {
  company = next;
  $('company').value = $('ticker').textContent = company.ticker;
  $('name').textContent = company.name;
  $('logo').src = 'icons/' + company.ticker + '.svg';
  const years = new Set(company.reports.map(r => r.period.slice(0, 4)));
  $('year').replaceChildren(...Array.from(years, year => new Option(year, year)));
  selectPeriod(company.reports.find(r => r.period === period) || company.reports[0]);
}

$('company').onchange = event => selectCompany(companies.find(c => c.ticker === event.target.value));
$('year').onchange = event => {
  const matching = company.reports.filter(r => r.period.startsWith(event.target.value));
  selectPeriod(matching.find(r => r.period.endsWith(report.period.slice(4))) || matching[0]);
};
for (const value of ['Q1', 'Q2', 'Q3', 'Q4']) {
  const label = document.createElement('label');
  label.innerHTML = '<input type="radio" name="quarter" value="' + value + '"><span>' + value + '</span>';
  $('quarters').append(label);
}
$('quarters').onchange = event => {
  selectPeriod(company.reports.find(r => r.period === $('year').value + event.target.value));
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
  // Keep SEC filings out of the embedded viewer.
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
  if (r.url === report.url) card.setAttribute('aria-current', 'true');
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
  const response = await fetch('manifest.json');
  if (!response.ok) throw Error(response.statusText);
  companies = (await response.json()).companies;
  for (const c of companies) $('company').add(new Option(c.name + '  ' + c.ticker, c.ticker));
  const periods = new Set(companies.flatMap(c => c.reports.map(r => r.period)));
  for (const p of [...periods].sort().reverse()) $('filter').add(new Option(periodLabel(p), p));
  const params = new URLSearchParams(location.search);
  selectCompany(companies.find(c => c.ticker === params.get('ticker')) || companies[0], params.get('period'));
  $('company').disabled = $('year').disabled = false;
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
  $('loading').textContent = '未能加载财报';
  $('name').textContent = '暂无数据';
});
