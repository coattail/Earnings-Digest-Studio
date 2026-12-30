"use strict";

const $ = (selector) => document.querySelector(selector);
const el = (tag, text) => {
  const child = document.createElement(tag);
  if (text) child.textContent = text;
  return child;
};

async function request(url, options = {}) {
  const timeout = AbortSignal.timeout?.(120000);
  const response = await fetch(url, { cache: "no-store", signal: timeout, ...options });
  const data = await response.json().catch(() => null);
  if (!response.ok || !data) {
    const detail = data?.detail;
    const diagnostic = detail?.diagnostics?.[0];
    const message = typeof detail === "string" ? detail : diagnostic?.message || detail?.message;
    const error = new Error(message || "请求未完成，请检查服务后重试。");
    error.status = response.status;
    throw error;
  }
  return data;
}

function errorText(error) {
  if (error.name === "TimeoutError") return "连接超时，请刷新生成记录以确认任务状态。";
  return error instanceof TypeError ? "无法连接本地服务，请检查连接后重试。" : error.message;
}

// Also used by the classic report preview.
const exportButton = $("[data-export-button]");
exportButton?.addEventListener("click", async () => {
  exportButton.disabled = true;
  $("#export-status").textContent = "正在导出 PDF…";
  try {
    const payload = await request("/reports/" + encodeURIComponent(exportButton.dataset.reportId) + "/export.pdf", { method: "POST" });
    $("#export-status").textContent = "PDF 已生成。";
    location.href = payload.download_url;
  } catch (error) {
    $("#export-status").textContent = errorText(error);
  } finally {
    exportButton.disabled = false;
  }
});

function bootStudio() {
  const form = $("#report-form");
  const company = $("#company");
  const mode = $("#mode");
  const year = $("#year");
  const quarter = $("#calendar-quarter");
  const csv = $("#csv-file");
  const history = $("#history-window");
  const refresh = $("#force-refresh");
  const transcript = $("#transcript-file");
  const settings = $("#settings-panel");
  const status = $("#form-status");
  const actions = $("#actions");
  const progress = $("#generation-progress");
  const matches = $("#matches");
  const popup = $("#suggestions");
  const example = $("#use-example");
  let selected = null;
  const brandColor = $("#brand-color");
  const themeReset = $("#theme-reset");
  const swatches = $("#theme-swatches");
  let themeTimer, themeController, activeTheme;
  let customColor = "";
  let themeKey = "";

  for (const button of document.querySelectorAll("[data-help]")) {
    button.addEventListener("click", () => $("#guide").showModal());
  }
  $("#guide-close").addEventListener("click", () => $("#guide").close());

  function setStatus(message = "", isError = false) {
    status.textContent = message;
    status.classList.toggle("error", isError);
    actions.replaceChildren();
  }

  function showProgress(message, value) {
    progress.hidden = false;
    const percent = Math.max(0, Math.min(100, Math.round(Number(value) || 0)));
    $("#generation-progress-fill").value = percent;
    $("#generation-progress-message").textContent = message || "正在生成报告…";
    $("#generation-progress-percent").textContent = percent + "%";
  }

  const now = new Date();
  for (let y = now.getFullYear(); y >= 1900; y--) year.add(new Option(y, y));
  function setQuarter(key) {
    if (!/^\d{4}Q[1-4]$/.test(key)) return;
    const y = key.slice(0, 4);
    if (![...year.options].some((option) => option.value === y)) year.add(new Option(y, y));
    year.value = y;
    form.elements.q.value = key.slice(4);
    quarter.value = key;
  }
  // Most issuers release results after quarter end. Start one quarter back
  // until the current reporting season is well under way.
  const reference = new Date(now.getFullYear(), now.getMonth(), now.getDate() - 45);
  const lastQuarter = new Date(reference.getFullYear(), 3 * Math.floor(reference.getMonth() / 3), 0);
  setQuarter(lastQuarter.getFullYear() + "Q" + (lastQuarter.getMonth() + 1) / 3);

  let quarterRequest = 0;
  async function legacyPeriods() {
    const seq = ++quarterRequest;
    const note = $("#legacy-quarters");
    note.hidden = mode.value !== "legacy" || !selected;
    if (note.hidden) return;
    note.textContent = "正在确认可用季度…";
    try {
      const data = await request("/companies/" + encodeURIComponent(selected.id) + "/quarters?history_window=" + history.value);
      if (seq !== quarterRequest) return;
      const periods = data.supported_quarters || [];
      note.textContent = periods.includes(quarter.value) ? "该季度可生成经典版报告。" :
        periods.length ? "当前季度无经典版数据，可选择 " + periods.slice(-5).join("、") + "。" :
          "该公司暂无经典版数据，请切换到公开财报。";
    } catch {
      if (seq === quarterRequest) note.textContent = "未能确认可用季度，可尝试切换到公开财报。";
    }
  }

  function companyQuery() {
    return (mode.value === "csv" ? selected?.name : selected?.ticker) || company.value.trim();
  }

  function paintTheme(message = "自动匹配公司") {
    const color = customColor || activeTheme?.primary;
    brandColor.value = color || "#006d60";
    brandColor.disabled = !themeKey;
    themeReset.hidden = !customColor;
    $("#color-chip").style.backgroundColor = brandColor.value;
    swatches.hidden = !color || mode.value === "legacy";
    swatches.style.setProperty("--primary", brandColor.value);
    swatches.style.setProperty("--secondary", customColor || activeTheme?.secondary || brandColor.value);
    $("#theme-status").textContent = customColor ? customColor.toUpperCase() :
      activeTheme ? (activeTheme.matched ? "公司配色" : "自动衍生配色") : message;
  }

  function syncTheme() {
    const classic = mode.value === "legacy";
    $("#theme-field").hidden = classic;
    const query = classic ? "" : companyQuery();
    const key = query ? mode.value + "/" + query : "";
    if (key === themeKey) return;
    themeKey = key;
    clearTimeout(themeTimer);
    themeController?.abort();
    activeTheme = null;
    customColor = "";
    paintTheme(query ? "匹配中…" : "自动匹配公司");
    if (!query) return;
    themeTimer = setTimeout(async () => {
      themeController = new AbortController();
      const { signal } = themeController;
      try {
        const data = await request("/api/deck-theme?company=" + encodeURIComponent(query), { signal });
        if (signal.aborted) return;
        if ([data.primary, data.secondary].every(c => /^#[0-9A-F]{6}$/i.test(c))) activeTheme = data;
        paintTheme();
      } catch {
        if (!signal.aborted) paintTheme("生成时匹配");
      }
    }, selected ? 0 : 240);
  }

  brandColor.addEventListener("input", () => {
    customColor = brandColor.value;
    paintTheme();
  });
  themeReset.addEventListener("click", () => {
    customColor = "";
    paintTheme();
    setStatus();
  });

  function syncSettings() {
    const local = mode.value === "csv";
    $("#csv-fields").hidden = !local;
    $("#refresh-field").hidden = local;
    $("#legacy-fields").hidden = mode.value !== "legacy";
    $("#import-csv").hidden = local;
    $("#examples").hidden = local;
    company.placeholder = local ? "输入要显示在报告上的公司名称" : "搜索美股、港股或 A 股公司";
    const source = { public: "公开财报", csv: "CSV", legacy: "经典版" }[mode.value];
    $("#settings-summary").textContent = source + " · " + history.value + " 个季度" + (!local && refresh.checked ? " · 刷新" : "");
    syncTheme();
    legacyPeriods();
  }
  syncSettings();

  form.addEventListener("change", (event) => {
    if (event.target.name === "q" || event.target === year) {
      quarter.value = year.value + form.elements.q.value;
      legacyPeriods();
    }
    if ([mode, history, refresh].includes(event.target)) syncSettings();
    if (event.target !== company) setStatus();
  });
  $("#import-csv").addEventListener("click", () => {
    mode.value = "csv";
    settings.open = true;
    setStatus();
    syncSettings();
    csv.focus();
  });

  let searchTimer, searchController;
  let active = -1;
  let suggestions = [];
  function closeSearch() {
    clearTimeout(searchTimer);
    searchController?.abort();
    popup.hidden = true;
    active = -1;
    company.setAttribute("aria-expanded", "false");
    company.removeAttribute("aria-activedescendant");
  }

  function chooseCompany(value, item = null) {
    closeSearch();
    selected = item;
    company.value = value;
    $("#clear").hidden = !value;
    syncTheme();
    showCompanyExample();
    setStatus();
    legacyPeriods();
  }

  function selectCompany(item) {
    const label = item.name && item.name !== item.ticker ? item.name + " · " + item.ticker : item.ticker;
    chooseCompany(label, item);
  }

  function displayCompanies(items, message) {
    suggestions = items;
    matches.replaceChildren();
    items.forEach((item, index) => {
      const option = el("div");
      option.setAttribute("role", "option");
      option.id = "match-" + index;
      option.setAttribute("aria-selected", "false");
      option.append(el("strong", item.ticker), el("span", item.name || item.english_name), el("small", item.market));
      option.addEventListener("mousedown", (e) => e.preventDefault());
      option.addEventListener("click", () => selectCompany(item));
      matches.append(option);
    });
    const note = $("#search-note");
    note.hidden = !message;
    note.textContent = message || "";
    popup.hidden = false;
    company.setAttribute("aria-expanded", "true");
  }

  function scheduleSearch() {
    closeSearch();
    const query = company.value.trim();
    if (!query || selected || mode.value === "csv") return;
    searchTimer = setTimeout(async () => {
      searchController = new AbortController();
      const { signal } = searchController;
      try {
        const result = await request("/api/companies?q=" + encodeURIComponent(query), { signal });
        if (signal.aborted) return;
        const items = result.companies || [];
        displayCompanies(items, result.message || (items.length ? "" : "未找到匹配项，可改用完整名称、代码或导入 CSV。"));
      } catch {
        if (!signal.aborted) displayCompanies([], "暂时无法获取候选，请直接输入完整公司名或代码。");
      }
    }, 200);
  }

  company.addEventListener("input", (event) => {
    selected = null;
    setStatus();
    syncTheme();
    showCompanyExample();
    $("#clear").hidden = !company.value;
    legacyPeriods();
    if (!event.isComposing) scheduleSearch();
  });
  company.addEventListener("compositionend", scheduleSearch);
  company.addEventListener("focus", scheduleSearch);
  company.addEventListener("blur", closeSearch);
  company.addEventListener("keydown", (event) => {
    if (event.isComposing) return;
    if (event.key === "Escape") closeSearch();
    if (popup.hidden || !suggestions.length) return;
    if (event.key === "Enter" && active >= 0) {
      event.preventDefault();
      selectCompany(suggestions[active]);
    }
    if (!["ArrowDown", "ArrowUp"].includes(event.key)) return;
    event.preventDefault();
    const length = suggestions.length;
    active = event.key === "ArrowDown" ? (active + 1) % length : active <= 0 ? length - 1 : active - 1;
    [...matches.children].forEach((node, index) => node.setAttribute("aria-selected", String(index === active)));
    company.setAttribute("aria-activedescendant", matches.children[active].id);
    matches.children[active].scrollIntoView({ block: "nearest" });
  });
  $("#clear").addEventListener("click", () => {
    chooseCompany("");
    company.focus();
  });
  for (const button of document.querySelectorAll("[data-ticker]")) {
    button.addEventListener("click", () => chooseCompany(button.dataset.ticker));
  }

  let sampleIndex = 0;
  const samples = document.querySelectorAll(".sheets > svg");
  function flip(step) {
    sampleIndex = (sampleIndex + step + samples.length) % samples.length;
    samples.forEach((slide, index) => slide.toggleAttribute("hidden", index !== sampleIndex));
    $("#sample-index").textContent = (sampleIndex + 1) + " / " + samples.length;
  }
  function showCompanyExample() {
    const query = (selected?.ticker || company.value.trim()).toUpperCase();
    const index = [...samples].findIndex(({ dataset }) => query === dataset.name || query === dataset.code);
    if (index >= 0) flip(index - sampleIndex);
  }
  $("#prev").addEventListener("click", () => flip(-1));
  $("#next").addEventListener("click", () => flip(1));
  example.addEventListener("click", () => {
    mode.value = "public";
    refresh.checked = false;
    setQuarter("2025Q4");
    chooseCompany(samples[sampleIndex].dataset.code);
    syncSettings();
    $("#generate-button").focus();
  });

  function addLinks(container, job) {
    for (const [url, text] of [[job.preview_url, "预览报告"], [job.pdf_download_url, "下载 PDF"]]) {
      if (!url) continue;
      const link = el("a", text);
      link.href = url;
      if (link.origin !== location.origin) continue;
      if (url === job.preview_url) {
        link.target = "_blank";
        link.rel = "noopener";
      } else link.download = "";
      container.append(link);
    }
  }

  function renderRecord(job) {
    const row = el("div");
    row.className = "record";
    const time = new Date(job.created_at);
    const stamp = el("time", Number.isNaN(time.valueOf()) ? "" : time.toLocaleString("zh-CN", {
      year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hour12: false,
    }));
    const links = el("div");
    links.className = "actions";
    const icon = $(".empty-icon").content.cloneNode(true);
    row.append(icon, el("strong", job.company), el("span", job.quarter), stamp, links);
    if (job.status === "completed") addLinks(links, job);
    else {
      const button = el("button", job.status === "failed" ? "查看原因" : "查看进度");
      button.addEventListener("click", () => {
        if ($("#inputs").disabled) return;
        form.scrollIntoView({ block: "center" });
        if (job.status === "failed") setStatus(job.error || job.message || "生成失败，请更换公司或季度。", true);
        else run(() => job);
      });
      links.append(button);
    }
    return row;
  }

  let pageSize = 5;
  let fetchSequence = 0;
  let recentJobs = [];
  const records = $("#records");
  const more = $("#more");
  function drawRecords() {
    more.hidden = recentJobs.length <= pageSize;
    records.replaceChildren(...recentJobs.slice(0, pageSize).map(renderRecord));
    if (!recentJobs.length) {
      const empty = el("div");
      empty.className = "empty";
      empty.append($(".empty-icon").content.cloneNode(true), el("span", "还没有报告。生成后可在这里预览和下载。"));
      records.append(empty);
    }
  }

  const legacyKey = "studio.classic.reports";
  function legacyReports() {
    try {
      const records = JSON.parse(localStorage.getItem(legacyKey));
      return Array.isArray(records) ? records : [];
    } catch {
      return [];
    }
  }
  function saveClassic(job) {
    const previous = legacyReports();
    const { job_id, status, preview_url, pdf_download_url, error } = job;
    const entry = {
      job_id, status, preview_url, pdf_download_url, error,
      company: job.company_name || job.ticker || job.company,
      quarter: job.calendar_quarter || job.quarter,
      created_at: previous.find((item) => item.job_id === job_id)?.created_at || new Date().toISOString(),
    };
    const other = previous.filter((item) => item.job_id !== job_id);
    try {
      localStorage.setItem(legacyKey, JSON.stringify([entry, ...other].slice(0, 20)));
    } catch {
      // The preview and download still work with local storage disabled.
    }
  }
  async function loadRecords() {
    const seq = ++fetchSequence;
    $("#refresh").disabled = true;
    try {
      const data = await request("/api/decks");
      if (seq !== fetchSequence) return;
      recentJobs = [...data.items, ...legacyReports()].sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at));
      drawRecords();
    } catch {
      if (seq === fetchSequence && !recentJobs.length) {
        records.replaceChildren(el("p", "生成记录暂时不可用，请稍后刷新。"));
      }
    } finally {
      if (seq === fetchSequence) $("#refresh").disabled = false;
    }
  }
  $("#refresh").addEventListener("click", loadRecords);
  more.addEventListener("click", () => {
    pageSize += 5;
    drawRecords();
  });

  async function startJob(name) {
    const body = new FormData();
    if (mode.value === "legacy") {
      let uploadId = null;
      if (transcript.files.length) {
        body.set("file", transcript.files[0]);
        uploadId = (await request("/uploads", { method: "POST", body })).upload_id;
      }
      return request("/skill/report-jobs", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          company: name, quarter: quarter.value, history_window: Number(history.value),
          force_refresh: refresh.checked, manual_transcript_upload_id: uploadId,
        }),
      });
    }
    body.set("company", name);
    body.set("quarter", quarter.value);
    body.set("history_window", history.value);
    body.set("force_refresh", String(mode.value !== "csv" && refresh.checked));
    if (mode.value === "csv") body.set("file", csv.files[0]);
    if (customColor) body.set("brand_color", customColor);
    return request("/api/decks", { method: "POST", body });
  }

  async function poll(job) {
    const classic = Boolean(job.job_id);
    if (classic) saveClassic(job);
    const path = classic ? "/skill/report-jobs/" + encodeURIComponent(job.job_id) : "/api/decks/" + encodeURIComponent(job.id);
    const start = Date.now();
    let retries = 0;
    while (["queued", "running", "pending", "processing"].includes(job.status)) {
      showProgress(job.message, classic ? job.progress * 100 : job.progress);
      if (Date.now() - start > 12 * 60 * 1000) throw new Error("任务仍在后台运行，请稍后刷新生成记录。");
      await new Promise((resolve) => setTimeout(resolve, 950));
      try {
        job = await request(path);
        retries = 0;
      } catch (error) {
        if (error.status === 404) {
          const message = "生成记录已失效，请重新生成。";
          if (classic) saveClassic({ ...job, status: "failed", error: message });
          throw new Error(message);
        }
        if (++retries >= 3) throw error;
        showProgress("连接暂时中断，正在重试…", $("#generation-progress-fill").value);
      }
    }
    if (classic) {
      job.company = job.company_name || job.ticker;
      job.quarter = job.calendar_quarter;
      saveClassic(job);
    }
    if (job.status !== "completed") throw new Error(job.error || job.message || "报告生成失败，请调整选择后重试。");
    return job;
  }

  async function run(create) {
    closeSearch();
    setStatus();
    $("#inputs").disabled = example.disabled = true;
    $("#generate-button span").textContent = "正在生成…";
    showProgress("正在提交任务…", 0);
    try {
      const job = await poll(await create());
      const title = [job.company, job.quarter].filter(Boolean).join(" · ");
      setStatus(title + (job.pdf_error ? " · PDF 导出失败，仍可预览报告。" : " · 报告已生成。"), Boolean(job.pdf_error));
      addLinks(actions, job);
    } catch (error) {
      setStatus(errorText(error), true);
    } finally {
      progress.hidden = true;
      $("#inputs").disabled = example.disabled = false;
      $("#generate-button span").textContent = "生成 PDF 报告";
      loadRecords();
    }
  }

  form.addEventListener("submit", (event) => {
    event.preventDefault();
    if ($("#inputs").disabled) return;
    if (!company.value.trim()) {
      setStatus("请填写公司名称或股票代码。", true);
      company.focus();
      return;
    }
    if (mode.value === "csv" && !csv.files.length) {
      setStatus("请选择包含目标季度的 CSV 文件。", true);
      settings.open = true;
      csv.focus();
      return;
    }
    const name = companyQuery();
    run(async () => {
      const job = await startJob(name);
      if (customColor) {
        customColor = "";
        paintTheme();
      }
      return job;
    });
  });
  loadRecords();
}

if ($("#report-form")) bootStudio();
