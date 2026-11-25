const api = window.adsDesk;
const { DatePicker, toApiParams, periodDays } = window.AdsDatePicker;

const els = {
  setup: document.getElementById("setup-screen"),
  app: document.getElementById("app"),
  setupUrl: document.getElementById("setup-url"),
  setupKey: document.getElementById("setup-key"),
  setupAutostart: document.getElementById("setup-autostart"),
  setupSave: document.getElementById("setup-save"),
  setupError: document.getElementById("setup-error"),
  sideNav: document.getElementById("side-nav"),
  navCount: {
    budget: document.getElementById("nav-count-budget"),
    follow: document.getElementById("nav-count-follow"),
    score: document.getElementById("nav-count-score"),
  },
  addForm: document.getElementById("add-form"),
  cidInput: document.getElementById("cid-input"),
  addError: document.getElementById("add-error"),
  accountName: document.getElementById("account-name"),
  accountCid: document.getElementById("account-cid"),
  emptyMain: document.getElementById("empty-main"),
  overview: document.getElementById("overview"),
  overviewKpis: document.getElementById("overview-kpis"),
  overviewStatus: document.getElementById("overview-status"),
  overviewTable: document.getElementById("overview-table"),
  listSearch: document.getElementById("list-search"),
  backOverview: document.getElementById("back-overview"),
  followBtn: document.getElementById("follow-btn"),
  detail: document.getElementById("account-detail"),
  kpiRow: document.getElementById("kpi-row"),
  autoDismiss: document.getElementById("auto-dismiss"),
  dismissStatus: document.getElementById("dismiss-status"),
  tabs: document.getElementById("tabs"),
  tableSearch: document.getElementById("table-search"),
  tableStatus: document.getElementById("table-status"),
  table: document.getElementById("data-table"),
  refreshBtn: document.getElementById("refresh-btn"),
  settingsBtn: document.getElementById("settings-btn"),
  settingsModal: document.getElementById("settings-modal"),
  settingsUrl: document.getElementById("settings-url"),
  settingsKey: document.getElementById("settings-key"),
  settingsAutostart: document.getElementById("settings-autostart"),
  settingsStatus: document.getElementById("settings-status"),
  settingsTest: document.getElementById("settings-test"),
  settingsSyncCid: document.getElementById("settings-sync-cid"),
  settingsCancel: document.getElementById("settings-cancel"),
  settingsSave: document.getElementById("settings-save"),
  renameBtn: document.getElementById("rename-btn"),
  aliasModal: document.getElementById("alias-modal"),
  aliasForm: document.getElementById("alias-form"),
  aliasGoogle: document.getElementById("alias-google"),
  aliasInput: document.getElementById("alias-input"),
  aliasReset: document.getElementById("alias-reset"),
  aliasCancel: document.getElementById("alias-cancel"),
  toast: document.getElementById("toast"),
};

const PAGES = {
  budget: {
    title: "Cảnh báo ngân sách",
    subtitle: "Chỉ số kỳ đã chọn • tài khoản sắp hết ngân sách được đưa lên đầu",
  },
  follow: {
    title: "Dự án theo dõi sát",
    subtitle: "Các tài khoản đã gắn sao ★ • chỉ số kỳ đã chọn, ngân sách và điểm tối ưu",
  },
  score: {
    title: "Điểm tối ưu hóa",
    subtitle: "Điểm Google Ads hiện tại (không phụ thuộc kỳ) • dưới 60% đỏ, 60–80% vàng",
  },
};

const state = {
  settings: null,
  page: "budget",
  view: "list",
  selectedCid: null,
  tab: "campaigns",
  date: null,
  kpis: null,
  rows: [],
  overviewRows: [],
  overviewLoaded: false,
  overviewLoading: false,
  budgetByCid: {},
  scoreRows: [],
  scoreByCid: {},
  scoreLoaded: false,
  scoreLoading: false,
  listFilter: "",
  filter: "",
  sortKey: "cost",
  sortDir: "desc",
  loading: false,
};

function escapeHtml(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function formatCid(cid) {
  const digits = String(cid || "").replace(/\D/g, "");
  if (digits.length !== 10) return cid || "";
  return `${digits.slice(0, 3)}-${digits.slice(3, 6)}-${digits.slice(6)}`;
}

function localAccount(customerId) {
  return (state.settings?.accounts || []).find((row) => row.customerId === customerId);
}

function displayName(row) {
  return localAccount(row?.customerId)?.alias || row?.name || "Chưa có tên";
}

function googleName(row) {
  return row?.name || localAccount(row?.customerId)?.name || "";
}

function isFollowed(customerId) {
  return Boolean(localAccount(customerId)?.follow);
}

function formatMoney(value) {
  const n = Number(value || 0);
  return new Intl.NumberFormat("vi-VN", {
    style: "currency",
    currency: "VND",
    maximumFractionDigits: 0,
  }).format(n);
}

function formatNumber(value, digits = 0) {
  return new Intl.NumberFormat("vi-VN", {
    maximumFractionDigits: digits,
    minimumFractionDigits: digits,
  }).format(Number(value || 0));
}

function formatPct(value) {
  return `${formatNumber((Number(value) || 0) * 100, 2)}%`;
}

function formatDays(value) {
  if (value == null || Number.isNaN(Number(value))) return "—";
  return `${formatNumber(value, 1)} ngày`;
}

const LOW_RUNWAY_DAYS = 4;
const SCORE_DANGER = 60;
const SCORE_WARN = 80;

function isLowDays(value) {
  return value != null && !Number.isNaN(Number(value)) && Number(value) < LOW_RUNWAY_DAYS;
}

function daysTone(value) {
  if (value == null || Number.isNaN(Number(value))) return "";
  if (isLowDays(value)) return "danger";
  return "ok";
}

function isLowRunway(row) {
  return isLowDays(row?.days_remaining);
}

function hasScore(value) {
  return value != null && !Number.isNaN(Number(value));
}

function scoreTone(value) {
  if (!hasScore(value)) return "";
  if (Number(value) < SCORE_DANGER) return "danger";
  if (Number(value) < SCORE_WARN) return "warn";
  return "ok";
}

function formatScore(value) {
  return hasScore(value) ? `${formatNumber(value, 1)}%` : "—";
}

function scoreCell(value) {
  if (!hasScore(value)) return `<span class="muted-cell">Chưa có điểm</span>`;
  const tone = scoreTone(value);
  const width = Math.max(0, Math.min(100, Number(value)));
  return `<div class="score-cell">
    <div class="score-bar"><i class="${tone}" style="width:${width}%"></i></div>
    <span class="badge ${tone}">${formatScore(value)}</span>
  </div>`;
}

function derived(row) {
  const clicks = Number(row.clicks || 0);
  const impressions = Number(row.impressions || 0);
  const cost = Number(row.cost || 0);
  const conversions = Number(row.conversions || 0);
  const cpa = row.cpa == null && conversions > 0 ? cost / conversions : row.cpa;
  return {
    ...row,
    ctr: impressions ? clicks / impressions : 0,
    cpc: clicks ? cost / clicks : 0,
    cpa,
  };
}

function showToast(message, isError = false) {
  els.toast.textContent = message;
  els.toast.classList.remove("hidden");
  els.toast.style.background = isError ? "#991b1b" : "#0f172a";
  clearTimeout(showToast.timer);
  showToast.timer = setTimeout(() => els.toast.classList.add("hidden"), 3200);
}

function setBusy(message) {
  els.tableStatus.textContent = message || "";
}

function matchesListFilter(row) {
  const q = state.listFilter.trim().toLowerCase();
  if (!q) return true;
  const hay = `${displayName(row)} ${row.name} ${row.customerId} ${formatCid(row.customerId)}`.toLowerCase();
  return hay.includes(q);
}

function setNavCount(el, count, tone) {
  if (!count) {
    el.classList.add("hidden");
    return;
  }
  el.textContent = String(count);
  el.className = `nav-count ${tone || ""}`.trim();
}

function renderNav() {
  els.sideNav.querySelectorAll(".nav-item").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.page === state.page);
  });
  setNavCount(els.navCount.budget, state.overviewRows.filter(isLowRunway).length, "danger");
  setNavCount(
    els.navCount.follow,
    (state.settings?.accounts || []).filter((row) => row.follow).length,
    "neutral"
  );
  const scores = state.scoreRows.map((row) => row.score).filter(hasScore);
  const red = scores.filter((v) => v < SCORE_DANGER).length;
  const yellow = scores.filter((v) => v >= SCORE_DANGER && v < SCORE_WARN).length;
  if (red) setNavCount(els.navCount.score, red, "danger");
  else setNavCount(els.navCount.score, yellow, "warn");
}

function renderKpiCards(target, cards) {
  target.innerHTML = cards
    .map(
      ([label, value, tone]) =>
        `<article class="kpi${tone ? ` kpi-${tone}` : ""}"><label>${label}</label><b>${value}</b></article>`
    )
    .join("");
}

function nameCell(row) {
  return `<td class="name-cell">
    <div class="name-wrap">
      <span>${escapeHtml(displayName(row))}${
        localAccount(row.customerId)?.alias && row.name
          ? `<small class="google-name">${escapeHtml(row.name)}</small>`
          : ""
      }</span>
      <button type="button" class="row-edit" title="Đổi tên hiển thị">✎</button>
    </div>
  </td>`;
}

function actionsCell(row, { allowDelete = true } = {}) {
  const followed = isFollowed(row.customerId);
  return `<td class="col-actions">
    <div class="row-actions">
      <button type="button" class="row-star${followed ? " on" : ""}" title="${
        followed ? "Bỏ theo dõi sát" : "Theo dõi sát"
      }">${followed ? "★" : "☆"}</button>
      ${allowDelete ? `<button type="button" class="row-delete" title="Xóa khỏi theo dõi">✕</button>` : ""}
    </div>
  </td>`;
}

function bindRowActions(tbody, rows) {
  tbody.querySelectorAll("tr[data-cid]").forEach((tr) => {
    const row = rows.find((item) => item.customerId === tr.dataset.cid);
    tr.addEventListener("click", () => selectAccount(tr.dataset.cid));
    tr.querySelector(".row-edit")?.addEventListener("click", (ev) => {
      ev.stopPropagation();
      openAliasEditor(row);
    });
    tr.querySelector(".row-star")?.addEventListener("click", async (ev) => {
      ev.stopPropagation();
      await toggleFollow(row);
    });
    tr.querySelector(".row-delete")?.addEventListener("click", async (ev) => {
      ev.stopPropagation();
      await unwatchAccount(tr.dataset.cid, displayName(row));
    });
  });
}

function emptyRow(colspan, text) {
  return `<tr class="empty-row"><td colspan="${colspan}">${escapeHtml(text)}</td></tr>`;
}

/* ---------- Tab 1: cảnh báo ngân sách ---------- */

function sortBudgetRows(rows) {
  return [...rows].sort((a, b) => {
    const aLow = isLowRunway(a);
    const bLow = isLowRunway(b);
    if (aLow !== bLow) return aLow ? -1 : 1;
    if (aLow && bLow) return Number(a.days_remaining) - Number(b.days_remaining);
    return Number(b.cost || 0) - Number(a.cost || 0);
  });
}

function renderBudgetPage() {
  const all = state.overviewRows;
  const low = all.filter(isLowRunway).length;
  renderKpiCards(els.overviewKpis, [
    ["Tài khoản", formatNumber(all.length)],
    [`Còn dưới ${LOW_RUNWAY_DAYS} ngày`, String(low), low ? "danger" : ""],
    ["NS còn lại", formatMoney(all.reduce((sum, row) => sum + Number(row.remaining_budget || 0), 0))],
    ["Chi phí kỳ", formatMoney(all.reduce((sum, row) => sum + Number(row.cost || 0), 0))],
    ["Click", formatNumber(all.reduce((sum, row) => sum + Number(row.clicks || 0), 0))],
    ["Chuyển đổi", formatNumber(all.reduce((sum, row) => sum + Number(row.conversions || 0), 0), 2)],
  ]);

  const rows = sortBudgetRows(all).filter(matchesListFilter);
  const thead = els.overviewTable.querySelector("thead");
  const tbody = els.overviewTable.querySelector("tbody");
  thead.innerHTML = `<tr>
    <th>Tài khoản</th>
    <th>CID</th>
    <th class="num">Ngày còn</th>
    <th class="num">NS còn lại</th>
    <th class="num">NS/ngày</th>
    <th class="num">Chi phí</th>
    <th class="num">Click</th>
    <th class="num">CTR</th>
    <th class="num">Conv</th>
    <th class="num">CPA</th>
    <th class="col-actions"></th>
  </tr>`;
  if (!rows.length) {
    tbody.innerHTML = emptyRow(11, state.overviewLoading ? "Đang tải..." : "Không có tài khoản phù hợp.");
    return;
  }
  tbody.innerHTML = rows
    .map((row) => {
      const d = derived(row);
      return `<tr class="${isLowRunway(row) ? "row-danger" : ""}" data-cid="${escapeHtml(row.customerId)}">
        ${nameCell(row)}
        <td class="cid-cell">${escapeHtml(formatCid(row.customerId))}</td>
        <td class="num"><span class="badge ${daysTone(row.days_remaining)}">${escapeHtml(formatDays(row.days_remaining))}</span></td>
        <td class="num">${row.remaining_budget == null ? "—" : formatMoney(row.remaining_budget)}</td>
        <td class="num">${row.daily_budget == null ? "—" : formatMoney(row.daily_budget)}</td>
        <td class="num">${formatMoney(d.cost)}</td>
        <td class="num">${formatNumber(d.clicks)}</td>
        <td class="num">${formatPct(d.ctr)}</td>
        <td class="num">${formatNumber(d.conversions, 2)}</td>
        <td class="num">${formatMoney(d.cpa || 0)}</td>
        ${actionsCell(row)}
      </tr>`;
    })
    .join("");
  bindRowActions(tbody, rows);
}

/* ---------- Tab 2: dự án theo dõi sát ---------- */

function followRows() {
  const byCid = new Map(state.overviewRows.map((row) => [row.customerId, row]));
  return (state.settings?.accounts || [])
    .filter((acc) => acc.follow)
    .map((acc) => ({
      ...(byCid.get(acc.customerId) || { customerId: acc.customerId, name: acc.name, mccId: acc.mccId }),
      score: state.scoreByCid[acc.customerId]?.score ?? null,
    }));
}

function followPriority(row) {
  if (isLowRunway(row)) return 0;
  if (scoreTone(row.score) === "danger") return 1;
  if (scoreTone(row.score) === "warn") return 2;
  return 3;
}

function renderFollowPage() {
  const all = followRows();
  const lowBudget = all.filter(isLowRunway).length;
  const lowScore = all.filter((row) => scoreTone(row.score) === "danger").length;
  renderKpiCards(els.overviewKpis, [
    ["Dự án theo dõi", formatNumber(all.length)],
    [`NS dưới ${LOW_RUNWAY_DAYS} ngày`, String(lowBudget), lowBudget ? "danger" : ""],
    [`Điểm dưới ${SCORE_DANGER}%`, state.scoreLoaded ? String(lowScore) : "…", lowScore ? "danger" : ""],
    ["Chi phí kỳ", formatMoney(all.reduce((sum, row) => sum + Number(row.cost || 0), 0))],
    ["Click", formatNumber(all.reduce((sum, row) => sum + Number(row.clicks || 0), 0))],
    ["Chuyển đổi", formatNumber(all.reduce((sum, row) => sum + Number(row.conversions || 0), 0), 2)],
  ]);

  const rows = [...all]
    .sort((a, b) => {
      const pa = followPriority(a);
      const pb = followPriority(b);
      if (pa !== pb) return pa - pb;
      if (pa === 0) return Number(a.days_remaining) - Number(b.days_remaining);
      if (pa <= 2) return Number(a.score) - Number(b.score);
      return Number(b.cost || 0) - Number(a.cost || 0);
    })
    .filter(matchesListFilter);

  const thead = els.overviewTable.querySelector("thead");
  const tbody = els.overviewTable.querySelector("tbody");
  thead.innerHTML = `<tr>
    <th>Tài khoản</th>
    <th>CID</th>
    <th class="num">Ngày còn</th>
    <th class="num">NS còn lại</th>
    <th>Điểm tối ưu</th>
    <th class="num">Chi phí</th>
    <th class="num">Click</th>
    <th class="num">CTR</th>
    <th class="num">Conv</th>
    <th class="num">CPA</th>
    <th class="col-actions"></th>
  </tr>`;
  if (!rows.length) {
    tbody.innerHTML = emptyRow(
      11,
      all.length
        ? "Không có dự án phù hợp."
        : "Chưa có dự án nào. Bấm ☆ ở tab Cảnh báo ngân sách hoặc Điểm tối ưu để thêm vào danh sách theo dõi sát."
    );
    return;
  }
  tbody.innerHTML = rows
    .map((row) => {
      const d = derived(row);
      const rowTone = isLowRunway(row) || scoreTone(row.score) === "danger" ? "row-danger" : scoreTone(row.score) === "warn" ? "row-warn" : "";
      return `<tr class="${rowTone}" data-cid="${escapeHtml(row.customerId)}">
        ${nameCell(row)}
        <td class="cid-cell">${escapeHtml(formatCid(row.customerId))}</td>
        <td class="num"><span class="badge ${daysTone(row.days_remaining)}">${escapeHtml(formatDays(row.days_remaining))}</span></td>
        <td class="num">${row.remaining_budget == null ? "—" : formatMoney(row.remaining_budget)}</td>
        <td>${state.scoreLoaded ? scoreCell(row.score) : `<span class="muted-cell">Đang tải...</span>`}</td>
        <td class="num">${formatMoney(d.cost)}</td>
        <td class="num">${formatNumber(d.clicks)}</td>
        <td class="num">${formatPct(d.ctr)}</td>
        <td class="num">${formatNumber(d.conversions, 2)}</td>
        <td class="num">${formatMoney(d.cpa || 0)}</td>
        ${actionsCell(row, { allowDelete: false })}
      </tr>`;
    })
    .join("");
  bindRowActions(tbody, rows);
}

/* ---------- Tab 3: điểm tối ưu hóa ---------- */

function sortScoreRows(rows) {
  return [...rows].sort((a, b) => {
    const aHas = hasScore(a.score);
    const bHas = hasScore(b.score);
    if (aHas !== bHas) return aHas ? -1 : 1;
    if (aHas && bHas && a.score !== b.score) return a.score - b.score;
    return String(displayName(a)).localeCompare(String(displayName(b)), "vi");
  });
}

function lowestCampaign(row) {
  return (row.campaigns || []).filter((c) => hasScore(c.score)).sort((a, b) => a.score - b.score)[0] || null;
}

function renderScorePage() {
  const all = state.scoreRows;
  const scored = all.filter((row) => hasScore(row.score));
  const red = scored.filter((row) => row.score < SCORE_DANGER).length;
  const yellow = scored.filter((row) => row.score >= SCORE_DANGER && row.score < SCORE_WARN).length;
  const green = scored.length - red - yellow;
  const avg = scored.length ? scored.reduce((sum, row) => sum + row.score, 0) / scored.length : null;
  renderKpiCards(els.overviewKpis, [
    ["Tài khoản có điểm", `${formatNumber(scored.length)} / ${formatNumber(all.length)}`],
    [`Dưới ${SCORE_DANGER}%`, String(red), red ? "danger" : ""],
    [`${SCORE_DANGER}–${SCORE_WARN}%`, String(yellow), yellow ? "warn" : ""],
    [`Từ ${SCORE_WARN}%`, String(green), green ? "ok" : ""],
    ["Điểm trung bình", formatScore(avg), scoreTone(avg)],
    ["Chưa có điểm", String(all.length - scored.length)],
  ]);

  const rows = sortScoreRows(all).filter(matchesListFilter);
  const thead = els.overviewTable.querySelector("thead");
  const tbody = els.overviewTable.querySelector("tbody");
  thead.innerHTML = `<tr>
    <th>Tài khoản</th>
    <th>CID</th>
    <th>Điểm tài khoản</th>
    <th>Campaign điểm thấp nhất</th>
    <th class="num" title="Số campaign điểm dưới ${SCORE_DANGER}%">Camp. &lt; ${SCORE_DANGER}%</th>
    <th class="num" title="Số campaign điểm ${SCORE_DANGER}–${SCORE_WARN}%">Camp. ${SCORE_DANGER}–${SCORE_WARN}%</th>
    <th class="num" title="Số campaign đang chạy">Số camp.</th>
    <th class="col-actions"></th>
  </tr>`;
  if (!rows.length) {
    tbody.innerHTML = emptyRow(
      8,
      state.scoreLoading ? "Đang lấy điểm tối ưu từ Google Ads..." : "Không có tài khoản phù hợp."
    );
    return;
  }
  tbody.innerHTML = rows
    .map((row) => {
      const tone = scoreTone(row.score);
      const worst = lowestCampaign(row);
      const camps = row.campaigns || [];
      const campRed = camps.filter((c) => hasScore(c.score) && c.score < SCORE_DANGER).length;
      const campYellow = camps.filter((c) => hasScore(c.score) && c.score >= SCORE_DANGER && c.score < SCORE_WARN).length;
      return `<tr class="${tone === "danger" ? "row-danger" : tone === "warn" ? "row-warn" : ""}" data-cid="${escapeHtml(row.customerId)}">
        ${nameCell(row)}
        <td class="cid-cell">${escapeHtml(formatCid(row.customerId))}</td>
        <td>${row.error ? `<span class="badge danger" title="${escapeHtml(row.error)}">Lỗi tải</span>` : scoreCell(row.score)}</td>
        <td class="camp-cell">${
          worst
            ? `<span class="badge ${scoreTone(worst.score)}">${formatScore(worst.score)}</span> <span title="${escapeHtml(worst.name)}">${escapeHtml(worst.name)}</span>`
            : `<span class="muted-cell">—</span>`
        }</td>
        <td class="num">${campRed ? `<span class="badge danger">${campRed}</span>` : "0"}</td>
        <td class="num">${campYellow ? `<span class="badge warn">${campYellow}</span>` : "0"}</td>
        <td class="num">${formatNumber(camps.length)}</td>
        ${actionsCell(row)}
      </tr>`;
    })
    .join("");
  bindRowActions(tbody, rows);
}

/* ---------- Điều hướng ---------- */

function pageStatusText() {
  if (state.page === "score") {
    if (state.scoreLoading) return "Đang lấy điểm tối ưu từ Google Ads...";
    const red = state.scoreRows.filter((row) => scoreTone(row.score) === "danger").length;
    return `${state.scoreRows.length} tài khoản • ${red} tài khoản dưới ${SCORE_DANGER}% (đưa lên đầu)`;
  }
  if (state.overviewLoading && !state.overviewLoaded) return "Đang tải chỉ số và ngân sách còn lại...";
  if (state.page === "follow") {
    return `${followRows().length} dự án • ưu tiên: sắp hết ngân sách → điểm đỏ → điểm vàng`;
  }
  const low = state.overviewRows.filter(isLowRunway).length;
  return low
    ? `${state.overviewRows.length} tài khoản • ${low} tài khoản còn dưới ${LOW_RUNWAY_DAYS} ngày (đưa lên đầu)`
    : `${state.overviewRows.length} tài khoản`;
}

function renderPage() {
  renderNav();
  if (state.view !== "list") return;
  const noAccounts =
    state.overviewLoaded && !state.overviewRows.length && !(state.settings?.accounts || []).length;
  els.emptyMain.classList.toggle("hidden", !noAccounts);
  els.overview.classList.toggle("hidden", noAccounts);
  if (noAccounts) return;
  if (state.page === "follow") renderFollowPage();
  else if (state.page === "score") renderScorePage();
  else renderBudgetPage();
  els.overviewStatus.textContent = pageStatusText();
}

function showList(page = state.page) {
  const changed = page !== state.page;
  state.page = page;
  state.view = "list";
  state.selectedCid = null;
  els.detail.classList.add("hidden");
  els.backOverview.classList.add("hidden");
  els.renameBtn.classList.add("hidden");
  els.followBtn.classList.add("hidden");
  els.accountName.textContent = PAGES[page].title;
  els.accountCid.textContent = PAGES[page].subtitle;
  if (changed) {
    state.listFilter = "";
    els.listSearch.value = "";
  }
  renderPage();
  if ((page === "score" || page === "follow") && !state.scoreLoaded && !state.scoreLoading) loadScores();
}

async function toggleFollow(row) {
  if (!row?.customerId) return;
  const follow = !isFollowed(row.customerId);
  try {
    state.settings = await api.setAccountFollow({
      customerId: row.customerId,
      follow,
      name: googleName(row),
      mccId: row.mccId || "",
    });
    showToast(follow ? `Đã thêm ${displayName(row)} vào theo dõi sát` : `Đã bỏ theo dõi sát ${displayName(row)}`);
    renderPage();
    if (state.view === "detail") renderFollowButton();
  } catch (err) {
    showToast(err.message || "Không lưu được trạng thái theo dõi.", true);
  }
}

function renderFollowButton() {
  const on = isFollowed(state.selectedCid);
  els.followBtn.textContent = on ? "★ Đang theo dõi sát" : "☆ Theo dõi sát";
  els.followBtn.classList.toggle("on", on);
}

let aliasTarget = null;

function openAliasEditor(row) {
  if (!row?.customerId) return;
  aliasTarget = row;
  const gName = googleName(row);
  els.aliasGoogle.textContent = `${formatCid(row.customerId)} • Tên Google: ${gName || "chưa có"}`;
  els.aliasInput.value = localAccount(row.customerId)?.alias || gName;
  els.aliasModal.classList.remove("hidden");
  els.aliasInput.focus();
  els.aliasInput.select();
}

function closeAliasEditor() {
  aliasTarget = null;
  els.aliasModal.classList.add("hidden");
}

async function saveAlias(alias) {
  const row = aliasTarget;
  if (!row) return;
  const gName = googleName(row);
  const value = alias.trim() === gName ? "" : alias.trim();
  try {
    state.settings = await api.setAccountAlias({
      customerId: row.customerId,
      alias: value,
      name: gName,
      mccId: row.mccId || "",
    });
    closeAliasEditor();
    refreshNames();
    showToast(value ? `Đã đổi tên hiển thị: ${value}` : "Đã dùng lại tên Google");
  } catch (err) {
    showToast(err.message || "Không lưu được tên hiển thị.", true);
  }
}

function refreshNames() {
  renderPage();
  if (state.view === "detail" && state.selectedCid) {
    const acc = currentAccount();
    els.accountName.textContent = displayName(acc || { customerId: state.selectedCid });
  }
}

async function unwatchAccount(customerId, name) {
  const label = name || formatCid(customerId);
  if (!confirm(`Xóa ${label} khỏi danh sách theo dõi trên Railway?`)) return;
  try {
    state.settings = await api.removeAccount(customerId);
    showToast(`Đã xóa ${formatCid(customerId)} trên Railway`);
    state.scoreRows = state.scoreRows.filter((row) => row.customerId !== customerId);
    delete state.scoreByCid[customerId];
    showList();
    await loadOverview();
  } catch (err) {
    showToast(err.message || "Không xóa được tài khoản.", true);
  }
}

let loadSeq = 0;
let overviewSeq = 0;
let scoreSeq = 0;

function isStaleLoad(seq, view, cid = null) {
  return seq !== loadSeq || state.view !== view || (cid != null && state.selectedCid !== cid);
}

async function loadOverview() {
  const seq = ++overviewSeq;
  state.overviewLoading = true;
  if (state.view === "list") els.overviewStatus.textContent = "Đang tải chỉ số và ngân sách còn lại...";
  try {
    const data = await api.fetchOverview(toApiParams(state.date));
    if (seq !== overviewSeq) return;
    state.overviewRows = Array.isArray(data?.rows) ? data.rows : [];
    state.budgetByCid = Object.fromEntries(state.overviewRows.map((row) => [row.customerId, row]));
    state.overviewLoaded = true;
    state.overviewLoading = false;
    renderPage();
    if (!state.scoreLoaded && !state.scoreLoading) loadScores();
  } catch (err) {
    if (seq !== overviewSeq) return;
    state.overviewLoading = false;
    const msg = err.message || "Không tải được dữ liệu ngân sách.";
    if (state.view === "list") els.overviewStatus.textContent = msg;
    showToast(msg, true);
  }
}

async function loadScores() {
  const seq = ++scoreSeq;
  state.scoreLoading = true;
  if (state.view === "list" && state.page !== "budget") renderPage();
  try {
    const data = await api.fetchOptimizationScores();
    if (seq !== scoreSeq) return;
    state.scoreRows = Array.isArray(data?.rows) ? data.rows : [];
    state.scoreByCid = Object.fromEntries(state.scoreRows.map((row) => [row.customerId, row]));
    state.scoreLoaded = true;
  } catch (err) {
    if (seq !== scoreSeq) return;
    showToast(err.message || "Không lấy được điểm tối ưu.", true);
  } finally {
    if (seq === scoreSeq) {
      state.scoreLoading = false;
      renderPage();
      if (state.view === "detail") renderDetailSubtitle();
    }
  }
}

function renderDetailSubtitle() {
  const score = state.scoreByCid[state.selectedCid]?.score;
  els.accountCid.innerHTML = `${escapeHtml(formatCid(state.selectedCid))}${
    hasScore(score) ? ` • Điểm tối ưu <span class="badge ${scoreTone(score)}">${formatScore(score)}</span>` : ""
  }`;
}

function currentAccount() {
  return (state.settings?.accounts || []).find((row) => row.customerId === state.selectedCid);
}

function renderKpis() {
  const row = state.kpis ? derived(state.kpis) : null;
  const cards = [
    ["Chi phí", row ? formatMoney(row.cost) : "—"],
    ["Click", row ? formatNumber(row.clicks) : "—"],
    ["Hiển thị", row ? formatNumber(row.impressions) : "—"],
    ["CTR", row ? formatPct(row.ctr) : "—"],
    ["Chuyển đổi", row ? formatNumber(row.conversions, 2) : "—"],
    ["CPA", row ? formatMoney(row.cpa || 0) : "—"],
  ];
  els.kpiRow.innerHTML = cards
    .map(([label, value]) => `<article class="kpi"><label>${label}</label><b>${value}</b></article>`)
    .join("");
}

const TAB_COLUMNS = {
  campaigns: [
    { key: "campaign_name", label: "Chiến dịch" },
    { key: "clicks", label: "Click", num: true },
    { key: "impressions", label: "Hiện", num: true },
    { key: "ctr", label: "CTR", num: true },
    { key: "cost", label: "Chi phí", num: true },
    { key: "conversions", label: "Conv", num: true },
    { key: "cpa", label: "CPA", num: true },
    { key: "cpc", label: "CPC", num: true },
  ],
  adgroups: [
    { key: "ad_group_name", label: "Nhóm quảng cáo" },
    { key: "campaign_name", label: "Chiến dịch" },
    { key: "clicks", label: "Click", num: true },
    { key: "impressions", label: "Hiện", num: true },
    { key: "ctr", label: "CTR", num: true },
    { key: "cost", label: "Chi phí", num: true },
    { key: "conversions", label: "Conv", num: true },
    { key: "cpa", label: "CPA", num: true },
  ],
  keywords: [
    { key: "keyword_text", label: "Từ khóa" },
    { key: "match_type", label: "Khớp" },
    { key: "ad_group_name", label: "Nhóm QC" },
    { key: "campaign_name", label: "Chiến dịch" },
    { key: "clicks", label: "Click", num: true },
    { key: "impressions", label: "Hiện", num: true },
    { key: "cost", label: "Chi phí", num: true },
    { key: "conversions", label: "Conv", num: true },
    { key: "cpa", label: "CPA", num: true },
  ],
  budget: [
    { key: "campaign_name", label: "Chiến dịch" },
    { key: "daily_budget", label: "NS/ngày", num: true },
    { key: "cost", label: "Chi phí kỳ", num: true },
    { key: "budget_pct", label: "% NS", num: true },
    { key: "clicks", label: "Click", num: true },
    { key: "conversions", label: "Conv", num: true },
    { key: "cpa", label: "CPA", num: true },
    { key: "status", label: "Trạng thái" },
  ],
};

function formatCell(key, row) {
  if (key === "cost" || key === "cpa" || key === "cpc" || key === "daily_budget") return formatMoney(row[key] || 0);
  if (key === "ctr" || key === "budget_pct") return formatPct(row[key] || 0);
  if (key === "clicks" || key === "impressions") return formatNumber(row[key]);
  if (key === "conversions") return formatNumber(row[key], 2);
  if (key === "status") return `<span class="badge">${escapeHtml(row.status || "")}</span>`;
  if (key === "match_type") return escapeHtml(String(row.match_type || "").replace(/_/g, " "));
  return escapeHtml(row[key] || "");
}

function decorateBudget(row) {
  const days = periodDays(state.date);
  const expected = Number(row.daily_budget || 0) * days;
  return {
    ...derived(row),
    budget_pct: expected ? Number(row.cost || 0) / expected : 0,
  };
}

function decorateRow(row) {
  return state.tab === "budget" ? decorateBudget(row) : derived(row);
}

function visibleRows() {
  const q = state.filter.trim().toLowerCase();
  const rows = state.rows.map(decorateRow).filter((row) => {
    if (!q) return true;
    return JSON.stringify(row).toLowerCase().includes(q);
  });
  const key = state.sortKey;
  rows.sort((a, b) => {
    const va = a[key];
    const vb = b[key];
    const na = Number(va);
    const nb = Number(vb);
    let cmp = 0;
    if (!Number.isNaN(na) && !Number.isNaN(nb) && va !== "" && vb !== "") cmp = na - nb;
    else cmp = String(va || "").localeCompare(String(vb || ""), "vi");
    return state.sortDir === "asc" ? cmp : -cmp;
  });
  return rows;
}

function renderTable() {
  const columns = TAB_COLUMNS[state.tab];
  const thead = els.table.querySelector("thead");
  const tbody = els.table.querySelector("tbody");
  thead.innerHTML = `<tr>${columns
    .map(
      (col) =>
        `<th class="${col.num ? "num" : ""}" data-key="${col.key}">${col.label}${
          state.sortKey === col.key ? (state.sortDir === "asc" ? " ↑" : " ↓") : ""
        }</th>`
    )
    .join("")}</tr>`;
  thead.querySelectorAll("th").forEach((th) => {
    th.addEventListener("click", () => {
      const key = th.dataset.key;
      if (state.sortKey === key) state.sortDir = state.sortDir === "asc" ? "desc" : "asc";
      else {
        state.sortKey = key;
        state.sortDir = colIsNum(key) ? "desc" : "asc";
      }
      renderTable();
    });
  });

  const rows = visibleRows();
  if (!rows.length) {
    tbody.innerHTML = `<tr><td colspan="${columns.length}">Không có dữ liệu trong kỳ đã chọn.</td></tr>`;
    return;
  }
  tbody.innerHTML = rows
    .map(
      (row) =>
        `<tr>${columns
          .map((col) => `<td class="${col.num ? "num" : ""}">${formatCell(col.key, row)}</td>`)
          .join("")}</tr>`
    )
    .join("");
}

function colIsNum(key) {
  return ["clicks", "impressions", "ctr", "cost", "conversions", "cpa", "cpc", "daily_budget", "budget_pct"].includes(
    key
  );
}

async function selectAccount(customerId) {
  const fromOverview =
    state.overviewRows.find((row) => row.customerId === customerId) ||
    state.scoreRows.find((row) => row.customerId === customerId);
  if (fromOverview && !(state.settings?.accounts || []).some((row) => row.customerId === customerId)) {
    state.settings = await api.upsertAccount({
      customerId,
      name: fromOverview.name,
      mccId: fromOverview.mccId,
    });
  }
  state.view = "detail";
  state.selectedCid = customerId;
  const acc = currentAccount() || fromOverview;
  els.emptyMain.classList.add("hidden");
  els.overview.classList.add("hidden");
  els.detail.classList.remove("hidden");
  els.backOverview.classList.remove("hidden");
  els.renameBtn.classList.remove("hidden");
  els.followBtn.classList.remove("hidden");
  els.backOverview.textContent = `← ${PAGES[state.page].title}`;
  els.accountName.textContent = acc?.alias || acc?.name || "Đang tải tên tài khoản...";
  renderDetailSubtitle();
  renderFollowButton();
  els.autoDismiss.checked = Boolean(acc?.autoDismissRecommendations);
  els.dismissStatus.textContent = acc?.autoDismissRecommendations
    ? "Đã bật quét hàng ngày lúc 07:00 trên Railway."
    : "";
  renderNav();
  refreshAutoDismissStatus();
  await loadAll();
}

async function refreshAutoDismissStatus() {
  if (!state.selectedCid) return;
  try {
    const data = await api.listRecommendationAutoDismiss(state.selectedCid);
    const row = Array.isArray(data?.rows) ? data.rows[0] : null;
    if (!row) return;
    const enabled = Boolean(row.active);
    els.autoDismiss.checked = enabled;
    if (!enabled) {
      els.dismissStatus.textContent = "Đã tắt quét hàng ngày.";
      return;
    }
    const count = Number(row.last_dismissed_count || 0);
    const when = row.last_run_date || "";
    if (when) {
      els.dismissStatus.textContent = count
        ? `Quét hàng ngày 07:00. Lần gần nhất ${when}: bỏ qua ${count} đề xuất.`
        : `Quét hàng ngày 07:00. Lần gần nhất ${when}: không có đề xuất.`;
    } else {
      els.dismissStatus.textContent = "Đã bật quét hàng ngày lúc 07:00 trên Railway.";
    }
  } catch {
    /* endpoint chưa deploy hoặc lỗi mạng — giữ text local */
  }
}

async function dismissRecommendationsNow() {
  const acc = currentAccount();
  if (!acc?.autoDismissRecommendations || !state.selectedCid) return;
  els.dismissStatus.textContent = "Đang bỏ qua đề xuất lần đầu...";
  try {
    const result = await api.dismissRecommendations(state.selectedCid, { dismissAll: true });
    const count = Number(result?.result?.dismissed_count || 0);
    els.dismissStatus.textContent = count
      ? `Đã bật quét hàng ngày 07:00. Lần này bỏ qua ${count} đề xuất.`
      : "Đã bật quét hàng ngày 07:00. Hiện không có đề xuất.";
  } catch (err) {
    els.dismissStatus.textContent = err.message || "Đã bật quét hàng ngày, nhưng dismiss lần này lỗi.";
  }
}

async function loadAll() {
  if (!state.selectedCid) return;
  const cid = state.selectedCid;
  const seq = ++loadSeq;
  const dateFilter = toApiParams(state.date);
  state.loading = true;
  setBusy("Đang lấy dữ liệu từ Railway...");
  try {
    const [customer, table] = await Promise.all([
      api.fetchMetrics("customer", cid, dateFilter),
      api.fetchMetrics(state.tab, cid, dateFilter),
    ]);
    if (isStaleLoad(seq, "detail", cid)) return;
    const kpi = Array.isArray(customer?.rows) ? customer.rows[0] : null;
    state.kpis = kpi;
    state.rows = Array.isArray(table?.rows) ? table.rows : [];
    if (kpi?.customer_name) {
      const acc = currentAccount();
      if (acc && acc.name !== kpi.customer_name) {
        state.settings = await api.renameAccount(state.selectedCid, kpi.customer_name);
      }
      els.accountName.textContent = currentAccount()?.alias || kpi.customer_name;
    }
    renderKpis();
    renderTable();
    setBusy(`${state.rows.length} dòng • kỳ ${state.date.start === state.date.end ? state.date.start : `${state.date.start} → ${state.date.end}`}`);
  } catch (err) {
    if (isStaleLoad(seq, "detail", cid)) return;
    state.kpis = null;
    state.rows = [];
    renderKpis();
    renderTable();
    setBusy(err.message || "Không lấy được dữ liệu.");
    showToast(err.message || "Không lấy được dữ liệu.", true);
  } finally {
    state.loading = false;
  }
}

function openSettings() {
  els.settingsUrl.value = state.settings.baseUrl || "";
  els.settingsKey.value = state.settings.apiKey || "";
  els.settingsAutostart.checked = state.settings.openAtLogin !== false;
  els.settingsStatus.textContent = "";
  els.settingsModal.classList.remove("hidden");
}

function closeSettings() {
  els.settingsModal.classList.add("hidden");
}

function showApp(settings) {
  state.settings = settings;
  els.setup.classList.add("hidden");
  els.app.classList.remove("hidden");
  showList("budget");
  loadOverview();
}

function showSetup(settings) {
  state.settings = settings;
  els.setup.classList.remove("hidden");
  els.app.classList.add("hidden");
  els.setupUrl.value = settings.baseUrl || "";
  els.setupKey.value = settings.apiKey || "";
  els.setupAutostart.checked = settings.openAtLogin !== false;
}

els.addForm.addEventListener("submit", async (ev) => {
  ev.preventDefault();
  els.addError.textContent = "";
  const cid = els.cidInput.value.trim();
  try {
    els.addError.textContent = "Đang kiểm tra CID trên Railway...";
    state.settings = await api.addAccount(cid);
    els.cidInput.value = "";
    els.addError.textContent = "";
    const added = state.settings.accounts.at(-1);
    showToast(`Đã thêm ${formatCid(added.customerId)}`);
    showList();
    await loadOverview();
    loadScores();
  } catch (err) {
    els.addError.textContent = err.message || "Không thêm được tài khoản.";
  }
});

els.sideNav.addEventListener("click", (ev) => {
  const btn = ev.target.closest("[data-page]");
  if (!btn) return;
  showList(btn.dataset.page);
});
els.listSearch.addEventListener("input", () => {
  state.listFilter = els.listSearch.value;
  renderPage();
});
els.tableSearch.addEventListener("input", () => {
  state.filter = els.tableSearch.value;
  renderTable();
});

els.tabs.addEventListener("click", (ev) => {
  const btn = ev.target.closest("[data-tab]");
  if (!btn) return;
  state.tab = btn.dataset.tab;
  els.tabs.querySelectorAll(".tab").forEach((el) => el.classList.toggle("active", el === btn));
  state.sortKey = "cost";
  state.sortDir = "desc";
  loadAll();
});

els.autoDismiss.addEventListener("change", async () => {
  if (!state.selectedCid) return;
  const enabled = els.autoDismiss.checked;
  try {
    state.settings = await api.setAccountOption(state.selectedCid, {
      autoDismissRecommendations: enabled,
    });
    if (enabled) await dismissRecommendationsNow();
    else els.dismissStatus.textContent = "Đã tắt quét hàng ngày.";
  } catch (err) {
    els.autoDismiss.checked = !enabled;
    showToast(err.message || "Không lưu được tùy chọn đề xuất.", true);
  }
});

els.refreshBtn.addEventListener("click", () => {
  if (state.view === "detail" && state.selectedCid) {
    loadAll();
    return;
  }
  if (state.page !== "score") loadOverview();
  if (state.page !== "budget") loadScores();
});
els.backOverview.addEventListener("click", () => showList());
els.followBtn.addEventListener("click", () => {
  const acc =
    currentAccount() ||
    state.overviewRows.find((row) => row.customerId === state.selectedCid) || { customerId: state.selectedCid };
  toggleFollow(acc);
});
els.renameBtn.addEventListener("click", () => {
  const acc = currentAccount() || state.overviewRows.find((row) => row.customerId === state.selectedCid);
  openAliasEditor(acc || { customerId: state.selectedCid, name: state.kpis?.customer_name || "" });
});
els.aliasForm.addEventListener("submit", (ev) => {
  ev.preventDefault();
  saveAlias(els.aliasInput.value);
});
els.aliasReset.addEventListener("click", () => saveAlias(""));
els.aliasCancel.addEventListener("click", closeAliasEditor);
els.aliasModal.addEventListener("click", (ev) => {
  if (ev.target === els.aliasModal) closeAliasEditor();
});
els.aliasInput.addEventListener("keydown", (ev) => {
  if (ev.key === "Escape") closeAliasEditor();
});
els.settingsBtn.addEventListener("click", openSettings);
els.settingsCancel.addEventListener("click", closeSettings);
els.settingsModal.addEventListener("click", (ev) => {
  if (ev.target === els.settingsModal) closeSettings();
});
els.settingsSave.addEventListener("click", async () => {
  try {
    state.settings = await api.saveSettings({
      baseUrl: els.settingsUrl.value.trim(),
      apiKey: els.settingsKey.value.trim(),
      openAtLogin: els.settingsAutostart.checked,
    });
    els.settingsStatus.className = "form-error ok";
    els.settingsStatus.textContent = "Đã lưu.";
    closeSettings();
    if (state.view === "detail" && state.selectedCid) loadAll();
    else {
      loadOverview();
      loadScores();
    }
  } catch (err) {
    els.settingsStatus.className = "form-error";
    els.settingsStatus.textContent = err.message;
  }
});
els.settingsTest.addEventListener("click", async () => {
  els.settingsStatus.textContent = "Đang kiểm tra...";
  try {
    await api.saveSettings({
      baseUrl: els.settingsUrl.value.trim(),
      apiKey: els.settingsKey.value.trim(),
      openAtLogin: els.settingsAutostart.checked,
    });
    const result = await api.testConnection();
    els.settingsStatus.className = "form-error ok";
    els.settingsStatus.textContent = result?.ok ? "Kết nối Railway thành công." : "Railway phản hồi nhưng chưa sẵn sàng.";
  } catch (err) {
    els.settingsStatus.className = "form-error";
    els.settingsStatus.textContent = err.message;
  }
});

function formatCidSyncResult(result) {
  const parts = (result?.results || []).map((r) => {
    if (r.ok) return `MCC ${r.mcc_id}: ${r.synced} CID, xóa ${r.removed} map cũ`;
    return `MCC ${r.mcc_id}: lỗi — ${r.error || ""}`;
  });
  const pending = result?.pending_mcc_ids || [];
  if (pending.length) parts.push(`Chưa kịp đồng bộ: ${pending.join(", ")} (bấm lại)`);
  return parts.join("; ") || "Không có MCC nào.";
}

els.settingsSyncCid.addEventListener("click", async () => {
  const btn = els.settingsSyncCid;
  const label = btn.textContent;
  btn.disabled = true;
  btn.textContent = "Đang đồng bộ...";
  els.settingsStatus.className = "form-error";
  els.settingsStatus.textContent = "Đang đồng bộ CID-MCC, có thể mất vài phút...";
  try {
    const result = await api.syncCidMcc();
    els.settingsStatus.className = result?.all_ok ? "form-error ok" : "form-error";
    els.settingsStatus.textContent = formatCidSyncResult(result);
  } catch (err) {
    els.settingsStatus.className = "form-error";
    els.settingsStatus.textContent = err.message || "Không đồng bộ được CID-MCC.";
  } finally {
    btn.disabled = false;
    btn.textContent = label;
  }
});

els.setupSave.addEventListener("click", async () => {
  els.setupError.textContent = "";
  try {
    const settings = await api.saveSettings({
      baseUrl: els.setupUrl.value.trim(),
      apiKey: els.setupKey.value.trim(),
      openAtLogin: els.setupAutostart.checked,
    });
    await api.testConnection();
    showApp(settings);
  } catch (err) {
    els.setupError.textContent = err.message || "Không kết nối được Railway.";
  }
});

window.__adsDatePicker = new DatePicker(document.getElementById("date-picker-root"), {
  initial: { preset: "TODAY" },
  onChange(next) {
    state.date = next;
    if (state.view === "detail" && state.selectedCid) loadAll();
    else loadOverview();
  },
});
state.date = window.__adsDatePicker.getValue();

(async function init() {
  const settings = await api.getState();
  if (settings.needsSetup) showSetup(settings);
  else showApp(settings);
})();
