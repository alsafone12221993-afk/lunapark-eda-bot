(function () {
  "use strict";
  const root = document.getElementById("admin-app");
  const tg = window.Telegram && window.Telegram.WebApp;
  const state = { loading: true, error: "", data: null, period: 7, busy: false };

  function esc(value) {
    return String(value == null ? "" : value).replace(/[&<>"']/g, function (ch) {
      return ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[ch];
    });
  }

  async function api(action, extra) {
    if (!tg || !tg.initData) throw new Error("Открой админ-панель через Telegram.");
    const response = await fetch("/api/adminapp/dashboard", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      credentials: "same-origin",
      cache: "no-store",
      body: JSON.stringify(Object.assign({ init_data: tg.initData, action: action || "dashboard" }, extra || {}))
    });
    let payload = {};
    try { payload = await response.json(); } catch (_) {}
    if (!response.ok || !payload.ok) {
      const error = new Error(payload.message || "Не удалось получить данные.");
      error.code = payload.error || "request_failed";
      throw error;
    }
    return payload;
  }

  function renderError() {
    root.innerHTML = '<div class="top"><div class="brand"><div class="logo">Л</div><div><b>Лунапарк</b><span>Админ-панель</span></div></div></div>' +
      '<section class="error"><div class="error-icon">!</div><h2>Нет доступа</h2><p>' + esc(state.error || "Не удалось открыть панель.") + '</p>' +
      '<button class="primary" data-action="reload">Повторить</button></section>';
  }

  function circuitMarkup(items) {
    if (!items || !items.length) return '<div class="empty">Circuit Breaker не зафиксировал открытых пауз.</div>';
    return items.map(function (item) {
      const open = Number(item.remaining_sec || 0) > 0;
      return '<article class="circuit ' + (open ? "warn" : "ok") + '">' +
        '<div class="circuit-head"><b>' + esc(item.group) + '</b><span>' + (open ? "Пауза · " + esc(item.remaining_sec) + " сек." : "Работает") + '</span></div>' +
        '<div class="muted">Ошибок подряд: ' + esc(item.failures) + '</div>' +
        (item.last_reason ? '<p class="reason">' + esc(item.last_reason) + '</p>' : '') +
        '</article>';
    }).join("");
  }

  function metricCards(data) {
    return '<div class="metrics">' +
      '<article class="metric"><span>Пользователи бота</span><strong>' + esc(data.users_total) + '</strong></article>' +
      '<article class="metric"><span>Заявки на подключение</span><strong>' + esc(data.applications_total) + '</strong></article>' +
      '<article class="metric"><span>Период сводки</span><strong>' + esc(data.period_days) + ' дн.</strong></article>' +
      '</div>';
  }

  function render() {
    if (!state.data) { renderError(); return; }
    const d = state.data;
    root.innerHTML =
      '<header class="top"><div class="brand"><div class="logo">Л</div><div><b>Лунапарк</b><span>Панель управления</span></div></div>' +
      '<button class="icon-button" data-action="reload" aria-label="Обновить">↻</button></header>' +
      '<section class="hero"><div class="eyebrow">ADMIN CONTROL CENTER</div><h1>Добро пожаловать</h1>' +
      '<p>Оперативная сводка, состояние Fleet API и синхронизации бота.</p>' +
      '<div class="hero-foot"><span class="live-dot"></span> Доступ подтверждён · ' + (d.admin && d.admin.superadmin ? "Суперадминистратор" : "Администратор") + '</div></section>' +
      metricCards(d) +
      '<section class="section"><div class="section-title"><div><span class="eyebrow">OVERVIEW</span><h2>Сводка парка</h2></div>' +
      '<label class="period">Период<select id="period-select">' +
      [7,14,30,60,90,180,365].map(function (n) { return '<option value="' + n + '"' + (Number(d.period_days) === n ? ' selected' : '') + '>' + n + ' дней</option>'; }).join("") +
      '</select></label></div><pre class="report">' + esc(d.summary_text) + '</pre></section>' +
      '<section class="section"><div class="section-title"><div><span class="eyebrow">RELIABILITY</span><h2>Fleet API и синхронизация</h2></div></div>' +
      '<div class="circuits">' + circuitMarkup(d.fleet_circuits) + '</div><pre class="report">' + esc(d.fleet_text) + '</pre></section>' +
      '<section class="section"><div class="section-title"><div><span class="eyebrow">REQUEST METRICS</span><h2>Запросы Fleet API</h2></div></div>' +
      '<div class="metric-table">' + (Object.keys(d.fleet_metrics || {}).sort().map(function (key) {
        const m = d.fleet_metrics[key] || {};
        return '<div class="metric-row"><b>' + esc(key) + '</b><span>Запросы ' + esc(m.requests || 0) + '</span><span>Таймауты ' + esc(m.timeouts || 0) + '</span><span>429 ' + esc(m.http_429 || 0) + '</span><span>5xx ' + esc(m.http_5xx || 0) + '</span></div>';
      }).join("") || '<div class="empty">Метрики пока не накоплены.</div>') + '</div></section>' +
      '<footer>Обновлено: ' + esc(new Date(d.updated_at).toLocaleString("ru-RU")) + '<br>Технические ошибки доступны только администраторам.</footer>';
  }

  async function load(action, extra) {
    state.busy = true;
    try {
      state.data = await api(action || "dashboard", extra);
      state.period = state.data.period_days;
      state.error = "";
      render();
    } catch (error) {
      state.error = error.message || "Ошибка загрузки.";
      if (!state.data) renderError();
      else {
        const note = document.getElementById("admin-error");
        if (note) note.textContent = state.error;
      }
    } finally { state.busy = false; }
  }

  root.addEventListener("click", function (event) {
    const button = event.target.closest("[data-action]");
    if (!button || state.busy) return;
    if (button.dataset.action === "reload") load("dashboard");
  });
  root.addEventListener("change", function (event) {
    if (event.target && event.target.id === "period-select" && !state.busy) {
      load("set_period", { period_days: Number(event.target.value) });
    }
  });

  if (tg) {
    tg.ready();
    tg.expand();
    if (tg.setHeaderColor) tg.setHeaderColor("#090b10");
    if (tg.setBackgroundColor) tg.setBackgroundColor("#090b10");
  }
  load("dashboard");
})();
