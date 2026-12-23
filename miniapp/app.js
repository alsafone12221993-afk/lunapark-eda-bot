
(function () {
  "use strict";

  const tg = window.Telegram && window.Telegram.WebApp ? window.Telegram.WebApp : null;
  const root = document.getElementById("app");
  const state = {
    data: null,
    view: "home",
    period: "week",
    adjustments: null,
    adjustmentsLoading: false,
    adjustmentsError: null,
    loading: true,
    error: null,
    refreshing: false
  };

  if (tg) {
    tg.ready();
    tg.expand();
    try { tg.setHeaderColor("#0b1628"); } catch (_) {}
    try { tg.setBackgroundColor("#0b1628"); } catch (_) {}
  }

  function escapeHtml(value) {
    return String(value === null || value === undefined ? "" : value)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&#039;");
  }

  function money(value) {
    if (value === null || value === undefined || !Number.isFinite(Number(value))) return "—";
    return new Intl.NumberFormat("ru-RU", { maximumFractionDigits: 0 }).format(Number(value)) + " ₽";
  }

  function number(value, digits) {
    if (value === null || value === undefined || !Number.isFinite(Number(value))) return "—";
    return new Intl.NumberFormat("ru-RU", { maximumFractionDigits: digits === undefined ? 0 : digits }).format(Number(value));
  }

  function initials(name) {
    const parts = String(name || "К").trim().split(/\s+/).filter(Boolean);
    return parts.length > 1 ? (parts[1][0] || parts[0][0]).toUpperCase() : (parts[0][0] || "К").toUpperCase();
  }

  function showState(title, message, buttonText) {
    root.innerHTML =
      '<div class="state-screen"><div class="brand-mark">Л</div><div class="error-state">' +
      '<h2>' + escapeHtml(title) + '</h2><p>' + escapeHtml(message) + '</p>' +
      '<button class="primary-button" data-action="retry">' + escapeHtml(buttonText || "Попробовать снова") + '</button>' +
      '</div></div>';
  }

  async function requestApi(path) {
    if (!tg || !tg.initData) {
      const error = new Error("Приложение нужно открыть из Telegram, через меню бота.");
      error.code = "telegram_required";
      throw error;
    }
    const response = await fetch(path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      credentials: "same-origin",
      cache: "no-store",
      body: JSON.stringify({ init_data: tg.initData })
    });
    let payload = {};
    try { payload = await response.json(); } catch (_) {}
    if (!response.ok || !payload.ok) {
      const error = new Error(payload.message || "Не удалось получить данные.");
      error.code = payload.error || "request_failed";
      error.status = response.status;
      throw error;
    }
    return payload;
  }

  async function loadDashboard() {
    state.loading = true;
    state.error = null;
    render();
    try {
      state.data = await requestApi("/api/miniapp/bootstrap");
      state.error = null;
    } catch (error) {
      state.error = error;
      state.data = null;
    } finally {
      state.loading = false;
      state.refreshing = false;
    }
    if (state.data) render();
    else renderError(state.error);
  }

  async function loadAdjustments() {
    state.view = "adjustments";
    state.adjustmentsLoading = true;
    state.adjustmentsError = null;
    render();
    try {
      const result = await requestApi("/api/miniapp/adjustments");
      state.adjustments = result.items || [];
    } catch (error) {
      state.adjustments = [];
      state.adjustmentsError = error;
    }
    state.adjustmentsLoading = false;
    render();
  }

  function renderError(error) {
    let title = "Не удалось открыть кабинет";
    let message = error && error.message ? error.message : "Попробуй ещё раз.";
    if (error && error.code === "profile_not_linked") {
      title = "Сначала привяжи профиль";
      message = "Вернись в бот Лунапарка, нажми «Уже курьер» и подтверди номер телефона из профиля Яндекс Про. После этого снова открой личный кабинет.";
    } else if (error && error.code === "profile_not_found") {
      title = "Профиль пока не найден";
      message = "Проверь, что номер телефона в боте совпадает с номером в Яндекс Про. Если данные верные, напиши в поддержку.";
    } else if (error && error.code === "telegram_required") {
      title = "Открой кабинет в Telegram";
      message = "Личный кабинет работает внутри Telegram. Вернись в чат с ботом Лунапарка и открой кнопку «Личный кабинет».";
    } else if (error && error.code === "invalid_init_data") {
      title = "Сессия устарела";
      message = "Закрой приложение и открой его заново из меню бота.";
    }
    showState(title, message, "Обновить");
  }

  function metric(label, value, note) {
    return '<div class="metric-card"><div class="metric-label">' + escapeHtml(label) +
      '</div><div class="metric-value">' + escapeHtml(value) +
      '</div><div class="metric-note">' + escapeHtml(note || "") + '</div></div>';
  }

  function renderTopbar() {
    return '<div class="topbar"><div class="brand"><div class="brand-mark">Л</div><div>' +
      '<div class="brand-eyebrow">ЛУНАПАРК</div><div class="brand-subtitle">Кабинет курьера</div></div></div>' +
      '<button class="icon-button" data-action="refresh" aria-label="Обновить">↻</button></div>';
  }

  function renderHome() {
    const d = state.data;
    const p = d.profile || {};
    const inc = d.income || {};
    const stats = d.stats || {};
    const week = (stats.periods || {}).week || {};
    const bonus = d.bonus || {};
    const first = p.first_name || String(p.name || "друг").split(/\s+/)[1] || "друг";
    const stale = d.data_stale ? '<span class="balance-badge">Сохранённые данные</span>' : '<span class="balance-badge">Данные парка</span>';

    let bonusHtml = "";
    if (bonus.visible) {
      const done = Number(bonus.done || 0);
      const goal = Math.max(1, Number(bonus.goal_orders || 1));
      const width = Math.min(100, Math.round(done / goal * 100));
      bonusHtml = '<section class="section"><div class="promo-card"><div class="promo-top"><div class="promo-title">🎁 Твой бонус за заказы</div>' +
        '<div class="promo-reward">+' + money(bonus.reward).replace(" ₽", " ₽") + '</div></div>' +
        '<div class="promo-text">' + escapeHtml(bonus.status_text || ("Выполни " + goal + " заказов за " + bonus.goal_days + " дней.")) + '</div>' +
        '<div class="progress-track"><div class="progress-fill" style="width:' + width + '%"></div></div>' +
        '<div class="progress-caption"><span>' + done + ' из ' + goal + ' заказов</span><span>' + width + '%</span></div></div></section>';
    }

    return renderTopbar() +
      '<div class="greeting"><h1>Привет, ' + escapeHtml(first) + ' 👋</h1><p>' +
      escapeHtml(p.city || "Твой кабинет Лунапарка") + '</p></div>' +
      '<section class="balance-card"><div class="balance-label">Текущий баланс в парке</div>' +
      '<div class="balance-amount">' + escapeHtml(money(p.balance)) + '</div>' +
      '<div class="balance-note">По данным профиля Яндекс Про</div>' + stale + '</section>' +
      '<section class="section"><div class="section-head"><h2>Доход</h2><button class="section-link" data-tab="stats">Подробнее →</button></div>' +
      '<div class="earnings-grid">' +
      '<div class="earning-card"><div class="earning-label">Сегодня</div><div class="earning-value">' + escapeHtml(money(inc.today)) + '</div><div class="earning-caption">по операциям</div></div>' +
      '<div class="earning-card"><div class="earning-label">7 дней</div><div class="earning-value">' + escapeHtml(money(inc.week)) + '</div><div class="earning-caption">с начала недели</div></div>' +
      '<div class="earning-card"><div class="earning-label">30 дней</div><div class="earning-value">' + escapeHtml(money(inc.month)) + '</div><div class="earning-caption">последний месяц</div></div>' +
      '</div></section>' +
      '<section class="section"><div class="section-head"><h2>Заказы за 7 дней</h2><button class="section-link" data-tab="stats">Вся статистика →</button></div>' +
      '<div class="metric-grid">' + metric("Выполнено заказов", number(week.orders), "за последние 7 дней") +
      metric("Расстояние", number(week.km, 1) + " км", week.km_missing > 0 ? "не по всем заказам" : "по данным маршрутов") + '</div></section>' +
      bonusHtml +
      '<section class="section"><div class="section-head"><h2>Быстрый доступ</h2></div><div class="quick-grid">' +
      '<button class="quick-card" data-action="adjustments"><span class="quick-icon">⚖️</span><span class="quick-title">Корректировки</span></button>' +
      '<button class="quick-card" data-tab="profile"><span class="quick-icon">👤</span><span class="quick-title">Мой профиль</span></button>' +
      '<a class="quick-card" href="' + escapeHtml((d.links || {}).support || "#") + '" target="_blank" rel="noopener"><span class="quick-icon">💬</span><span class="quick-title">Поддержка</span></a>' +
      '<a class="quick-card" href="' + escapeHtml((d.links || {}).thermobox || "#") + '" target="_blank" rel="noopener"><span class="quick-icon">🎒</span><span class="quick-title">Термокороб</span></a>' +
      '</div></section><div class="footnote">Данные обновляются из систем парка и могут поступать с задержкой.</div>';
  }

  function renderStats() {
    const d = state.data;
    const stats = d.stats || {};
    const periods = stats.periods || {};
    const p = periods[state.period] || {};
    const labels = { day: "Сегодня", week: "7 дней", month: "30 дней" };
    const kmNote = !stats.ok ? "Статистика временно недоступна. Обнови данные чуть позже" :
      (Number(p.km_missing || 0) > 0 ? "Часть заказов пока без данных о расстоянии" :
      (Number(p.km_est || 0) > 0 ? "Часть расстояния рассчитана приблизительно" : "По данным маршрутов"));
    const earnings = p.earned;
    return renderTopbar() + '<h1 class="view-title">Моя статистика</h1>' +
      '<div class="period-switch">' +
      '<button data-period="day" class="' + (state.period === "day" ? "active" : "") + '">Сегодня</button>' +
      '<button data-period="week" class="' + (state.period === "week" ? "active" : "") + '">7 дней</button>' +
      '<button data-period="month" class="' + (state.period === "month" ? "active" : "") + '">30 дней</button>' +
      '</div><section class="stats-list">' +
      '<div class="stats-row"><div><div class="stats-row-label">Выполнено заказов</div></div><div class="stats-row-value">' + escapeHtml(number(p.orders)) + '</div></div>' +
      '<div class="stats-row"><div><div class="stats-row-label">Заработано по заказам</div></div><div class="stats-row-value">' + escapeHtml(money(earnings)) + '</div></div>' +
      '<div class="stats-row"><div><div class="stats-row-label">Пройдено / проехано</div></div><div class="stats-row-value">' + escapeHtml(number(p.km, 1)) + ' км</div></div>' +
      '</section><div class="info-note">' + escapeHtml(kmNote) + '. Показатели рассчитаны за период: ' + escapeHtml(labels[state.period]) + '.</div>' +
      '<section class="section"><div class="section-head"><h2>Доход по операциям</h2></div>' +
      '<div class="metric-grid">' + metric("Сегодня", money((d.income || {}).today), "доход без выводов и налогов") +
      metric("7 дней", money((d.income || {}).week), "с начала недели") +
      metric("30 дней", money((d.income || {}).month), "последние 30 дней") +
      metric("Предыдущая неделя", money((d.income || {}).prev_week), "для сравнения") + '</div></section>' +
      '<div class="footnote">Доход и стоимость заказов — разные показатели. Данные могут обновляться с задержкой.</div>';
  }

  function renderProfile() {
    const d = state.data;
    const p = d.profile || {};
    const links = d.links || {};
    return renderTopbar() + '<h1 class="view-title">Мой профиль</h1>' +
      '<div class="profile-card"><div class="profile-identity"><div class="avatar">' + escapeHtml(initials(p.name)) + '</div>' +
      '<div><div class="profile-name">' + escapeHtml(p.name || "Курьер") + '</div><div class="profile-sub">' + escapeHtml(p.park_name || "Лунапарк") + '</div></div></div>' +
      '<div class="profile-line"><span>Город</span><span>' + escapeHtml(p.city || "—") + '</span></div>' +
      '<div class="profile-line"><span>Формат доставки</span><span>' + escapeHtml(p.vehicle || "—") + '</span></div>' +
      '<div class="profile-line"><span>Статус профиля</span><span>' + escapeHtml(p.status || "—") + '</span></div>' +
      '<div class="profile-line"><span>Телефон</span><span>' + escapeHtml(p.phone_masked || "—") + '</span></div></div>' +
      '<div class="link-stack">' +
      '<a class="action-link" href="' + escapeHtml(links.support || "#") + '" target="_blank" rel="noopener">Написать в поддержку <span>↗</span></a>' +
      '<a class="action-link" href="' + escapeHtml(links.courier_chat || "#") + '" target="_blank" rel="noopener">Чат курьеров <span>↗</span></a>' +
      '<a class="action-link" href="' + escapeHtml(links.thermobox || "#") + '" target="_blank" rel="noopener">Термокороб <span>↗</span></a>' +
      '<a class="action-link" href="' + escapeHtml(links.connect || "#") + '" target="_blank" rel="noopener">Подключение и вопросы по профилю <span>↗</span></a>' +
      '<a class="action-link" href="tel:' + escapeHtml(links.support_phone_raw || "") + '">Позвонить в Лунапарк <span>↗</span></a>' +
      '</div><div class="footnote">Профиль синхронизируется с данными парка Яндекс Про.</div>';
  }

  function renderAdjustments() {
    if (state.adjustmentsLoading) {
      return renderTopbar() + '<h1 class="view-title">Корректировки</h1><div class="empty-state">Загружаем данные…</div>';
    }
    const items = state.adjustments || [];
    let list = "";
    for (let i = 0; i < items.length; i++) {
      list += '<div class="adjustment-card">' + escapeHtml(items[i]) + '</div>';
    }
    if (state.adjustmentsError) {
      list = '<div class="empty-state">' + escapeHtml(state.adjustmentsError.message || "Не удалось загрузить корректировки.") +
        '<button class="primary-button" data-action="adjustments">Повторить</button></div>';
    } else if (!items.length) {
      list = '<div class="empty-state">Корректировок за доступный период не найдено.</div>';
    }
    return renderTopbar() + '<div class="section-head"><h1 class="view-title">Корректировки</h1><button class="section-link" data-action="back">Назад</button></div>' +
      '<div class="adjustment-list">' + list + '</div><div class="footnote">Показываем последние доступные операции, которые парк относит к корректировкам.</div>';
  }

  function renderLoading() {
    root.innerHTML = renderTopbar() + '<div class="empty-state">Загружаем баланс и статистику из парка…</div>';
  }

  function renderNav() {
    if (state.view === "adjustments") return "";
    const tabs = [
      { id: "home", icon: "⌂", title: "Главная" },
      { id: "stats", icon: "▥", title: "Статистика" },
      { id: "profile", icon: "◉", title: "Профиль" }
    ];
    let html = '<nav class="bottom-nav"><div class="nav-inner">';
    for (let i = 0; i < tabs.length; i++) {
      const tab = tabs[i];
      html += '<button class="nav-button ' + (state.view === tab.id ? "active" : "") +
        '" data-tab="' + tab.id + '"><span class="nav-icon">' + tab.icon + '</span><span>' + tab.title + '</span></button>';
    }
    return html + '</div></nav>';
  }

  function render() {
    if (state.loading) { renderLoading(); return; }
    if (!state.data) { renderError(state.error || new Error("Не удалось загрузить данные.")); return; }
    let html = "";
    if (state.view === "home") html = renderHome();
    else if (state.view === "stats") html = renderStats();
    else if (state.view === "profile") html = renderProfile();
    else if (state.view === "adjustments") html = renderAdjustments();
    root.innerHTML = html + renderNav();
    if (state.refreshing) root.classList.add("refreshing");
    else root.classList.remove("refreshing");
  }

  function openLink(url) {
    if (!url || url === "#") return;
    if (tg && String(url).indexOf("https://t.me/") === 0 && tg.openTelegramLink) tg.openTelegramLink(url);
    else if (tg && tg.openLink) tg.openLink(url);
    else window.open(url, "_blank", "noopener");
  }

  root.addEventListener("click", async function (event) {
    const link = event.target.closest("a[href]");
    if (link) {
      const url = link.getAttribute("href");
      if (url && url !== "#" && url.indexOf("tel:") !== 0) {
        event.preventDefault();
        openLink(url);
      }
      return;
    }
    const control = event.target.closest("[data-tab],[data-period],[data-action]");
    if (!control) return;
    if (control.dataset.tab) {
      state.view = control.dataset.tab;
      render();
      return;
    }
    if (control.dataset.period) {
      state.period = control.dataset.period;
      render();
      return;
    }
    if (control.dataset.action === "refresh" || control.dataset.action === "retry") {
      state.refreshing = true;
      state.view = state.view === "adjustments" ? "home" : state.view;
      await loadDashboard();
      return;
    }
    if (control.dataset.action === "adjustments") {
      await loadAdjustments();
      return;
    }
    if (control.dataset.action === "back") {
      state.view = "home";
      render();
    }
  });

  if (tg && tg.onEvent) {
    tg.onEvent("themeChanged", function () {
      const theme = tg.colorScheme === "light" ? "light" : "dark";
      document.body.dataset.theme = theme;
      try { tg.setHeaderColor(theme === "light" ? "#f3f6f9" : "#0b1628"); } catch (_) {}
    });
  }
  document.body.dataset.theme = tg && tg.colorScheme === "light" ? "light" : "dark";
  loadDashboard();
})();
