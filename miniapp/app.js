
(function () {
  "use strict";

  const tg = window.Telegram && window.Telegram.WebApp ? window.Telegram.WebApp : null;
  const root = document.getElementById("app");
  window.addEventListener("error", function (event) {
    console.error("LUNAPARK Mini App JS error:", event.message || "unknown", event.filename || "", event.lineno || 0);
    if (root) {
      root.innerHTML = '<div class="state-screen"><div class="error-state"><h2>Не удалось запустить кабинет</h2><p>Ошибка загрузки интерфейса. Закрой приложение и открой его заново. Если ошибка повторится, сообщи в поддержку.</p></div></div>';
    }
  });
  window.addEventListener("unhandledrejection", function (event) {
    const reason = event.reason;
    console.error("LUNAPARK Mini App unhandled rejection:", reason && reason.message ? reason.message : reason);
  });
  console.info("LUNAPARK Mini App: JavaScript запущен", {
    telegramAvailable: Boolean(window.Telegram && window.Telegram.WebApp),
    initDataAvailable: Boolean(window.Telegram && window.Telegram.WebApp && window.Telegram.WebApp.initData),
    path: window.location.pathname
  });
  const requestedView = new URLSearchParams(window.location.search).get("view");
  const initialView = requestedView === "stats" ? "stats" : "home";
  const state = {
    data: null,
    view: initialView,
    period: "week",
    adjustments: null,
    adjustmentsLoading: false,
    adjustmentsError: null,
    aiMessages: [],
    aiLoading: false,
    guideId: null,
    loading: true,
    error: null,
    refreshing: false,
    statsLoaded: false,
    statsLoading: false,
    statsPending: false,
    statsError: null,
    lastDataRefreshAt: 0,
    autoRefreshing: false,
    autoRefreshError: null,
    settingsSaving: false,
    settingsError: null,
    recommendation: null,
    recommendationLoading: false,
    recommendationError: null
  };

  const GUIDE_TOPICS = [
    {
      id: "start", icon: "🚀", title: "Начало работы",
      body: "1. Войди в Яндекс Про по номеру телефона, на который подключён профиль.\n\n2. Выбери сервис «Еда» и парк «ЛунапаркЕда».\n\n3. Пройди фотоконтроль.\n\n4. Получи термокороб и пройди обучение.\n\n5. Выбери удобный слот для работы.\n\n6. В профиле Яндекс Про открой «Тип передвижения» и укажи свой способ доставки.\n\nМедкнижка на старте не обязательна, но её нужно оформить позже."
    },
    {
      id: "pro", icon: "📱", title: "Яндекс Про",
      body: "Яндекс Про — приложение для выхода на линию и выполнения заказов. В нём выбирай сервис «Еда» и парк «ЛунапаркЕда», проходи фотоконтроль, смотри доступные слоты и следи за заказами.\n\nПроверь, что в профиле выбран правильный «Тип передвижения». Если названия пунктов в приложении отличаются, ориентируйся на актуальные подсказки Яндекс Про."
    },
    {
      id: "orders", icon: "🛍️", title: "Выполнение заказов",
      body: "1. Выйди на линию в Яндекс Про в доступный слот.\n\n2. Когда поступит предложение, внимательно проверь информацию о заказе в приложении.\n\n3. Следуй маршруту и инструкциям Яндекс Про.\n\n4. После передачи заказа клиенту заверши заказ в приложении.\n\nЕсли ресторан задерживает заказ, клиент недоступен или возникла проблема с доставкой — используй доступную в Яндекс Про помощь по текущему заказу. Не отмечай заказ выполненным, пока доставка фактически не завершена."
    },
    {
      id: "income", icon: "💰", title: "Доходы и выплаты",
      body: "Яндекс Про — используй приложение, чтобы работать с заказами и смотреть доступную там информацию о заработке.\n\nДоход в парке — открой раздел в личном кабинете, чтобы посмотреть данные парка.\n\nВывод денег в Лунапарке выполняется через JumpTaxi, а не через Яндекс Про. Точные сроки, комиссии и доступная сумма зависят от действующих условий парка и JumpTaxi.\n\nЕсли не получается оформить вывод или деньги не поступили, напиши менеджеру."
    },
    {
      id: "slots", icon: "🗓️", title: "Слоты и расписание",
      body: "Доступные слоты выбираются в Яндекс Про после входа в профиль и прохождения необходимых стартовых шагов. Выбирай подходящее время и проверяй условия слота в самом приложении.\n\nЕсли слоты не отображаются, проверь выбранный парк, город и статус фотоконтроля."
    },
    {
      id: "photo", icon: "📸", title: "Фотоконтроль",
      body: "Фотоконтроль — обязательный стартовый этап перед работой. Открой Яндекс Про и следуй подсказкам на экране: сделай фотографии в соответствии с требованиями приложения.\n\nЕсли проверка не проходит, внимательно прочитай причину отказа и повтори фото по инструкции. Если причина непонятна — обратись в поддержку."
    },
    {
      id: "box", icon: "🎒", title: "Термокороб",
      body: "Для доставки понадобится термокороб. В Лунапарке его можно приобрести в офисе по адресу: Оптиков, д. 1, корп. 3, оф. 24. Стоимость — 1000 ₽. Наличие обязательно уточняй заранее. Также можно воспользоваться ссылкой на точки выдачи."
    },
    {
      id: "referral", icon: "🎁", title: "Реферальный бонус",
      body: "Приглашай друзей в ЛунапаркЕда и получай пожизненно 1% от стоимости каждого выполненного ими заказа.\n\nЧтобы подключить участие и закрепить приглашённого за тобой, напиши в поддержку — поможем оформить приглашение."
    }
  ];

  function applyDarkTheme() {
    document.body.dataset.theme = "dark";
    if (tg) {
      try { tg.setHeaderColor("#070707"); } catch (_) {}
      try { tg.setBackgroundColor("#070707"); } catch (_) {}
    }
  }

  if (tg) {
    tg.ready();
    tg.expand();
  }
  applyDarkTheme();

  function escapeHtml(value) {
    return String(value === null || value === undefined ? "" : value)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&#039;");
  }

  function money(value) {
    if (value === null || value === undefined || !Number.isFinite(Number(value))) return "—";
    return new Intl.NumberFormat("ru-RU", { minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(Number(value)) + " ₽";
  }

  function number(value, digits) {
    if (value === null || value === undefined || !Number.isFinite(Number(value))) return "—";
    return new Intl.NumberFormat("ru-RU", { maximumFractionDigits: digits === undefined ? 0 : digits }).format(Number(value));
  }

  function incomePerHour(period) {
    const item = period || {};
    const earned = Number(item.net_income);
    const hours = Number(item.line_hours);
    if (item.net_income === null || item.net_income === undefined || !Number.isFinite(earned)) return { value: "—", note: "нет данных о чистом доходе" };
    if (item.line_hours === null || item.line_hours === undefined || !Number.isFinite(hours) || hours <= 0) return { value: "—", note: "нет подтверждённого времени на линии" };
    return { value: number(earned / hours, 2) + " ₽/ч", note: "чистый доход ÷ время на линии" };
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

  async function requestApi(path, extraPayload) {
    if (!tg || !tg.initData) {
      const error = new Error("Приложение нужно открыть из Telegram, через меню бота.");
      error.code = "telegram_required";
      throw error;
    }
    const controller = new AbortController();
    const timeoutMs = path === "/api/miniapp/stats" ? 65000 : 30000;
    const timeoutId = setTimeout(function () { controller.abort(); }, timeoutMs);
    try {
      const response = await fetch(path, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        credentials: "same-origin",
        cache: "no-store",
        signal: controller.signal,
        body: JSON.stringify(Object.assign({ init_data: tg.initData }, extraPayload || {}))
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
    } catch (error) {
      if (error && error.name === "AbortError") {
        const timeoutError = new Error("Сервис парка долго отвечает. Баланс уже доступен, статистику можно попробовать загрузить позже.");
        timeoutError.code = "request_timeout";
        throw timeoutError;
      }
      throw error;
    } finally {
      clearTimeout(timeoutId);
    }
  }

  async function loadDashboard(forceStats) {
    state.loading = true;
    state.error = null;
    state.statsLoaded = false;
    state.statsLoading = false;
    state.statsPending = false;
    state.statsError = null;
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
    if (state.data) {
      render();
      // Подтягиваем статистику и доход сразу после открытия ЛК;
      // баланс показываем до завершения более тяжёлых запросов.
      if (state.view === "stats") await loadStats(Boolean(forceStats));
      else void loadStats(Boolean(forceStats));
    } else {
      renderError(state.error);
    }
  }

  async function loadStats(force) {
    if (!state.data || state.statsLoading) return;
    if (state.statsLoaded && !force) return;
    state.statsLoading = true;
    state.statsError = null;
    render();
    try {
      const result = await requestApi("/api/miniapp/stats", { force_refresh: Boolean(force) });
      state.data.income = result.income || {};
      state.data.stats = result.stats || {};
      state.data.bonus = result.bonus || {};
      state.data.statsWarnings = result.warnings || [];
      state.statsPending = Boolean(result.pending);
      state.statsLoaded = !state.statsPending;
      state.lastDataRefreshAt = Date.now();
      if (state.statsPending) {
        window.setTimeout(function () {
          if (state.data && state.statsPending && !state.statsLoading) {
            void loadStats(true);
          }
        }, 10000);
      }
      state.autoRefreshError = null;
    } catch (error) {
      state.statsPending = false;
      state.statsError = error;
    } finally {
      state.statsLoading = false;
      state.lastDataRefreshAt = Date.now();
    }
    render();
  }

  async function loadRecommendation() {
    state.view = "recommendation";
    state.recommendationLoading = true;
    state.recommendationError = null;
    render();
    try {
      const result = await requestApi("/api/miniapp/recommendation");
      state.recommendation = result.recommendation || {};
    } catch (error) {
      state.recommendationError = error;
    }
    state.recommendationLoading = false;
    render();
  }

  async function toggleNotifications() {
    if (state.settingsSaving) return;
    const current = !((state.data.settings || {}).slot_notifications_enabled === false);
    state.settingsSaving = true;
    state.settingsError = null;
    render();
    try {
      const result = await requestApi("/api/miniapp/settings", {
        action: "slot_notifications",
        enabled: !current
      });
      state.data.settings = result.settings || { slot_notifications_enabled: !current };
    } catch (error) {
      state.settingsError = error.message || "Не удалось сохранить настройку.";
    } finally {
      state.settingsSaving = false;
      render();
    }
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
      message = "Открой кабинет через кнопку под сообщением бота или через меню «Кабинет» в Telegram. Старая кнопка в обычной клавиатуре не передаёт данные авторизации.";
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

  function navigateBack() {
    const returnedFromAdjustments = state.view === "adjustments";
    if (returnedFromAdjustments || state.view === "recommendation") {
      state.view = "home";
      if (returnedFromAdjustments) state.statsLoaded = false;
    } else if (state.view === "guide") {
      state.view = "help";
    } else {
      state.view = "home";
    }
    render();
    if (returnedFromAdjustments) void loadStats(false);
  }

  function syncTelegramBackButton() {
    if (!tg || !tg.BackButton) return;
    const hasBack = state.view === "adjustments" || state.view === "guide" || state.view === "recommendation";
    try {
      if (hasBack) tg.BackButton.show();
      else tg.BackButton.hide();
    } catch (_) {}
  }

  function renderTopbar() {
    const hasBack = state.view === "adjustments" || state.view === "guide" || state.view === "recommendation";
    const action = hasBack
      ? '<button class="back-button" data-action="back" aria-label="Назад">← <span>Назад</span></button>'
      : '<button class="icon-button" data-action="refresh" aria-label="Обновить">↻</button>';
    return '<div class="topbar"><div class="brand"><div class="brand-mark">Л</div><div>' +
      '<div class="brand-eyebrow">LUNAPARK</div><div class="brand-subtitle">Кабинет курьера</div></div></div>' +
      action + '</div>';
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
    const statsWarningHtml = Array.isArray(d.statsWarnings) && d.statsWarnings.length
      ? '<div class="info-note">Не все показатели удалось обновить из Яндекс Про. Часть значений может быть сохранена с прошлого обновления.</div>'
      : "";
    const refreshWarningHtml = state.autoRefreshError
      ? '<div class="info-note">Автоматическое обновление временно не удалось. Повторим попытку через 2 минуты.</div>'
      : "";

    let bonusHtml = "";
    if (bonus.visible) {
      const hasProgress = bonus.done !== null && bonus.done !== undefined;
      const done = Number(bonus.done || 0);
      const goal = Math.max(1, Number(bonus.goal_orders || 1));
      const width = Math.min(100, Math.round(done / goal * 100));
      bonusHtml = '<section class="section"><div class="promo-card"><div class="promo-top"><div class="promo-title">🎁 Твой бонус за заказы</div>' +
        '<div class="promo-reward">+' + money(bonus.reward).replace(" ₽", " ₽") + '</div></div>' +
        '<div class="promo-text">' + escapeHtml(bonus.status_text || ("Выполни " + goal + " заказов за " + bonus.goal_days + " дней.")) + '</div>' +
        (hasProgress ? '<div class="progress-track"><div class="progress-fill" style="width:' + width + '%"></div></div>' +
          '<div class="progress-caption"><span>' + done + ' из ' + goal + ' заказов</span><span>' + width + '%</span></div>' : '') +
        '</div></section>';
    }

    let statsPreview = "";
    if (state.statsLoaded) {
      statsPreview =
        '<section class="section"><div class="section-head"><h2>Чистый доход</h2><button class="section-link" data-tab="stats">Подробнее →</button></div>' +
        '<div class="earnings-grid">' +
        '<div class="earning-card"><div class="earning-label">Сегодня</div><div class="earning-value">' + escapeHtml(money(inc.today)) + '</div><div class="earning-caption">после удержаний</div></div>' +
        '<div class="earning-card"><div class="earning-label">С начала недели</div><div class="earning-value">' + escapeHtml(money(inc.week)) + '</div><div class="earning-caption">с понедельника</div></div>' +
        '<div class="earning-card"><div class="earning-label">С начала месяца</div><div class="earning-value">' + escapeHtml(money(inc.month)) + '</div><div class="earning-caption">с 1-го числа</div></div>' +
        '</div><div class="info-note">Чистый доход по операциям парка: учитываются фактические списания налогов и комиссий. Выводы и переводы не включаются.</div></section>' +
        '<section class="section"><div class="section-head"><h2>Заказы сегодня</h2><button class="section-link" data-tab="stats">Вся статистика →</button></div>' +
        '<div class="metric-grid">' +
        metric("Выполнено заказов", number(((stats.periods || {}).day || {}).orders), "с начала дня") +
        metric("Расстояние", number(((stats.periods || {}).day || {}).km, 1) + " км", Number(((stats.periods || {}).day || {}).km_missing || 0) > 0 ? "не по всем заказам" : "по данным маршрутов") +
        metric("Сумма заказов", money(((stats.periods || {}).day || {}).earned), "стоимость выполненных заказов") + '</div></section>' +
        '<section class="section"><div class="section-head"><h2>Заказы за 7 дней</h2><button class="section-link" data-tab="stats">Вся статистика →</button></div>' +
        '<div class="metric-grid">' + metric("Выполнено заказов", number(week.orders), "за последние 7 дней") +
        metric("Расстояние", number(week.km, 1) + " км", !stats.ok ? "временно нет данных" : (week.km_missing > 0 ? "не по всем заказам" : "по данным маршрутов")) + '</div></section>' +
        bonusHtml;
    } else if (state.statsError) {
      statsPreview = '<section class="section"><div class="section-head"><h2>Статистика и доход</h2><button class="section-link" data-tab="stats">Подробнее →</button></div>' +
        '<div class="empty-state">Не удалось обновить показатели из Яндекс Про.<br>' +
        '<button class="primary-button" data-action="load-stats">Повторить загрузку</button></div></section>';
    } else {
      statsPreview = '<section class="section"><div class="section-head"><h2>Статистика и доход</h2><button class="section-link" data-tab="stats">Подробнее →</button></div>' +
        '<div class="empty-state"><span class="loading-mark">↻</span><br>Обновляем заказы и операции по твоему профилю…</div></section>';
    }

    return renderTopbar() +
      '<div class="greeting"><h1>Привет, ' + escapeHtml(first) + ' 👋</h1><p>' +
      escapeHtml(p.city || "Твой кабинет Лунапарка") + '</p></div>' +
      '<section class="balance-card"><div class="balance-label">Текущий баланс в парке</div>' +
      '<div class="balance-amount">' + escapeHtml(money(p.balance)) + '</div>' +
      '<div class="balance-note">По данным профиля Яндекс Про</div>' + stale + '</section>' +
      statsPreview + statsWarningHtml + refreshWarningHtml +
      '<section class="section"><div class="section-head"><h2>Быстрый доступ</h2></div><div class="quick-grid">' +
      '<button class="quick-card" data-action="adjustments"><span class="quick-icon">⚖️</span><span class="quick-title">Корректировки</span></button>' +
      '<button class="quick-card" data-tab="stats"><span class="quick-icon">📊</span><span class="quick-title">Статистика</span></button>' +
      '<button class="quick-card" data-action="load-recommendation"><span class="quick-icon">🕒</span><span class="quick-title">Когда выйти на линию</span></button>' +
      '<button class="quick-card" data-tab="profile"><span class="quick-icon">👤</span><span class="quick-title">Мой профиль</span></button>' +
      '<button class="quick-card" data-tab="help"><span class="quick-icon">🤖</span><span class="quick-title">ИИ-помощник</span></button>' +
      '<button class="quick-card" data-tab="help"><span class="quick-icon">📚</span><span class="quick-title">Обучение</span></button>' +
      '<a class="quick-card" href="' + escapeHtml((d.links || {}).support || "#") + '" target="_blank" rel="noopener"><span class="quick-icon">💬</span><span class="quick-title">Поддержка</span></a>' +
      (bonus.visible ? '<button class="quick-card" data-tab="stats"><span class="quick-icon">🎁</span><span class="quick-title">Бонус</span></button>' : '') +
      '<button class="quick-card" data-guide="box"><span class="quick-icon">🎒</span><span class="quick-title">Термокороб</span></button>' +
      '<button class="quick-card" data-guide="referral"><span class="quick-icon">🎁</span><span class="quick-title">Реферальный бонус</span></button>' +
      '</div></section><div class="footnote">Данные автоматически обновляются каждые 2 минуты, пока кабинет открыт.</div>';
  }

  function renderStats() {
    if (state.statsLoading) {
      return renderTopbar() + '<h1 class="view-title">Моя статистика</h1><div class="empty-state">Загружаем заказы и операции парка…</div>';
    }
    if (state.statsError) {
      return renderTopbar() + '<h1 class="view-title">Моя статистика</h1><div class="error-state">' +
        '<h2>Не удалось загрузить показатели</h2><p>' + escapeHtml(state.statsError.message || "Попробуй ещё раз.") + '</p>' +
        '<button class="primary-button" data-action="load-stats">Повторить загрузку</button></div>';
    }
    if (state.statsPending) {
      return renderTopbar() + '<h1 class="view-title">Моя статистика</h1><div class="empty-state">' +
        '<span class="loading-mark">↻</span><br>Готовим твою первую статистику. Данные загружаются в фоне — экран обновится автоматически.' +
        '</div>';
    }
    if (!state.statsLoaded) {
      return renderTopbar() + '<h1 class="view-title">Моя статистика</h1><div class="empty-state">' +
        'Заказы, километраж и доход по операциям загружаются отдельно от баланса.' +
        '<button class="primary-button" data-action="load-stats">Загрузить статистику</button></div>';
    }
    const d = state.data;
    const stats = d.stats || {};
    const bonus = d.bonus || {};
    let bonusHtml = "";
    if (bonus.visible) {
      const done = Number(bonus.done || 0);
      const goal = Math.max(1, Number(bonus.goal_orders || 1));
      const width = Math.min(100, Math.round(done / goal * 100));
      bonusHtml = '<section class="section"><div class="promo-card"><div class="promo-top"><div class="promo-title">🎁 Бонус за заказы</div>' +
        '<div class="promo-reward">+' + money(bonus.reward) + '</div></div>' +
        '<div class="promo-text">' + escapeHtml(bonus.status_text || "") + '</div>' +
        '<div class="progress-track"><div class="progress-fill" style="width:' + width + '%"></div></div>' +
        '<div class="progress-caption"><span>' + done + ' из ' + goal + ' заказов</span><span>' + width + '%</span></div></div></section>';
    }
    const periods = stats.periods || {};
    const today = periods.day || {};
    const p = periods[state.period] || {};
    const income = d.income || {};
    const todayHourly = incomePerHour(Object.assign({}, today, { net_income: income.today }));
    const selectedNetIncome = state.period === "week" ? income.last_7_days : income.last_30_days;
    const periodHourly = incomePerHour(Object.assign({}, p, { net_income: selectedNetIncome }));
    const labels = { week: "7 дней", month: "30 дней" };
    const kmNote = !stats.ok ? "Статистика временно недоступна. Обнови данные чуть позже" :
      (Number(p.km_missing || 0) > 0 ? "Часть заказов пока без данных о расстоянии" :
      (Number(p.km_est || 0) > 0 ? "Часть расстояния рассчитана приблизительно" : "По данным маршрутов"));
    const earnings = p.earned;
    const warnings = Array.isArray(d.statsWarnings) && d.statsWarnings.length
      ? '<div class="info-note">Часть данных пока недоступна. Можно повторить загрузку позже.</div>' : "";
    return renderTopbar() + '<h1 class="view-title">Моя статистика</h1>' +
      bonusHtml +
      '<section class="section"><div class="section-head"><h2>Сегодня</h2></div><section class="stats-list">' +
      '<div class="stats-row"><div><div class="stats-row-label">Выполнено заказов</div></div><div class="stats-row-value">' + escapeHtml(number(today.orders)) + '</div></div>' +
      '<div class="stats-row"><div><div class="stats-row-label">Сумма выполненных заказов</div></div><div class="stats-row-value">' + escapeHtml(money(today.earned)) + '</div></div>' +
      '<div class="stats-row"><div><div class="stats-row-label">Пройдено / проехано</div></div><div class="stats-row-value">' + escapeHtml(number(today.km, 1)) + ' км</div></div>' +
      '<div class="stats-row"><div><div class="stats-row-label">Время на линии</div></div><div class="stats-row-value">' + escapeHtml(today.line_hours ? number(today.line_hours, 2) + " ч" : "—") + '</div></div>' +
      '<div class="stats-row"><div><div class="stats-row-label">Доход в час</div></div><div class="stats-row-value">' + escapeHtml(todayHourly.value) + '</div></div>' +
      '</section><div class="info-note">Доход в час = чистый доход по операциям парка ÷ подтверждённое время на линии. Данные за сегодня по времени Москвы.</div></section>' +
      '<div class="section-head"><h2>Заказы за период</h2></div>' +
      '<div class="period-switch">' +
      '<button data-period="week" class="' + (state.period === "week" ? "active" : "") + '">7 дней</button>' +
      '<button data-period="month" class="' + (state.period === "month" ? "active" : "") + '">30 дней</button>' +
      '</div><section class="stats-list">' +
      '<div class="stats-row"><div><div class="stats-row-label">Выполнено заказов</div></div><div class="stats-row-value">' + escapeHtml(number(p.orders)) + '</div></div>' +
      '<div class="stats-row"><div><div class="stats-row-label">Заработано по заказам</div></div><div class="stats-row-value">' + escapeHtml(money(earnings)) + '</div></div>' +
      '<div class="stats-row"><div><div class="stats-row-label">Пройдено / проехано</div></div><div class="stats-row-value">' + escapeHtml(number(p.km, 1)) + ' км</div></div>' +
      '<div class="stats-row"><div><div class="stats-row-label">Время на линии</div></div><div class="stats-row-value">' + escapeHtml(p.line_hours ? number(p.line_hours, 2) + " ч" : "—") + '</div></div>' +
      '<div class="stats-row"><div><div class="stats-row-label">Доход в час</div></div><div class="stats-row-value">' + escapeHtml(periodHourly.value) + '</div></div>' +
      '</section><div class="info-note">' + escapeHtml(kmNote) + '. Доход в час считается по чистым операциям парка и фактическому времени на линии. Показатели рассчитаны за период: ' + escapeHtml(labels[state.period]) + '.</div>' +
      warnings +
      '<section class="section"><div class="section-head"><h2>Доход по операциям</h2></div>' +
      '<div class="metric-grid">' + metric("Сегодня", money((d.income || {}).today), "чистый доход после удержаний, без выводов") +
      metric("7 дней", money((d.income || {}).week), "с начала недели") +
      metric("С начала месяца", money((d.income || {}).month), "с 1-го числа") +
      metric("Предыдущая неделя", money((d.income || {}).prev_week), "для сравнения") + '</div></section>' +
      '<div class="footnote">Доход и стоимость заказов — разные показатели. Данные могут обновляться с задержкой.</div>';
  }

  function renderProfile() {
    const d = state.data;
    const p = d.profile || {};
    const links = d.links || {};
    const notificationsEnabled = !((d.settings || {}).slot_notifications_enabled === false);
    return renderTopbar() + '<h1 class="view-title">Мой профиль</h1>' +
      '<div class="profile-card"><div class="profile-identity"><div class="avatar">' + escapeHtml(initials(p.name)) + '</div>' +
      '<div><div class="profile-name">' + escapeHtml(p.name || "Курьер") + '</div><div class="profile-sub">' + escapeHtml(p.park_name || "Лунапарк") + '</div></div></div>' +
      '<div class="profile-line"><span>Город</span><span>' + escapeHtml(p.city || "—") + '</span></div>' +
      '<div class="profile-line"><span>Формат доставки</span><span>' + escapeHtml(p.vehicle || "—") + '</span></div>' +
      '<div class="profile-line"><span>Статус профиля</span><span>' + escapeHtml(p.status || "—") + '</span></div>' +
      '<div class="profile-line"><span>Телефон</span><span>' + escapeHtml(p.phone_masked || "—") + '</span></div></div>' +
      '<section class="section"><div class="section-head"><h2>Уведомления</h2></div><div class="setting-card">' +
      '<div class="setting-copy"><strong>Отчёт после ухода с линии</strong><span>Сообщение приходит после подтверждения ухода с линии: ожидание 20 минут и повторная проверка.</span></div>' +
      '<button class="setting-toggle ' + (notificationsEnabled ? 'enabled' : '') + '" data-action="toggle-notifications" aria-pressed="' + (notificationsEnabled ? 'true' : 'false') + '" ' +
      (state.settingsSaving ? 'disabled' : '') + '>' + (state.settingsSaving ? 'Сохраняем…' : (notificationsEnabled ? 'Включены' : 'Отключены')) + '</button>' +
      (state.settingsError ? '<div class="info-note">' + escapeHtml(state.settingsError) + '</div>' : '') +
      '</div></section>' +
      '<div class="link-stack">' +
      '<a class="action-link" href="' + escapeHtml(links.support || "#") + '" target="_blank" rel="noopener">Написать в поддержку <span>↗</span></a>' +
      '<a class="action-link" href="' + escapeHtml(links.courier_chat || "#") + '" target="_blank" rel="noopener">Чат курьеров <span>↗</span></a>' +
      '<a class="action-link" href="' + escapeHtml(links.thermobox || "#") + '" target="_blank" rel="noopener">Термокороб <span>↗</span></a>' +
      '<a class="action-link" href="' + escapeHtml(links.connect || "#") + '" target="_blank" rel="noopener">Подключение и вопросы по профилю <span>↗</span></a>' +
      '<a class="action-link" href="' + escapeHtml(links.study || "#") + '" target="_blank" rel="noopener">Группа обучения <span>↗</span></a>' +
      '<a class="action-link" href="tel:' + escapeHtml(links.support_phone_raw || "") + '">Позвонить в Лунапарк <span>↗</span></a>' +
      '</div><div class="footnote">Профиль синхронизируется с данными парка Яндекс Про.</div>';
  }

  function renderHelp() {
    const links = state.data.links || {};
    const messages = state.aiMessages.map(function (item) {
      const cls = item.role === "user" ? "user" : "assistant";
      return '<div class="chat-bubble ' + cls + '">' + escapeHtml(item.text) + '</div>';
    }).join("");
    const chatContent = messages || '<div class="ai-empty">Задай вопрос о работе, выплатах, заказах или Яндекс Про. ИИ-помощник использует действующую базу знаний Лунапарка.</div>';
    const guideCards = GUIDE_TOPICS.map(function (item) {
      return '<button class="guide-card" data-guide="' + item.id + '"><span class="guide-icon">' + item.icon +
        '</span><span class="guide-title">' + escapeHtml(item.title) + '</span><span class="guide-arrow">›</span></button>';
    }).join("");
    return renderTopbar() + '<h1 class="view-title">Помощь и обучение</h1>' +
      '<section class="ai-card"><div class="ai-card-title"><span>🤖</span><div><strong>ИИ-помощник Лунапарка</strong><div class="muted">Ответит на вопросы по работе и сервисам</div></div></div>' +
      '<div class="ai-chat">' + chatContent + (state.aiLoading ? '<div class="chat-bubble assistant typing">Готовлю ответ…</div>' : '') + '</div>' +
      '<form id="aiForm" class="ai-form"><textarea id="aiQuestion" class="ai-input" maxlength="400" rows="2" placeholder="Например: почему не пришла выплата?" ' +
      (state.aiLoading ? 'disabled' : '') + '></textarea><button class="ai-send" type="submit" ' +
      (state.aiLoading ? 'disabled' : '') + '>Отправить</button></form>' +
      '<div class="ai-disclaimer">Не отправляй пароли, коды подтверждения и данные банковских карт.</div></section>' +
      '<section class="section"><div class="section-head"><h2>Инструкции для курьера</h2><span class="muted">Коротко и по делу</span></div>' +
      '<div class="guide-list">' + guideCards + '</div></section>' +
      '<section class="section"><div class="section-head"><h2>Полезные ссылки</h2></div><div class="link-stack">' +
      '<a class="action-link" href="' + escapeHtml(links.support || "#") + '" target="_blank" rel="noopener">Поддержка Лунапарка <span>↗</span></a>' +
      '<a class="action-link" href="' + escapeHtml(links.study || "#") + '" target="_blank" rel="noopener">Группа обучения <span>↗</span></a>' +
      '<a class="action-link" href="' + escapeHtml(links.courier_chat || "#") + '" target="_blank" rel="noopener">Чат курьеров <span>↗</span></a>' +
      '</div></section>';
  }

  function renderGuide() {
    const guide = GUIDE_TOPICS.find(function (item) { return item.id === state.guideId; });
    if (!guide) {
      state.view = "help";
      return renderHelp();
    }
    return renderTopbar() + '<button class="section-link" data-tab="help">← Назад к помощи</button>' +
      '<div class="guide-detail"><div class="guide-detail-icon">' + guide.icon + '</div><h1>' + escapeHtml(guide.title) + '</h1>' +
      '<div class="guide-body">' + escapeHtml(guide.body).replace(/\n/g, "<br><br>") + '</div>' +
      (guide.id === "box"
        ? '<div class="link-stack"><a class="action-link" href="' + escapeHtml((state.data.links || {}).thermobox || "#") + '" target="_blank" rel="noopener">Выбрать точку выдачи <span>↗</span></a></div>'
        : (guide.id === "referral"
          ? '<div class="link-stack"><a class="action-link" href="' + escapeHtml((state.data.links || {}).referral || (state.data.links || {}).support || "#") + '" target="_blank" rel="noopener">Подключить реферальный бонус <span>↗</span></a></div>'
          : '')) +
      '<button class="primary-button" data-tab="help">Вернуться к инструкциям</button></div>' +
      '<section class="section"><a class="action-link" href="' + escapeHtml((state.data.links || {}).study || "#") +
      '" target="_blank" rel="noopener">Открыть группу обучения <span>↗</span></a></section>';
  }

  async function askAi(question) {
    const clean = String(question || "").trim();
    if (clean.length < 3 || state.aiLoading) return;
    state.aiMessages.push({ role: "user", text: clean });
    state.aiLoading = true;
    state.view = "help";
    render();
    try {
      const result = await requestApi("/api/miniapp/ask", { message: clean });
      state.aiMessages.push({ role: "assistant", text: result.answer || "Не получилось подготовить ответ." });
    } catch (error) {
      state.aiMessages.push({ role: "assistant", text: error.message || "ИИ-помощник временно недоступен." });
    } finally {
      state.aiLoading = false;
      render();
    }
  }

  function renderRecommendation() {
    const topbar = renderTopbar();
    if (state.recommendationLoading) {
      return topbar + '<h1 class="view-title">Когда лучше выйти на линию</h1><div class="empty-state"><span class="loading-mark">↻</span><br>Анализируем историю города…</div>';
    }
    if (state.recommendationError) {
      return topbar + '<h1 class="view-title">Когда лучше выйти на линию</h1><div class="error-state"><h2>Не удалось рассчитать рекомендацию</h2><p>' +
        escapeHtml(state.recommendationError.message || "Попробуй ещё раз.") +
        '</p><button class="primary-button" data-action="load-recommendation">Повторить</button></div>';
    }
    const rec = state.recommendation || {};
    if (!rec.available) {
      return topbar + '<h1 class="view-title">Когда лучше выйти на линию</h1>' +
        (rec.city ? '<div class="recommendation-intro"><div class="recommendation-city">📍 ' + escapeHtml(rec.city) + '</div></div>' : '') +
        '<div class="empty-state">' + escapeHtml(rec.message || "Истории пока недостаточно для рекомендации.") +
        (rec.city_notice ? '<div class="info-note">' + escapeHtml(rec.city_notice) + '</div>' : '') +
        '<div class="info-note">Бот собирает фактические показатели дохода на час линии по твоему городу. Для надёжного результата нужны повторяющиеся наблюдения за несколько недель.</div>' +
        '<button class="primary-button" data-action="load-recommendation">Обновить рекомендацию</button></div>';
    }
    const options = (rec.options || []).map(function (item, index) {
      const label = index === 0 ? "Лучший вариант" : "Альтернативный вариант";
      return '<div class="recommendation-card"><div class="recommendation-card-head"><strong>' + escapeHtml(label) +
        '</strong><span>' + escapeHtml(number(item.observed_days)) + ' дней в истории</span></div>' +
        '<div class="recommendation-time">' + escapeHtml(item.start_label) + '–' + escapeHtml(item.end_label) + '</div>' +
        '<div class="recommendation-metric">≈ ' + escapeHtml(money(item.avg_income_per_line_hour)) + ' за час на линии</div>' +
        '<div class="recommendation-caption">В среднем ' + escapeHtml(number(item.avg_orders_per_shift, 1)) + ' заказов за такой период по истории</div></div>';
    }).join("");
    return topbar + '<h1 class="view-title">Когда лучше выйти на линию</h1>' +
      '<div class="recommendation-intro"><div class="recommendation-city">📍 ' + escapeHtml(rec.city) + '</div>' +
      (rec.city_notice ? '<div class="info-note">' + escapeHtml(rec.city_notice) + '</div>' : '') +
      '<div class="recommendation-date">' + escapeHtml(rec.weekday) + ', ' + escapeHtml(rec.target_date_label) + ' · смена ' +
      escapeHtml(number(rec.shift_hours)) + ' часа</div></div>' +
      '<div class="recommendation-list">' + options + '</div>' +
      '<div class="info-note">' + escapeHtml(rec.note || "Оценка построена на фактической статистике города.") + '</div>' +
      (rec.timezone_fallback ? '<div class="info-note">Часовой пояс города не удалось определить точно. Время указано по Москве.</div>' : '') +
      '<button class="primary-button" data-action="load-recommendation">Обновить расчёт</button>';
  }

  function renderAdjustments() {
    const topbar = renderTopbar();
    if (state.adjustmentsLoading) {
      return topbar + '<h1 class="view-title">Корректировки</h1><div class="empty-state"><span class="loading-mark">↻</span><br>Загружаем операции по твоему профилю…</div>';
    }
    const items = state.adjustments || [];
    let list = "";
    for (let i = 0; i < items.length; i++) {
      list += '<div class="adjustment-card">' + escapeHtml(items[i]) + '</div>';
    }
    if (state.adjustmentsError) {
      list = '<div class="empty-state">' + escapeHtml(state.adjustmentsError.message || "Не удалось загрузить корректировки.") +
        '<button class="primary-button" data-action="adjustments">Повторить загрузку</button></div>';
    } else if (!items.length) {
      list = '<div class="empty-state">За последние 60 дней корректировок не найдено.</div>';
    }
    return topbar + '<h1 class="view-title">Корректировки</h1>' +
      '<div class="adjustment-list">' + list + '</div><div class="footnote">Показываем последние доступные операции, которые парк относит к корректировкам.</div>';
  }

  function renderLoading() {
    root.innerHTML = renderTopbar() + '<div class="empty-state">Загружаем баланс и статистику из парка…</div>';
  }

  function renderNav() {
    if (state.view === "adjustments" || state.view === "guide") return "";
    const tabs = [
      { id: "home", icon: "⌂", title: "Главная" },
      { id: "stats", icon: "▥", title: "Статистика" },
      { id: "help", icon: "✦", title: "Помощь" },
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
    syncTelegramBackButton();
    if (state.loading) { renderLoading(); return; }
    if (!state.data) { renderError(state.error || new Error("Не удалось загрузить данные.")); return; }
    let html = "";
    if (state.view === "home") html = renderHome();
    else if (state.view === "stats") html = renderStats();
    else if (state.view === "profile") html = renderProfile();
    else if (state.view === "help") html = renderHelp();
    else if (state.view === "guide") html = renderGuide();
    else if (state.view === "adjustments") html = renderAdjustments();
    else if (state.view === "recommendation") html = renderRecommendation();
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

  root.addEventListener("submit", async function (event) {
    if (event.target && event.target.id === "aiForm") {
      event.preventDefault();
      const input = document.getElementById("aiQuestion");
      const question = input ? input.value : "";
      await askAi(question);
    }
  });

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
    const control = event.target.closest("[data-tab],[data-period],[data-action],[data-guide]");
    if (!control) return;
    if (control.dataset.guide) {
      state.guideId = control.dataset.guide;
      state.view = "guide";
      render();
      return;
    }
    if (control.dataset.tab) {
      state.view = control.dataset.tab;
      if (state.view === "stats" && !state.statsLoaded) {
        await loadStats(false);
        return;
      }
      render();
      return;
    }
    if (control.dataset.period) {
      state.period = control.dataset.period;
      render();
      return;
    }
    if (control.dataset.action === "refresh" || control.dataset.action === "retry") {
      const currentView = state.view;
      state.refreshing = true;
      state.view = state.view === "adjustments" ? "home" : state.view;
      await loadDashboard(true);
      return;
    }
    if (control.dataset.action === "load-stats") {
      await loadStats(true);
      return;
    }
    if (control.dataset.action === "load-recommendation") {
      await loadRecommendation();
      return;
    }
    if (control.dataset.action === "toggle-notifications") {
      await toggleNotifications();
      return;
    }
    if (control.dataset.action === "adjustments") {
      await loadAdjustments();
      return;
    }
    if (control.dataset.action === "back") {
      navigateBack();
    }
  });

  async function refreshOpenCabinet() {
    if (!state.data || state.loading || state.statsLoading || state.adjustmentsLoading ||
        state.aiLoading || state.autoRefreshing || document.visibilityState === "hidden") {
      return;
    }
    state.autoRefreshing = true;
    state.autoRefreshError = null;
    try {
      const freshProfile = await requestApi("/api/miniapp/bootstrap");
      state.data = Object.assign({}, state.data, freshProfile);
      const freshStats = await requestApi("/api/miniapp/stats");
      state.data.income = freshStats.income || {};
      state.data.stats = freshStats.stats || {};
      state.data.bonus = freshStats.bonus || {};
      state.data.statsWarnings = freshStats.warnings || [];
      state.statsLoaded = true;
      state.lastDataRefreshAt = Date.now();
    } catch (error) {
      state.autoRefreshError = error;
      console.warn("LUNAPARK Mini App auto-refresh:", error && error.message ? error.message : error);
    } finally {
      state.autoRefreshing = false;
      state.lastDataRefreshAt = Date.now();
      if (state.view === "home" || state.view === "stats" || state.view === "profile") {
        render();
      }
    }
  }

  function scheduleAutoRefresh() {
    window.setInterval(function () {
      if (Date.now() - state.lastDataRefreshAt >= 2 * 60 * 1000) {
        void refreshOpenCabinet();
      }
    }, 30 * 1000);
    document.addEventListener("visibilitychange", function () {
      if (document.visibilityState === "visible" &&
          Date.now() - state.lastDataRefreshAt >= 2 * 60 * 1000) {
        void refreshOpenCabinet();
      }
    });
  }

  if (tg && tg.onEvent) {
    tg.onEvent("themeChanged", applyDarkTheme);
    if (tg.BackButton) {
      tg.BackButton.onClick(navigateBack);
    }
  }
  applyDarkTheme();
  scheduleAutoRefresh();
  loadDashboard();
})();
