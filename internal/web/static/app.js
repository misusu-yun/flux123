(() => {
  "use strict";
  const $ = (s, r = document) => r.querySelector(s);
  const $$ = (s, r = document) => Array.from(r.querySelectorAll(s));
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

  const STATE_META = {
    new: ["未排队", ""],
    queued: ["排队中", "info"],
    slow_wait: ["低速等待", "warn"],
    submitting: ["提交中", "info"],
    downloading: ["下载中", "info"],
    done: ["已完成", "ok"],
    failed: ["失败", "err"],
    cancelled: ["已取消", ""],
    removed: ["任务已删", "warn"],
    ignored: ["已忽略", ""],
  };

  const PAN_STATUS_META = {
    idle: ["空闲", "ok"],
    running: ["下载中", "info"],
    breaker: ["限流冷却", "warn"],
    space_low: ["空间不足", "warn"],
    unauthorized: ["未登录", "err"],
    error: ["异常", "err"],
    paused: ["已暂停", ""],
  };

  const SCAN_STATUS_TEXT = {
    idle: "未扫描",
    running: "扫描中",
    paused: "已暂停",
    done: "已完成",
  };

  let activeTab = (location.hash || "#dashboard").slice(1) || "dashboard";
  let lastState = null;
  let libState = { page: 1, pageSize: 50, total: 0 };
  let facetsLoaded = false;
  let qrTimer = null;

  function stateBadge(state) {
    const [label, cls] = STATE_META[state] || [state || "-", ""];
    return `<span class="badge${cls ? " " + cls : ""}">${esc(label)}</span>`;
  }

  function fmtSize(bytes) {
    const n = Number(bytes);
    if (!n || !isFinite(n)) return "0 B";
    const u = ["B", "KB", "MB", "GB", "TB"];
    let i = 0, v = n;
    while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
    return `${v.toFixed(v >= 100 || i === 0 ? 0 : v >= 10 ? 1 : 2)} ${u[i]}`;
  }
  function fmtSpeed(b) { return Number(b) > 0 ? `${fmtSize(b)}/s` : "0 B/s"; }
  function fmtTime(ts) { return ts ? new Date(ts * 1000).toLocaleString("zh-CN", { hour12: false }) : "-"; }

  function avatarHtml(src, name, mini = false) {
    const init = esc((String(name || "?").trim()[0] || "?").toUpperCase());
    const img = src ? `<img src="${esc(src)}" alt="" referrerpolicy="no-referrer" onerror="this.remove()">` : "";
    return `<span class="avatar${mini ? " mini" : ""}">${init}${img}</span>`;
  }

  async function api(path, method = "GET", body) {
    const opts = { method, headers: {} };
    if (body !== undefined) {
      opts.headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(body);
    }
    const r = await fetch(path, opts);
    let data = null;
    try { data = await r.json(); } catch (e) {}
    if (!r.ok) throw new Error((data && data.detail) || `请求失败 (${r.status})`);
    return data;
  }

  let toastTimer = null;
  function toast(msg, kind = "info") {
    const el = $("#toast");
    el.textContent = msg;
    el.className = `toast ${kind}`;
    el.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { el.hidden = true; }, kind === "info" ? 3200 : 5200);
  }
  async function run(fn, okMsg) {
    try {
      const res = await fn();
      if (okMsg) toast(okMsg, "ok");
      return res;
    } catch (e) {
      toast(e.message || String(e), "error");
      return null;
    }
  }

  // ---------- 导航与主题 ----------
  function switchTab(tab) {
    if (!$(`#view-${tab}`)) tab = "dashboard";
    activeTab = tab;
    location.hash = tab;
    $$(".seg-nav button").forEach((b) => b.classList.toggle("active", b.dataset.tab === tab));
    $$(".view").forEach((v) => v.classList.toggle("active", v.id === `view-${tab}`));
    if (tab === "library") {
      if (!facetsLoaded) loadFacets();
      loadLibrary();
    }
    if (tab === "failures") loadFailures();
    if (tab === "logs") loadLogs();
    if (tab === "settings") loadSettings();
  }
  $$(".seg-nav button, .brand").forEach((el) => {
    el.addEventListener("click", (e) => {
      e.preventDefault();
      if (el.dataset.tab) switchTab(el.dataset.tab);
    });
  });
  $$("[data-jump-tab]").forEach((el) => {
    el.addEventListener("click", () => switchTab(el.dataset.jumpTab));
  });

  $("#theme-toggle").addEventListener("click", () => {
    const next = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
    document.documentElement.dataset.theme = next;
    try { localStorage.setItem("flux123_theme", next); } catch (e) {}
  });

  try {
    if (localStorage.getItem("flux123_privacy") === "1") document.body.classList.add("privacy-blur");
  } catch (e) {}
  $("#privacy-toggle").addEventListener("click", () => {
    const on = document.body.classList.toggle("privacy-blur");
    try { localStorage.setItem("flux123_privacy", on ? "1" : "0"); } catch (e) {}
  });

  // ---------- 弹窗 ----------
  function openModal(title, html) {
    $("#modal-title").textContent = title;
    $("#modal-body").innerHTML = html;
    $("#modal-backdrop").hidden = false;
  }
  function closeModal() {
    clearInterval(qrTimer);
    $("#modal-backdrop").hidden = true;
    $("#modal-body").innerHTML = "";
  }
  $("#modal-close").addEventListener("click", closeModal);
  $("#modal-backdrop").addEventListener("click", (e) => { if (e.target === $("#modal-backdrop")) closeModal(); });

  // ---------- 渲染 State ----------
  function renderState(s) {
    lastState = s;
    const c = s.counts || {};
    const failed = c.failed || 0;
    const fb = $("#nav-failed");
    fb.textContent = failed ? String(failed) : "";
    fb.hidden = !failed;

    const alertsBox = $("#alerts");
    const alerts = s.alerts || [];
    alertsBox.innerHTML = alerts.map((a) => `<div class="alert ${esc(a.level)}"><span>${esc(a.text)}</span></div>`).join("");
    alertsBox.hidden = !alerts.length;

    const tg = s.tg || {};
    const tgDot = tg.state === "running" ? "ok" : (tg.state === "starting" ? "warn" : "err");
    const tgAv = tg.user && tg.user.has_avatar ? avatarHtml("/api/avatars/tg_user.jpg", tg.user.name, true) : "";
    const panCount = (s.pan_accounts || []).length;
    $("#nav-pills").innerHTML = `
      <span class="status-pill" data-jump="accounts"><i class="dot ${tgDot}"></i>${tgAv}<span class="${tg.user ? "blur-sensitive" : ""}">${tg.user ? esc(tg.user.name) : "TG 未连接"}</span></span>
      <span class="status-pill" data-jump="accounts"><i class="dot ${panCount ? "ok" : "err"}"></i><span>123 账号 ${panCount}</span></span>`;
    $$(".status-pill[data-jump]").forEach((p) => p.addEventListener("click", () => switchTab(p.dataset.jump)));

    renderDashboard(s);
    renderAccounts(s);
    renderQueue(s);
  }

  function renderDashboard(s) {
    const c = s.counts || {};
    const disp = s.dispatcher || {};
    const sources = s.sources || [];
    const pans = s.pan_accounts || [];

    const btn = $("#dash-queue-toggle");
    btn.textContent = s.queue_paused ? "恢复队列" : "暂停队列";
    btn.className = s.queue_paused ? "btn" : "btn primary";

    const overall = disp.overall || {};
    const totalMag = Object.values(c).reduce((a, n) => a + n, 0);
    const activeCnt = (c.downloading || 0) + (c.submitting || 0);
    const accRT = disp.accounts_runtime || {};
    const throttled = Object.values(accRT).some((r) => r.dynamic_interval > 0 || (r.cooldown_until && r.cooldown_until * 1000 > Date.now()));

    const teleItems = [
      `<span class="tele-item">单轮上限 <b>${disp.batch_size || 1}</b> 条</span>`,
      `<span class="tele-item">提交间隔 <b>${Number(disp.submit_interval ?? 0.8).toFixed(1)}s</b>${throttled ? '<span class="badge warn">限流降速中</span>' : ""}</span>`,
      `<span class="tele-item">轮询 <b>${disp.active_poll_sec || 2}s</b></span>`,
      `<span class="tele-item">秒存探测 <b>${disp.fast_probe_sec || 15}s</b></span>`,
      `<span class="tele-item">实时总速 <b>${fmtSpeed(overall.speed)}</b></span>`,
      `<span class="tele-item">本次已提交 <b>${disp.submitted_total || 0}</b> 条</span>`,
    ];
    $("#dash-telemetry").innerHTML = teleItems.join('<i class="tele-sep"></i>');

    const cards = [
      ["快车道 / 低速区", `${c.queued || 0} / ${c.slow_wait || 0}`, `名额占用 ${disp.in_flight || 0}/${disp.cap || 0} · ${pans.length} 个 123 账号`],
      ["正在下载", String(activeCnt), overall.speed > 0 ? `实时总速度 ${fmtSpeed(overall.speed)}` : (s.queue_paused ? "队列已暂停" : "等待或探测秒存中")],
      ["已完成 / 失败", `${c.done || 0} / ${c.failed || 0}`, `总入库 ${totalMag} 条磁力`],
      ["监听频道", String(sources.length), `${sources.filter((x) => x.enabled).length} 个启用中 · ${sources.filter((x) => x.scan_status === "running").length} 个扫描中`],
    ];
    $("#stat-cards").innerHTML = cards.map(([k, v, sub]) => `
      <div class="stat-card"><div class="k">${esc(k)}</div><div class="v">${esc(v)}</div><div class="s">${esc(sub)}</div></div>`).join("");

    const activeItems = s.active || [];
    const activeBadge = $("#active-count");
    activeBadge.textContent = String(activeItems.length);
    activeBadge.hidden = !activeItems.length;
    $("#overall").textContent = overall.speed > 0 ? fmtSpeed(overall.speed) : (activeItems.length ? "探测中" : "");
    $("#active-list").innerHTML = activeItems.length ? activeItems.map((m) => `
      <div class="row">
        <div class="grow" title="${esc(m.title)}">${esc(m.title || m.info_hash)}</div>
        <div class="row-meta">
          ${m.slow_lane ? '<span class="badge warn">低速攻坚</span>' : '<span class="badge info">秒存探测</span>'}
          ${m.pan_nickname ? `<span class="badge">${esc(m.pan_nickname)}</span>` : ""}
          <span class="progress"><i style="width:${Math.min(100, Number(m.progress) || 0)}%"></i></span>
          <span class="row-stat">${Number(m.progress || 0).toFixed(0)}% · ${fmtSpeed(m.speed)}</span>
        </div>
      </div>`).join("") : `<div class="empty-box">当前没有下载中的任务</div>`;

    const upcomingItems = s.upcoming || [];
    const upBadge = $("#upcoming-count");
    upBadge.textContent = String(c.queued || 0);
    upBadge.hidden = !(c.queued > 0);
    $("#upcoming-list").innerHTML = upcomingItems.length ? upcomingItems.map((m) => `
      <div class="row">
        <div class="grow" title="${esc(m.title)}">${m.pinned ? '<span class="badge info">置顶</span> ' : ""}${esc(m.title)}</div>
        <div class="row-meta">
          ${m.source_title ? `<span class="badge">${esc(m.source_title)}</span>` : ""}
          <span class="row-size">${fmtSize(m.size_bytes)}</span>
        </div>
      </div>`).join("") : `<div class="empty-box">队列为空</div>`;

    $("#recent-list").innerHTML = (s.recent_done || []).length ? s.recent_done.map((m) => `
      <div class="row">
        <div class="grow" title="${esc(m.title)}">${esc(m.title)}</div>
        <div class="row-meta"><span class="muted mono-num">${fmtTime(m.finished_at)}</span></div>
      </div>`).join("") : `<div class="empty-box">暂无完成记录</div>`;

    $("#events-list").innerHTML = (s.events || []).map((e) => `
      <div class="ev ${esc(e.level)}"><i class="ev-dot"></i><span class="t">${fmtTime(e.ts)}</span><span class="m">${esc(e.message)}</span></div>`).join("") || `<div class="empty-box">暂无动态</div>`;
  }

  // ---------- 账号与频道（三栏分组卡片） ----------
  function renderAccounts(s) {
    const tg = s.tg || {};
    const sources = s.sources || [];
    const pans = s.pan_accounts || [];

    const tgPill = $("#lane-tg-count");
    tgPill.textContent = tg.authorized ? "在线" : "未连接";
    tgPill.hidden = false;
    $("#lane-src-count").textContent = String(sources.length);
    $("#lane-pan-count").textContent = String(pans.length);

    const tgGrid = $("#tg-account-grid");
    if (tg.authorized && tg.user) {
      const u = tg.user;
      tgGrid.innerHTML = `
        <div class="acc-card">
          <div class="acc-top">
            ${avatarHtml(u.has_avatar ? "/api/avatars/tg_user.jpg" : "", u.name)}
            <div class="acc-meta">
              <div class="acc-name"><span class="blur-sensitive">${esc(u.name)}</span> <span class="badge ok">已连接</span></div>
              <div class="acc-sub blur-sensitive">${u.username ? "@" + esc(u.username) : "ID " + esc(u.id)}</div>
            </div>
          </div>
          <div class="acc-actions">
            <button type="button" class="btn small" id="tg-test-btn">测试连接</button>
            <button type="button" class="btn small" id="tg-reconfig-btn">修改配置</button>
          </div>
        </div>`;
      $("#tg-test-btn").onclick = () => run(async () => { await api("/api/tg/test", "POST", {}); await refreshState(); }, "Telegram 连接正常");
      $("#tg-reconfig-btn").onclick = openTGModal;
    } else {
      tgGrid.innerHTML = `
        <div class="acc-card add-card" id="tg-add-card">
          <div class="plus-circle"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M12 5v14M5 12h14"/></svg></div>
          <div style="font-weight:600;color:var(--text)">${tg.configured ? "继续登录 Telegram" : "连接 Telegram 账号"}</div>
          <div class="muted">${tg.error ? esc(tg.error) : "点击弹出配置与验证码登录"}</div>
        </div>`;
      $("#tg-add-card").onclick = openTGModal;
    }

    // 频道/群组卡片
    const panOptions = (selected) => `<option value="0"${selected === 0 ? " selected" : ""}>全局池自动分配</option>` +
      pans.map((p) => `<option value="${p.id}"${selected === p.id ? " selected" : ""}>指定：${esc(p.nickname || ("UID " + p.uid))}</option>`).join("");

    const srcGrid = $("#sources-grid");
    const srcCards = sources.map((src) => {
      const scanRunning = src.scan_status === "running";
      const scanDone = src.scan_status === "done";
      const scanText = SCAN_STATUS_TEXT[src.scan_status] || src.scan_status || "未扫描";
      return `
        <div class="acc-card" data-source-id="${src.id}">
          <div class="acc-top">
            ${avatarHtml(src.avatar_url, src.title)}
            <div class="acc-meta">
              <div class="acc-name blur-sensitive">${esc(src.title)}</div>
              <div class="acc-sub"><span class="blur-sensitive">${src.username ? "@" + esc(src.username) : src.peer_type}</span> · 水位 #${src.last_seen_msg_id}</div>
            </div>
            <span class="badge ${src.enabled ? "ok" : ""}">${src.enabled ? "监听中" : "已暂停"}</span>
          </div>
          <div class="cap-box">
            <div class="cap-row"><span>历史扫描 · ${esc(scanText)}</span><span>${Number(src.scan_progress || 0).toFixed(1)}% · 入库 ${src.scan_found}</span></div>
            <div class="cap-bar"><i style="width:${Math.min(100, Number(src.scan_progress) || 0)}%"></i></div>
          </div>
          ${src.scan_note ? `<div class="acc-note">${esc(src.scan_note)}</div>` : ""}
          <div class="acc-controls">
            <select data-act="bind-pan" title="下载目标 123 账号">${panOptions(src.target_pan_id)}</select>
          </div>
          <div class="acc-actions">
            <button type="button" class="btn small" data-act="toggle-src">${src.enabled ? "暂停" : "启用"}</button>
            ${!scanDone ? `<button type="button" class="btn small primary" data-act="${scanRunning ? "pause-scan" : "start-scan"}">${scanRunning ? "暂停扫描" : "全量扫描"}</button>` : ""}
            <button type="button" class="btn small danger" data-act="del-src">移除</button>
          </div>
        </div>`;
    }).join("");

    srcGrid.innerHTML = srcCards + `
      <div class="acc-card add-card" id="source-add-card">
        <div class="plus-circle"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M12 5v14M5 12h14"/></svg></div>
        <div style="font-weight:600;color:var(--text)">添加频道 / 群组</div>
        <div class="muted">从你的 TG 列表搜索或通过邀请链接添加</div>
      </div>`;

    $("#source-add-card").onclick = openSourceModal;
    $$("[data-source-id]", srcGrid).forEach((card) => {
      const id = Number(card.dataset.sourceId);
      const src = sources.find((x) => x.id === id);
      card.querySelector('select[data-act="bind-pan"]').onchange = (e) => run(async () => {
        await api(`/api/sources/${id}`, "PATCH", { target_pan_id: Number(e.target.value) });
        await refreshState();
      }, "分发目标已更新");
      card.addEventListener("click", (e) => {
        const btn = e.target.closest("button[data-act]");
        if (!btn) return;
        const act = btn.dataset.act;
        if (act === "toggle-src") run(async () => { await api(`/api/sources/${id}`, "PATCH", { enabled: !src.enabled }); await refreshState(); });
        else if (act === "start-scan") run(async () => { await api(`/api/sources/${id}/scan/start`, "POST", {}); await refreshState(); }, "已启动全量扫描");
        else if (act === "pause-scan") run(async () => { await api(`/api/sources/${id}/scan/pause`, "POST", {}); await refreshState(); }, "已暂停扫描");
        else if (act === "del-src") {
          if (!confirm(`确定移除监听「${src.title}」？已入库磁力保留。`)) return;
          run(async () => { await api(`/api/sources/${id}`, "DELETE"); await refreshState(); }, "已移除");
        }
      });
    });

    // 123 云盘账号卡片
    const panGrid = $("#pan-accounts-grid");
    const panCards = pans.map((p) => {
      const pct = p.space_total > 0 ? Math.min(100, (p.space_used / p.space_total) * 100) : 0;
      const [stLabel, stCls] = !p.enabled ? ["已停用", ""] : (PAN_STATUS_META[p.status] || [p.status || "未知", ""]);
      const rt = (s.dispatcher && s.dispatcher.accounts_runtime && s.dispatcher.accounts_runtime[p.id]) || {};
      const coolLeft = rt.cooldown_until ? Math.max(0, Math.ceil(rt.cooldown_until - Date.now() / 1000)) : 0;
      const extraMeta = [
        `UID ${esc(p.uid)}`,
        `名额 ${p.in_flight}/${p.cap}`,
        p.foreign_running > 0 ? `外部 ${p.foreign_running}` : "",
        p.speed > 0 ? fmtSpeed(p.speed) : "",
      ].filter(Boolean).join(" · ");
      const noteText = coolLeft > 0 ? `限流自适应冷却中（剩余 ${coolLeft}s）` : p.last_error;
      const noteErr = (p.status === "unauthorized" || p.status === "error") && !coolLeft;
      return `
        <div class="acc-card" data-pan-id="${p.id}">
          <div class="acc-top">
            ${avatarHtml(p.avatar, p.nickname || "123")}
            <div class="acc-meta">
              <div class="acc-name"><span class="blur-sensitive">${esc(p.nickname || ("UID " + p.uid))}</span> ${p.vip ? '<span class="badge warn">VIP</span>' : ""}</div>
              <div class="acc-sub blur-sensitive">${extraMeta}</div>
            </div>
            <span class="badge ${stCls}">${esc(stLabel)}</span>
          </div>
          <div class="cap-box">
            <div class="cap-row"><span>已用 ${fmtSize(p.space_used)} / ${fmtSize(p.space_total)}</span><span>剩 ${fmtSize(p.free_bytes)}</span></div>
            <div class="cap-bar"><i style="width:${pct.toFixed(1)}%"></i></div>
          </div>
          ${noteText ? `<div class="acc-note${noteErr ? " err" : ""}">${esc(noteText)}</div>` : ""}
          <div class="acc-actions">
            <button type="button" class="btn small" data-act="test-pan">刷新容量</button>
            ${(p.status === "breaker" || coolLeft > 0) ? '<button type="button" class="btn small primary" data-act="reset-breaker">解除冷却</button>' : ""}
            <button type="button" class="btn small" data-act="toggle-pan">${p.enabled ? "停用" : "启用"}</button>
            <button type="button" class="btn small danger" data-act="del-pan">移除</button>
          </div>
        </div>`;
    }).join("");

    panGrid.innerHTML = panCards + `
      <div class="acc-card add-card" id="pan-add-card">
        <div class="plus-circle"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M12 5v14M5 12h14"/></svg></div>
        <div style="font-weight:600;color:var(--text)">添加 123 云盘账号</div>
        <div class="muted">扫码、账密或 Token 登录，支持多账号容量负载均衡</div>
      </div>`;

    $("#pan-add-card").onclick = openPanModal;
    $$("[data-pan-id]", panGrid).forEach((card) => {
      const id = Number(card.dataset.panId);
      const p = pans.find((x) => x.id === id);
      card.addEventListener("click", (e) => {
        const btn = e.target.closest("button[data-act]");
        if (!btn) return;
        const act = btn.dataset.act;
        if (act === "test-pan") run(async () => { await api(`/api/pan/${id}/test`, "POST", {}); await refreshState(); }, "已刷新账号信息与容量");
        else if (act === "reset-breaker") run(async () => { await api(`/api/pan/${id}/reset-breaker`, "POST", {}); await refreshState(); }, "已解除熔断冷却，恢复调度");
        else if (act === "toggle-pan") run(async () => { await api(`/api/pan/${id}`, "PATCH", { enabled: !p.enabled }); await refreshState(); });
        else if (act === "del-pan") {
          if (!confirm(`确定移除 123 账号「${p.nickname || p.uid}」？`)) return;
          run(async () => { await api(`/api/pan/${id}`, "DELETE"); await refreshState(); }, "已移除");
        }
      });
    });

    // 同步磁力库频道下拉框
    const sel = $("#lib-source-select");
    if (sel) {
      const cur = sel.value;
      sel.innerHTML = `<option value="">全部</option>` + sources.map((x) => `<option value="${x.id}">${esc(x.title)}</option>`).join("");
      sel.value = cur;
    }
  }

  // ---------- 弹窗：TG 登录 ----------
  async function openTGModal() {
    const cfg = await api("/api/settings");
    openModal("连接 Telegram 账号", `
      <form id="m-tg-cfg">
        <label class="field">API ID <input name="tg_api_id" type="number" value="${esc(cfg.tg_api_id || "")}" placeholder="在 my.telegram.org 申请"></label>
        <label class="field">API Hash <input name="tg_api_hash" type="password" placeholder="${cfg.tg_api_hash && cfg.tg_api_hash.set ? "已设置 " + esc(cfg.tg_api_hash.preview) + "，留空不改" : "填写 API Hash"}"></label>
        <label class="field">代理地址（可选） <input name="tg_proxy" value="${esc(cfg.tg_proxy || "")}" placeholder="socks5://127.0.0.1:7890"></label>
        <label class="field">手机号（带区号） <input name="tg_phone" value="${esc(cfg.tg_phone || "")}" placeholder="+8613800138000"></label>
        <div class="toolbar">
          <button type="submit" class="btn primary">保存配置</button>
          <button type="button" id="m-tg-send" class="btn">发送验证码</button>
        </div>
      </form>
      <div class="field">
        <span>验证码</span>
        <div class="toolbar" style="margin:0">
          <input id="m-tg-code" placeholder="输入收到的验证码" style="flex:1">
          <button type="button" id="m-tg-submit-code" class="btn primary">提交登录</button>
        </div>
      </div>
      <div id="m-tg-2fa" class="field" hidden>
        <span>两步验证密码</span>
        <div class="toolbar" style="margin:0">
          <input id="m-tg-pw" type="password" placeholder="输入两步验证密码" style="flex:1">
          <button type="button" id="m-tg-submit-pw" class="btn primary">确认</button>
        </div>
      </div>
    `);
    $("#m-tg-cfg").onsubmit = (e) => {
      e.preventDefault();
      const f = e.target;
      run(async () => {
        await api("/api/tg/config", "POST", {
          tg_api_id: Number(f.tg_api_id.value) || 0,
          tg_api_hash: f.tg_api_hash.value.trim(),
          tg_proxy: f.tg_proxy.value.trim(),
          tg_phone: f.tg_phone.value.trim(),
        });
        await refreshState();
      }, "配置已保存，正在连接 Telegram");
    };
    $("#m-tg-send").onclick = () => run(async () => {
      const f = $("#m-tg-cfg");
      await api("/api/tg/config", "POST", {
        tg_api_id: Number(f.tg_api_id.value) || 0,
        tg_api_hash: f.tg_api_hash.value.trim(),
        tg_proxy: f.tg_proxy.value.trim(),
        tg_phone: f.tg_phone.value.trim(),
      });
      const r = await api("/api/tg/send-code", "POST", { phone: f.tg_phone.value.trim() });
      if (r.result === "already") {
        toast("账号已登录", "ok");
        closeModal();
        await refreshState();
      } else {
        toast("验证码已发送到 Telegram App", "ok");
      }
    });
    $("#m-tg-submit-code").onclick = () => run(async () => {
      const r = await api("/api/tg/submit-code", "POST", { code: $("#m-tg-code").value.trim() });
      if (r.result === "password_required") {
        $("#m-tg-2fa").hidden = false;
        toast("需要两步验证密码");
      } else {
        toast("Telegram 登录成功", "ok");
        closeModal();
        await refreshState();
      }
    });
    $("#m-tg-submit-pw").onclick = () => run(async () => {
      await api("/api/tg/submit-password", "POST", { password: $("#m-tg-pw").value });
      toast("Telegram 登录成功", "ok");
      closeModal();
      await refreshState();
    });
  }

  // ---------- 弹窗：从列表搜索或邀请链接添加频道/群组 ----------
  async function openSourceModal() {
    openModal("添加频道 / 群组", `
      <label class="field">搜索你已加入的频道或群组
        <input id="m-dlg-search" placeholder="输入名称或 @username 过滤...">
      </label>
      <div id="m-dlg-list" class="dialog-list"><div class="empty-box">正在加载你的 Telegram 群组列表...</div></div>
      <div class="field" style="border-top:1px solid var(--line);padding-top:12px">
        <span>或通过 @username / 私有邀请链接加入</span>
        <div class="toolbar" style="margin:0">
          <input id="m-dlg-join" placeholder="@MikananiRSS 或 https://t.me/+xxxx" style="flex:1">
          <button type="button" id="m-dlg-join-btn" class="btn primary">加入并添加</button>
        </div>
      </div>
    `);

    $("#m-dlg-join-btn").onclick = () => run(async () => {
      await api("/api/sources/join", "POST", { input: $("#m-dlg-join").value.trim() });
      toast("已加入并添加到监听列表", "ok");
      closeModal();
      await refreshState();
    });

    let allDialogs = [];
    function renderDialogs(kw = "") {
      const q = kw.trim().toLowerCase();
      const filtered = allDialogs.filter((d) => !q || d.title.toLowerCase().includes(q) || (d.username || "").toLowerCase().includes(q));
      const box = $("#m-dlg-list");
      if (!filtered.length) {
        box.innerHTML = `<div class="empty-box">没有匹配的频道或群组</div>`;
        return;
      }
      box.innerHTML = filtered.map((d, idx) => `
        <div class="dialog-item">
          <div style="min-width:0;flex:1">
            <div class="d-title">${esc(d.title)}</div>
            <div class="d-sub">${esc(d.kind)} ${d.username ? "· @" + esc(d.username) : ""}</div>
          </div>
          <button type="button" class="btn small ${d.added ? "" : "primary"}" data-idx="${idx}" ${d.added ? "disabled" : ""}>${d.added ? "已添加" : "添加"}</button>
        </div>`).join("");
      $$("button[data-idx]", box).forEach((btn) => {
        btn.onclick = () => {
          const item = filtered[Number(btn.dataset.idx)];
          run(async () => {
            await api("/api/sources/add-dialog", "POST", item);
            item.added = true;
            renderDialogs($("#m-dlg-search").value);
            await refreshState();
          }, `已添加「${item.title}」`);
        };
      });
    }

    try {
      allDialogs = await api("/api/tg/dialogs");
      renderDialogs("");
      $("#m-dlg-search").oninput = (e) => renderDialogs(e.target.value);
    } catch (e) {
      $("#m-dlg-list").innerHTML = `<div class="empty-box">${esc(e.message)}</div>`;
    }
  }

  // ---------- 弹窗：添加 123 云盘账号 ----------
  function openPanModal() {
    openModal("添加 123 云盘账号", `
      <div class="seg-tabs">
        <button type="button" class="active" data-mode="qr">扫码登录</button>
        <button type="button" data-mode="pw">账号密码</button>
        <button type="button" data-mode="tok">粘贴 Token</button>
      </div>
      <div id="pan-tab-qr">
        <div class="qr-wrap" id="m-qr-box"><button type="button" id="m-qr-start" class="btn primary">生成登录二维码</button></div>
        <div class="muted" id="m-qr-status" style="text-align:center">使用 123 云盘 App 扫码确认</div>
      </div>
      <form id="pan-tab-pw" hidden>
        <label class="field">手机号或邮箱 <input name="account" required></label>
        <label class="field">密码 <input name="password" type="password" required></label>
        <label style="display:flex;align-items:center;gap:8px;margin-bottom:14px;font-size:13px">
          <input name="save_password" type="checkbox" checked> 保存密码用于过期后自动重登
        </label>
        <button type="submit" class="btn primary" style="width:100%">登录</button>
      </form>
      <form id="pan-tab-tok" hidden>
        <label class="field">Authorization Token <textarea name="token" rows="3" placeholder="eyJ..." required></textarea></label>
        <button type="submit" class="btn primary" style="width:100%">保存 Token</button>
      </form>
    `);

    $$(".seg-tabs button").forEach((b) => {
      b.onclick = () => {
        clearInterval(qrTimer);
        $$(".seg-tabs button").forEach((x) => x.classList.toggle("active", x === b));
        $("#pan-tab-qr").hidden = b.dataset.mode !== "qr";
        $("#pan-tab-pw").hidden = b.dataset.mode !== "pw";
        $("#pan-tab-tok").hidden = b.dataset.mode !== "tok";
      };
    });

    $("#m-qr-start").onclick = () => run(async () => {
      const r = await api("/api/pan/qr/start", "POST", {});
      $("#m-qr-box").innerHTML = `<img src="${r.svg}" alt="123 二维码">`;
      $("#m-qr-status").textContent = "等待扫码...";
      clearInterval(qrTimer);
      qrTimer = setInterval(async () => {
        try {
          const p = await api("/api/pan/qr/poll");
          $("#m-qr-status").textContent = p.message;
          if (p.status === "success") {
            clearInterval(qrTimer);
            toast("123 云盘添加成功", "ok");
            closeModal();
            await refreshState();
          } else if (["expired", "rejected", "error"].includes(p.status)) {
            clearInterval(qrTimer);
          }
        } catch (err) { clearInterval(qrTimer); }
      }, 2000);
    });

    $("#pan-tab-pw").onsubmit = (e) => {
      e.preventDefault();
      const f = e.target;
      run(async () => {
        await api("/api/pan/password", "POST", { account: f.account.value.trim(), password: f.password.value, remember: true, save_password: f.save_password.checked });
        toast("123 云盘添加成功", "ok");
        closeModal();
        await refreshState();
      });
    };

    $("#pan-tab-tok").onsubmit = (e) => {
      e.preventDefault();
      run(async () => {
        await api("/api/pan/token", "POST", { token: e.target.token.value.trim() });
        toast("Token 已添加", "ok");
        closeModal();
        await refreshState();
      });
    };
  }

  // ---------- 磁力库 ----------
  async function loadFacets() {
    facetsLoaded = true;
    try {
      const [bangumis, subgroups] = await Promise.all([
        api("/api/facets?field=bangumi"),
        api("/api/facets?field=subgroup"),
      ]);
      $("#bangumi-list").innerHTML = (bangumis || []).map((x) => `<option value="${esc(x.value)}">`).join("");
      $("#subgroup-list").innerHTML = (subgroups || []).map((x) => `<option value="${esc(x.value)}">`).join("");
    } catch (e) {}
  }

  async function loadLibrary() {
    const form = $("#lib-filters");
    const q = new URLSearchParams(new FormData(form));
    q.set("page", libState.page);
    q.set("page_size", libState.pageSize);
    for (const [k, v] of [...q.entries()]) if (!v) q.delete(k);

    const data = await api(`/api/magnets?${q}`);
    libState.total = data.total;
    $("#lib-total").textContent = `共 ${data.total} 条`;
    $("#lib-check-all").checked = false;
    const tbody = $("#lib-table tbody");
    tbody.innerHTML = data.items.map((m) => `
      <tr>
        <td class="col-check"><input type="checkbox" data-id="${m.id}"></td>
        <td class="col-center">${stateBadge(m.state)}</td>
        <td class="title"><a href="${esc(m.mikan_url)}" target="_blank" rel="noopener">${esc(m.title)}</a><div class="hash-sub">${esc(m.info_hash)}</div></td>
        <td>${esc(m.source_title || "-")}</td>
        <td>${esc(m.bangumi || "-")}</td>
        <td class="col-right">${fmtSize(m.size_bytes)}</td>
        <td class="col-center">${m.state === "downloading" ? Number(m.progress || 0).toFixed(1) + "%" : (m.state === "done" ? "100%" : "-")}</td>
        <td class="col-actions">
          ${["new", "failed", "cancelled", "removed", "ignored", "slow_wait"].includes(m.state) ? `<button class="btn small primary" data-act="enq" data-id="${m.id}">${m.state === "slow_wait" ? "优先" : "下载"}</button>` : ""}
          ${m.state === "queued" ? `<button class="btn small" data-act="deq" data-id="${m.id}">移出</button>` : ""}
        </td>
      </tr>`).join("") || `<tr><td colspan="8"><div class="empty-box">暂无磁力记录</div></td></tr>`;
    const totalPages = Math.max(1, Math.ceil(data.total / libState.pageSize));
    $("#lib-page-info").textContent = `第 ${libState.page} / ${totalPages} 页`;
    $("#lib-prev").disabled = libState.page <= 1;
    $("#lib-next").disabled = libState.page >= totalPages;
  }

  $("#lib-filters").onsubmit = (e) => { e.preventDefault(); libState.page = 1; loadLibrary(); };
  $("#lib-reset").onclick = () => { $("#lib-filters").reset(); libState.page = 1; loadLibrary(); };
  $("#lib-prev").onclick = () => { if (libState.page > 1) { libState.page--; loadLibrary(); } };
  $("#lib-next").onclick = () => { if (libState.page < Math.ceil(libState.total / libState.pageSize)) { libState.page++; loadLibrary(); } };
  $("#lib-check-all").onchange = (e) => $$("#lib-table tbody input[type=checkbox]").forEach((c) => { c.checked = e.target.checked; });
  $("#lib-table tbody").onclick = (e) => {
    const b = e.target.closest("button[data-act]");
    if (!b) return;
    const id = Number(b.dataset.id);
    if (b.dataset.act === "enq") run(async () => { await api("/api/magnets/enqueue", "POST", { ids: [id] }); await loadLibrary(); }, "已加入快车道队列");
    if (b.dataset.act === "deq") run(async () => { await api("/api/magnets/dequeue", "POST", { ids: [id] }); await loadLibrary(); }, "已移出队列");
  };
  const selectedLibIDs = () => $$("#lib-table tbody input[type=checkbox]:checked").map((c) => Number(c.dataset.id));
  $("#bulk-enqueue").onclick = () => { const ids = selectedLibIDs(); if (!ids.length) return toast("先勾选条目"); run(async () => { const r = await api("/api/magnets/enqueue", "POST", { ids }); toast(`已入队 ${r.updated} 条`, "ok"); await loadLibrary(); }); };
  $("#bulk-dequeue").onclick = () => { const ids = selectedLibIDs(); if (!ids.length) return toast("先勾选条目"); run(async () => { const r = await api("/api/magnets/dequeue", "POST", { ids }); toast(`已移出 ${r.updated} 条`, "ok"); await loadLibrary(); }); };
  $("#bulk-ignore").onclick = () => { const ids = selectedLibIDs(); if (!ids.length) return toast("先勾选条目"); run(async () => { const r = await api("/api/magnets/ignore", "POST", { ids }); toast(`已忽略 ${r.updated} 条`, "ok"); await loadLibrary(); }); };
  $("#filter-enqueue").onclick = () => {
    const filter = {};
    for (const [k, v] of new FormData($("#lib-filters")).entries()) if (v) filter[k] = v;
    if (!confirm(`确定将当前筛选下的 ${libState.total} 条全部加入下载队列？`)) return;
    run(async () => { const r = await api("/api/magnets/enqueue", "POST", { all: true, filter }); toast(`已加入队列 ${r.updated} 条`, "ok"); await loadLibrary(); });
  };

  // ---------- 队列 ----------
  function renderQueue(s) {
    const c = s.counts || {};
    const overall = (s.dispatcher && s.dispatcher.overall) || {};
    const activeItems = s.active || [];

    const qToggle = $("#queue-toggle");
    qToggle.textContent = s.queue_paused ? "恢复队列" : "暂停队列";
    qToggle.className = s.queue_paused ? "btn" : "btn primary";

    const qActBadge = $("#q-active-count");
    qActBadge.textContent = String(activeItems.length);
    qActBadge.hidden = !activeItems.length;
    $("#q-active-speed").textContent = overall.speed > 0 ? fmtSpeed(overall.speed) : "";

    const qCountBadge = $("#q-count");
    qCountBadge.textContent = String(c.queued || 0);
    qCountBadge.hidden = !(c.queued > 0);

    const qSlowBadge = $("#q-slow-count");
    qSlowBadge.textContent = String(c.slow_wait || 0);
    qSlowBadge.hidden = !(c.slow_wait > 0);

    $("#q-active").innerHTML = activeItems.length ? activeItems.map((m) => `
      <div class="row">
        <div class="grow" title="${esc(m.title)}">${esc(m.title)}</div>
        <div class="row-meta">
          ${m.slow_lane ? '<span class="badge warn">低速攻坚</span>' : '<span class="badge info">秒存探测</span>'}
          ${m.pan_nickname ? `<span class="badge">${esc(m.pan_nickname)}</span>` : ""}
          <span class="progress"><i style="width:${Math.min(100, Number(m.progress) || 0)}%"></i></span>
          <span class="row-stat">${Number(m.progress || 0).toFixed(0)}% · ${fmtSpeed(m.speed)}</span>
          <button type="button" class="btn small danger" data-cancel="${m.id}">取消</button>
        </div>
      </div>`).join("") : `<div class="empty-box">暂无下载中任务</div>`;

    $("#q-queued").innerHTML = (s.upcoming || []).length ? s.upcoming.map((m) => `
      <div class="row">
        <div class="grow" title="${esc(m.title)}">${m.pinned ? '<span class="badge info">置顶</span> ' : ""}${esc(m.title)}</div>
        <div class="row-meta">
          ${m.source_title ? `<span class="badge">${esc(m.source_title)}</span>` : ""}
          <span class="row-size">${fmtSize(m.size_bytes)}</span>
          <button type="button" class="btn small" data-pin="${m.id}" data-pinned="${m.pinned ? "1" : "0"}">${m.pinned ? "取消置顶" : "置顶"}</button>
          <button type="button" class="btn small danger" data-cancel="${m.id}">取消</button>
        </div>
      </div>`).join("") : `<div class="empty-box">快车道队列为空</div>`;

    $("#q-slow").innerHTML = (s.slow_wait || []).length ? s.slow_wait.map((m) => `
      <div class="row">
        <div class="grow" title="${esc(m.title)}">${m.pinned ? '<span class="badge info">置顶</span> ' : ""}${esc(m.title)}</div>
        <div class="row-meta">
          ${m.source_title ? `<span class="badge">${esc(m.source_title)}</span>` : ""}
          <span class="row-size">${fmtSize(m.size_bytes)}</span>
          <button type="button" class="btn small" data-pin="${m.id}" data-pinned="${m.pinned ? "1" : "0"}">${m.pinned ? "取消置顶" : "置顶"}</button>
          <button type="button" class="btn small danger" data-cancel="${m.id}">取消</button>
        </div>
      </div>`).join("") : `<div class="empty-box">低速等待区为空</div>`;

    $$("[data-pin]", $("#view-queue")).forEach((b) => {
      b.onclick = () => {
        const nextPinned = b.dataset.pinned !== "1";
        run(async () => {
          await api(`/api/magnets/${b.dataset.pin}/pin`, "POST", { pinned: nextPinned });
          await refreshState();
        }, nextPinned ? "已置顶" : "已取消置顶");
      };
    });
    $$("[data-cancel]", $("#view-queue")).forEach((b) => {
      b.onclick = () => { if (confirm("取消此任务？")) run(async () => { await api(`/api/magnets/${b.dataset.cancel}/cancel`, "POST", {}); await refreshState(); }, "已取消"); };
    });
  }

  // ---------- 失败 ----------
  async function loadFailures() {
    const data = await api("/api/magnets?state=failed&page_size=100");
    $("#fail-table tbody").innerHTML = data.items.map((m) => `
      <tr>
        <td class="title">${esc(m.title)}</td>
        <td>${esc(m.fail_reason || m.last_error || "-")}</td>
        <td class="col-center">${m.attempts || 0}</td>
        <td class="col-actions">
          <button type="button" class="btn small primary" data-f-retry="${m.id}">重试</button>
          <button type="button" class="btn small" data-f-ign="${m.id}">忽略</button>
          ${m.task_id > 0 ? `<button type="button" class="btn small danger" data-f-del="${m.id}">清理记录</button>` : ""}
        </td>
      </tr>`).join("") || `<tr><td colspan="4"><div class="empty-box">没有失败的任务</div></td></tr>`;
    $$("[data-f-retry]").forEach((b) => b.onclick = () => run(async () => { await api("/api/magnets/enqueue", "POST", { ids: [Number(b.dataset.fRetry)] }); await loadFailures(); }, "已重新入队"));
    $$("[data-f-ign]").forEach((b) => b.onclick = () => run(async () => { await api("/api/magnets/ignore", "POST", { ids: [Number(b.dataset.fIgn)] }); await loadFailures(); }, "已忽略"));
    $$("[data-f-del]").forEach((b) => b.onclick = () => run(async () => { await api(`/api/magnets/${Number(b.dataset.fDel)}/delete-task`, "POST", {}); await loadFailures(); }, "已清理 123 任务记录"));
  }
  $("#fail-retry-all").onclick = () => run(async () => { await api("/api/magnets/enqueue", "POST", { all: true, filter: { state: "failed" } }); await loadFailures(); }, "已全部重试");
  $("#fail-ignore-all").onclick = () => run(async () => { await api("/api/magnets/ignore", "POST", { all: true, filter: { state: "failed" } }); await loadFailures(); }, "已全部忽略");

  // ---------- 日志窗口 ----------
  async function loadLogs() {
    const level = $("#log-level").value;
    const data = await api(`/api/logs?limit=250${level ? "&level=" + encodeURIComponent(level) : ""}`);
    const evs = data.events || [];
    const rts = (data.runtime || []).slice().reverse();
    $("#log-events-count").textContent = `${evs.length} 条`;
    $("#log-runtime-count").textContent = `${rts.length} 行`;
    $("#log-events").innerHTML = evs.length ? evs.map((e) => `
      <div class="log-line ${esc(e.level)}"><span class="log-ts">${fmtTime(e.ts)}</span>[${esc(e.level)}/${esc(e.kind)}] ${esc(e.message)}</div>`).join("") : `<div class="muted">暂无日志</div>`;
    $("#log-runtime").textContent = rts.join("\n") || "暂无输出";
  }
  $("#log-refresh").onclick = loadLogs;
  $("#log-level").onchange = loadLogs;

  // ---------- 策略设置 ----------
  const POLICY_NUMS = ["submit_batch_size", "submit_interval_sec", "active_poll_sec", "fast_probe_sec", "slow_concurrency", "slow_stall_min", "max_in_flight", "max_retries", "stall_hours", "min_free_gb", "breaker_failures", "breaker_cooldown_min", "scan_batch_interval_sec", "reconcile_interval_sec"];
  async function loadSettings() {
    const cfg = await api("/api/settings");
    const f = $("#policy-form");
    f.realtime_auto_download.checked = !!cfg.realtime_auto_download;
    f.fast_probe_enabled.checked = !!cfg.fast_probe_enabled;
    for (const k of POLICY_NUMS) {
      f[k].value = cfg[k];
    }
  }
  $("#policy-form").onsubmit = (e) => {
    e.preventDefault();
    const f = e.target;
    const body = { realtime_auto_download: f.realtime_auto_download.checked, fast_probe_enabled: f.fast_probe_enabled.checked };
    for (const k of POLICY_NUMS) {
      body[k] = Number(f[k].value);
    }
    run(async () => { await api("/api/settings", "PUT", body); }, "策略已保存");
  };

  // ---------- 总览/队列按钮 ----------
  const toggleQueue = () => {
    const paused = lastState && lastState.queue_paused;
    run(async () => { await api(paused ? "/api/queue/resume" : "/api/queue/pause", "POST", {}); await refreshState(); }, paused ? "队列已恢复" : "队列已暂停");
  };
  $("#dash-queue-toggle").onclick = toggleQueue;
  $("#queue-toggle").onclick = toggleQueue;
  $("#dash-tick").onclick = () => run(async () => { await api("/api/dispatcher/tick", "POST", {}); await refreshState(); }, "调度完成");

  async function refreshState() {
    try {
      renderState(await api("/api/state"));
      if (activeTab === "logs") await loadLogs();
    } catch (e) {}
  }

  switchTab(activeTab);
  refreshState();
  setInterval(refreshState, 3500);
})();
