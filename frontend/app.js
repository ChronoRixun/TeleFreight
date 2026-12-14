(() => {
  "use strict";

  const state = {
    snapshot: null,
    selectedJobId: null,
    renderedJobKey: null,
    composerMode: "presplit",
    lastScan: null,
    channels: [],
    fsPath: "",
    fsParent: null,
    // Which input the folder browser fills, and whether files can be picked too.
    fsTarget: { inputId: "jobSourcePath", dirsOnly: false },
    ws: null,
    events: [],
    dl: {
      chatId: null,
      files: [],
      selected: new Map(), // message_id -> file
      nextOffsetId: null,
    },
    view: "transfers",
    rel: { repos: [], status: null, editingId: null, channels: [], exploring: null, link: null },
    bun: null,
  };

  // Translations (frontend/i18n.js). Named tr/trn because `t` is used for telemetry below.
  const I18N = window.TF_I18N;
  const tr = I18N.t;
  const trn = I18N.tn;
  const statusLabel = (s) => tr(`status.${s}`);
  const partLabel = (s) => tr(`part.${s}`);

  // The server names the Saved Messages chat in English; show it in the current language.
  const chatTitle = (ch) => (ch.kind === "saved" ? tr("composer.savedMessages") : ch.title);

  const isDownload = (job) => job && job.mode === "download";
  // Download parts use their own states; reuse the upload colours for them.
  const PART_CSS = { downloading: "uploading", saved: "posted" };

  const $ = (id) => document.getElementById(id);

  function fmtBytes(n) {
    const v = Number(n || 0);
    const units = ["B", "KiB", "MiB", "GiB", "TiB"];
    let x = v;
    for (const u of units) {
      if (Math.abs(x) < 1024 || u === "TiB") {
        return u === "B" ? `${Math.round(x)} B` : `${x.toFixed(2)} ${u}`;
      }
      x /= 1024;
    }
    return `${x.toFixed(2)} TiB`;
  }

  function fmtEta(sec) {
    if (sec === null || sec === undefined || !isFinite(sec)) return "—";
    const s = Math.max(0, Math.round(sec));
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    const r = s % 60;
    if (h > 0) return `${h}h ${String(m).padStart(2, "0")}m`;
    if (m > 0) return `${m}m ${String(r).padStart(2, "0")}s`;
    return `${r}s`;
  }

  function fmtTime(ts) {
    const d = new Date(ts * 1000);
    return d.toTimeString().slice(0, 8);
  }

  function escHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  async function api(method, url, body) {
    const opts = { method, headers: {} };
    if (body !== undefined) {
      opts.headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(body);
    }
    const res = await fetch(url, opts);
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      throw new Error(data.detail || `HTTP ${res.status}`);
    }
    return data;
  }

  /* ---------- WebSocket Telemetry ---------- */
  function connectWs() {
    const proto = location.protocol === "https:" ? "wss" : "ws";
    const ws = new WebSocket(`${proto}://${location.host}/ws/telemetry`);
    state.ws = ws;

    ws.onopen = () => {
      $("wsDot").className = "dot dot--ok";
      $("wsLabel").dataset.i18n = "ws.live";
      $("wsLabel").textContent = tr("ws.live");
    };

    ws.onclose = () => {
      $("wsDot").className = "dot dot--warn";
      $("wsLabel").dataset.i18n = "ws.reconnecting";
      $("wsLabel").textContent = tr("ws.reconnecting");
      setTimeout(connectWs, 1500);
    };

    ws.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "snapshot") {
          handleSnapshot(msg);
        } else if (msg.type === "events_init") {
          state.events = msg.events || [];
          renderEvents();
        } else if (msg.type === "event" && msg.event) {
          state.events.push(msg.event);
          if (state.events.length > 200) state.events.shift();
          renderEvents();
        }
      } catch (err) {
        console.error("WS parse error", err);
      }
    };
  }

  async function handleSnapshot(snap) {
    state.snapshot = snap;
    renderTopRail(snap);
    renderTelemetry(snap);
    renderJobRoster(snap);

    // Keep user's chosen job selected if it still exists
    const jobIds = new Set((snap.jobs || []).map((j) => j.id));
    if (state.selectedJobId && !jobIds.has(state.selectedJobId)) {
      state.selectedJobId = null;
    }
    if (!state.selectedJobId && snap.active_job) {
      state.selectedJobId = snap.active_job.id;
    }

    if (state.selectedJobId && snap.active_job && snap.active_job.id === state.selectedJobId) {
      renderActiveJob(snap.active_job, snap.telemetry);
    } else if (state.selectedJobId) {
      // Fetch non-running selected job details when needed
      try {
        const res = await api("GET", `/api/jobs/${state.selectedJobId}`);
        renderActiveJob(res.job, snap.telemetry);
      } catch {
        renderActiveJob(snap.active_job, snap.telemetry);
      }
    } else {
      renderActiveJob(null, snap.telemetry);
    }
  }

  /* ---------- Top Rail ---------- */
  function renderTopRail(snap) {
    const acc = snap.account || {};
    const pill = $("accountPill");
    const pillText = $("accountPillText");
    const tierBadge = $("tierBadge");
    const cryptgBadge = $("cryptgBadge");

    if (acc.authorized && acc.user) {
      pill.className = "status-pill status-pill--online";
      const label = acc.user.username ? `@${acc.user.username}` : acc.user.first_name || acc.user.phone;
      pillText.textContent = `${label} · DC${acc.dc_id || "?"}`;
      if (acc.is_premium) {
        tierBadge.className = "badge badge--amber";
        tierBadge.textContent = tr("rail.tierPremium");
      } else {
        tierBadge.className = "badge badge--neutral";
        tierBadge.textContent = tr("rail.tierStandard");
      }
    } else {
      pill.className = "status-pill status-pill--offline";
      pillText.textContent = tr(acc.has_credentials ? "rail.signInRequired" : "rail.configureApi");
      tierBadge.className = "badge badge--neutral";
      tierBadge.textContent = tr("rail.notConnected");
    }

    cryptgBadge.className = acc.cryptg_enabled ? "badge badge--teal" : "badge badge--crimson";
    cryptgBadge.textContent = tr(acc.cryptg_enabled ? "rail.cryptgOn" : "rail.cryptgOff");

    const flood = snap.telemetry?.flood_wait_s || 0;
    const fb = $("floodBanner");
    if (flood > 0.1) {
      fb.classList.remove("hidden");
      $("floodBannerText").textContent = `${snap.telemetry.flood_reason || tr("rail.floodWait")} · ${Math.ceil(flood)}s`;
    } else {
      fb.classList.add("hidden");
    }
  }

  /* ---------- KPIs & Throughput Canvas ---------- */
  function renderTelemetry(snap) {
    const t = snap.telemetry || {};
    $("kpiSpeed").textContent = Number(t.speed_mbps || 0).toFixed(1);
    $("kpiSockets").textContent = String(t.active_sockets || 0);
    $("kpiSocketsCap").textContent = `/ ${t.max_sockets || 16}`;
    $("kpiEta").textContent = fmtEta(t.eta_seconds);

    const aj = snap.active_job;
    if (aj && aj.parts && aj.parts.length > 0 && isDownload(aj)) {
      $("kpiNextCommit").textContent = tr("kpi.saved", { done: aj.parts_posted || 0, total: aj.parts.length });
    } else if (aj && aj.parts && aj.parts.length > 0) {
      if (aj.status === "completed") {
        $("kpiNextCommit").textContent = `${aj.parts.length}/${aj.parts.length}`;
      } else {
        $("kpiNextCommit").textContent = `#${String(t.next_commit_index || 1).padStart(2, "0")} / ${aj.parts.length}`;
      }
    } else {
      $("kpiNextCommit").textContent = "—";
    }

    drawSpeedChart(t.history || [], t.max_sockets || 16);
  }

  function drawSpeedChart(history, maxSockets) {
    const canvas = $("speedCanvas");
    if (!canvas) return;
    const rect = canvas.getBoundingClientRect();
    if (rect.width < 10 || rect.height < 10) return;

    const dpr = window.devicePixelRatio || 1;
    const w = Math.floor(rect.width * dpr);
    const h = Math.floor(rect.height * dpr);
    if (canvas.width !== w || canvas.height !== h) {
      canvas.width = w;
      canvas.height = h;
    }
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    const cw = rect.width;
    const ch = rect.height;

    ctx.clearRect(0, 0, cw, ch);

    // Subtle horizontal grid lines
    ctx.strokeStyle = "rgba(130, 146, 164, 0.12)";
    ctx.lineWidth = 1;
    for (let i = 1; i <= 3; i++) {
      const y = Math.round((ch / 4) * i) + 0.5;
      ctx.beginPath();
      ctx.moveTo(0, y);
      ctx.lineTo(cw, y);
      ctx.stroke();
    }

    if (history.length < 2) return;

    const maxSpeed = Math.max(10, ...history.map((p) => p.mbps || 0)) * 1.18;
    const stepX = cw / (Math.max(history.length - 1, 1));
    const padTop = 22;
    const plotH = ch - padTop - 6;

    // Flood wait vertical bands
    ctx.fillStyle = "rgba(224, 90, 90, 0.18)";
    history.forEach((pt, idx) => {
      if ((pt.flood || 0) > 0) {
        ctx.fillRect(idx * stepX, 0, Math.max(2, stepX + 0.5), ch);
      }
    });

    // Active sockets step overlay (teal)
    ctx.beginPath();
    history.forEach((pt, idx) => {
      const x = idx * stepX;
      const y = padTop + plotH - (Math.min(pt.sockets || 0, maxSockets) / Math.max(1, maxSockets)) * plotH * 0.85;
      if (idx === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.strokeStyle = "rgba(46, 196, 182, 0.45)";
    ctx.lineWidth = 1.5;
    ctx.stroke();

    // Speed area + amber line
    ctx.beginPath();
    history.forEach((pt, idx) => {
      const x = idx * stepX;
      const y = padTop + plotH - ((pt.mbps || 0) / maxSpeed) * plotH;
      if (idx === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.strokeStyle = "#e5a93b";
    ctx.lineWidth = 2;
    ctx.stroke();

    ctx.lineTo((history.length - 1) * stepX, ch);
    ctx.lineTo(0, ch);
    ctx.closePath();
    const grad = ctx.createLinearGradient(0, padTop, 0, ch);
    grad.addColorStop(0, "rgba(229, 169, 59, 0.28)");
    grad.addColorStop(1, "rgba(229, 169, 59, 0.01)");
    ctx.fillStyle = grad;
    ctx.fill();

    // Scale label
    ctx.fillStyle = "#7f8f9f";
    ctx.font = "10px 'JetBrains Mono', monospace";
    ctx.fillText(`${maxSpeed.toFixed(0)} MB/s`, 8, 14);
  }

  /* ---------- Left Roster ---------- */
  function statusBadgeClass(status) {
    switch (status) {
      case "completed": return "badge--teal";
      case "running":
      case "splitting":
      case "extracting":
      case "fetching":
      case "queued":
      case "hashing": return "badge--amber";
      case "seen":
      case "skipped":
      case "waiting":
      case "new": return "badge--neutral";
      case "flood_wait":
      case "failed": return "badge--crimson";
      default: return "badge--neutral";
    }
  }

  function renderJobRoster(snap) {
    const jobs = snap.jobs || [];
    $("jobCountBadge").textContent = trn("roster.jobs", jobs.length);
    const listEl = $("jobList");

    if (jobs.length === 0) {
      listEl.innerHTML = `
        <div class="empty-roster">
          <p>${escHtml(tr("roster.empty1"))}</p>
          <p class="muted">${escHtml(tr("roster.empty2"))}</p>
          <button id="btnEmptyNewJob" class="btn btn--primary btn--sm" type="button">${escHtml(tr("roster.createFirst"))}</button>
        </div>`;
      const btn = $("btnEmptyNewJob");
      if (btn) btn.onclick = openComposer;
      return;
    }

    listEl.innerHTML = jobs
      .map((j) => {
        const pct = j.total_bytes > 0 ? Math.min(100, Math.round((j.uploaded_bytes / j.total_bytes) * 100)) : 0;
        const fillCls =
          j.status === "completed"
            ? "progress-fill progress-fill--done"
            : j.status === "failed"
            ? "progress-fill progress-fill--err"
            : "progress-fill";
        const selected = j.id === state.selectedJobId ? "selected" : "";
        const dryTag = j.dry_run ? `<span class="badge badge--amber">${escHtml(tr("tag.dry"))}</span> ` : "";
        const dlTag = isDownload(j)
          ? `<span class="badge badge--teal">${escHtml(tr("tag.dl"))}</span> `
          : j.mode === "release"
          ? `<span class="badge badge--amber">${escHtml(tr("tag.rel"))}</span> `
          : j.mode === "bundle"
          ? `<span class="badge badge--teal">${escHtml(tr("tag.bundle"))}</span> `
          : "";
        const chat = j.target_channel_title || j.target_channel_id;
        const counts = { done: j.parts_posted || 0, total: j.parts_total || 0 };
        return `
          <div class="job-card ${selected}" data-job-id="${escHtml(j.id)}">
            <div class="job-card-top">
              <div class="job-card-name">${dlTag}${dryTag}${escHtml(j.name)}</div>
              <span class="badge ${statusBadgeClass(j.status)}">${escHtml(statusLabel(j.status))}</span>
            </div>
            <div class="job-card-meta">
              <span>${escHtml(isDownload(j) ? tr("roster.from", { chat }) : chat)}</span>
              <span>${escHtml(tr(isDownload(j) ? "roster.saved" : "roster.posted", counts))}</span>
            </div>
            <div class="job-card-meta">
              <span>${fmtBytes(j.uploaded_bytes)} / ${fmtBytes(j.total_bytes)}</span>
              <span>${pct}%</span>
            </div>
            <div class="progress-rail"><div class="${fillCls}" style="width:${pct}%"></div></div>
          </div>`;
      })
      .join("");

    listEl.querySelectorAll(".job-card").forEach((el) => {
      el.onclick = async () => {
        state.selectedJobId = el.dataset.jobId;
        renderJobRoster(state.snapshot);
        try {
          const res = await api("GET", `/api/jobs/${state.selectedJobId}`);
          renderActiveJob(res.job, state.snapshot.telemetry);
        } catch (err) {
          console.error(err);
        }
      };
    });
  }

  /* ---------- Active Job + Cargo Conveyor Matrix ---------- */
  function buildTilesHtml(parts, nextCommit) {
    if (!parts.length) {
      return `<div class="muted small">${escHtml(tr("parts.waitingForSplit"))}</div>`;
    }
    return parts
      .map((p) => {
        const pct = p.size_bytes > 0 ? Math.min(100, Math.round((p.uploaded_bytes / p.size_bytes) * 100)) : 0;
        const idxStr = String(p.part_index).padStart(2, "0");
        const css = PART_CSS[p.status] || p.status;
        const done = css === "posted" || p.status === "staged";
        let tagLabel = partLabel(p.status);
        let holdNote = "";
        if (p.status === "downloading" || p.status === "uploading") {
          tagLabel = p.speed_mbps > 0 ? `${p.speed_mbps.toFixed(1)} MB/s` : `${pct}%`;
        } else if (p.status === "staged") {
          holdNote = `<div class="part-hold-note">${escHtml(tr("part.orderHold", { n: String(nextCommit).padStart(2, "0") }))}</div>`;
        } else if (p.status === "posted" && p.tg_message_id) {
          tagLabel = tr("part.msg", { id: p.tg_message_id });
        }

        return `
          <div class="part-tile part-tile--${escHtml(css)}" title="${escHtml(p.filename)}${p.error_message ? "\n" + escHtml(tr("part.errorPrefix")) + " " + escHtml(p.error_message) : ""}">
            <div class="part-top">
              <span class="part-idx">#${idxStr}</span>
              <span class="part-state-tag tag--${escHtml(css)}">${escHtml(tagLabel)}</span>
            </div>
            <div class="part-fname">${escHtml(p.filename)}</div>
            ${holdNote}
            <div class="part-bar"><div class="part-bar-fill" style="width:${done ? 100 : pct}%"></div></div>
            <div class="part-foot">
              <span>${fmtBytes(p.size_bytes)}</span>
              <span>${css === "posted" ? "100%" : pct + "%"}</span>
            </div>
          </div>`;
      })
      .join("");
  }

  function subLineHtml(job, totalPct, partCount) {
    const counts = { done: job.parts_posted || 0, total: partCount };
    const bytes = `${fmtBytes(job.uploaded_bytes)} / ${fmtBytes(job.total_bytes)} (${totalPct.toFixed(1)}%)`;
    if (isDownload(job)) {
      return `
        ${escHtml(tr("job.from"))} <strong>${escHtml(job.target_channel_title || job.target_channel_id)}</strong>
        &nbsp;&rarr;&nbsp; <span class="mono">${escHtml(job.source_path)}</span>
        &nbsp;&middot;&nbsp; ${bytes}
        &nbsp;&middot;&nbsp; ${escHtml(tr("job.saved", counts))}`;
    }
    return `
        ${escHtml(tr("job.target"))} <strong>${escHtml(job.target_channel_title || job.target_channel_id)}</strong>
        &nbsp;&middot;&nbsp; ${bytes}
        &nbsp;&middot;&nbsp; ${escHtml(tr("job.posted", counts))}`;
  }

  function renderActiveJob(job, telemetry) {
    const wrap = $("activeJobContainer");
    if (!job) {
      if (state.renderedJobKey !== "__empty__") {
        state.renderedJobKey = "__empty__";
        wrap.innerHTML = `
          <div class="deck-empty-state">
            <div class="deck-empty-inner">
              <h3>${escHtml(tr("deck.readyTitle"))}</h3>
              <p>${tr("deck.readyBody")}</p>
              <div class="empty-cta-row">
                <button id="btnDeckNewJob" class="btn btn--primary" type="button">${escHtml(tr("deck.newUpload"))}</button>
                <button id="btnDeckDownload" class="btn btn--secondary" type="button">${escHtml(tr("deck.downloadFiles"))}</button>
                <button id="btnDeckAuth" class="btn btn--ghost" type="button">${escHtml(tr("deck.signIn"))}</button>
              </div>
            </div>
          </div>`;
        $("btnDeckNewJob").onclick = openComposer;
        $("btnDeckDownload").onclick = openDownloader;
        $("btnDeckAuth").onclick = openSettings;
      }
      return;
    }

    const parts = job.parts || [];
    const totalPct = job.total_bytes > 0 ? Math.min(100, (job.uploaded_bytes / job.total_bytes) * 100) : 0;
    const nextCommit = telemetry?.next_commit_index || 1;
    const structuralKey = `${job.id}|${job.status}|${parts.length}|${job.manifest_msg_id || ""}|${job.error_message || ""}`;

    // Fast in-place update when structure hasn't changed (preserves input focus & scroll!)
    if (state.renderedJobKey === structuralKey && $("activeSubLine") && $("conveyorGrid")) {
      $("activeSubLine").innerHTML = subLineHtml(job, totalPct, parts.length);
      $("conveyorGrid").innerHTML = buildTilesHtml(parts, nextCommit);
      if (["splitting", "extracting", "fetching"].includes(job.status) && $("splitPctLabel") && $("splitPctBar")) {
        const pct = telemetry?.split_pct || 0;
        $("splitPctLabel").textContent = `${pct}%`;
        $("splitPctBar").style.width = `${pct}%`;
      }
      return;
    }

    state.renderedJobKey = structuralKey;
    const isRunning = ["running", "splitting", "hashing", "extracting", "fetching", "flood_wait", "queued"].includes(job.status);
    const canResume = ["paused", "failed"].includes(job.status);
    const isTerminal = ["completed", "cancelled"].includes(job.status);

    const bannerTitle = escHtml(
      job.status === "extracting"
        ? tr("job.extractBanner", { path: job.source_path })
        : job.status === "fetching"
        ? tr("job.fetchBanner", { file: telemetry?.split_line || "" })
        : tr("job.splitBanner", { level: job.compression_level, mb: job.split_volume_mb })
    );
    const splitBanner =
      ["splitting", "extracting", "fetching"].includes(job.status)
        ? `
        <div class="split-banner">
          <div class="split-banner-head">
            <span>${bannerTitle}</span>
            <span id="splitPctLabel">${telemetry?.split_pct || 0}%</span>
          </div>
          <div class="progress-rail"><div id="splitPctBar" class="progress-fill" style="width:${telemetry?.split_pct || 0}%"></div></div>
        </div>`
        : "";

    const errorBanner = job.error_message
      ? `<div class="alert alert--error mt-sm">${escHtml(job.error_message)}</div>`
      : "";

    const elapsedSec =
      job.started_at && job.completed_at ? Math.max(1, Math.round(job.completed_at - job.started_at)) : null;

    const fact = (labelKey, value) =>
      `<span>${escHtml(tr(labelKey))} <strong style="color:var(--ink-primary)">${escHtml(value)}</strong></span>`;
    const modeText = tr(
      isDownload(job) ? "job.modeDownload" : job.mode === "release" ? "job.modeRelease" : job.mode === "bundle" ? "job.modeBundle"
        : job.mode === "autosplit" ? "job.modeAutosplit" : "job.modePresplit"
    );
    const shaText = job.compute_sha256 ? tr(isDownload(job) ? "job.verifySha" : "job.sha256") : tr("job.off");
    const extractText = job.extract ? tr(job.delete_after_extract ? "job.extractYesDelete" : "job.extractYes") : tr("job.off");

    const controlStrip = isTerminal
      ? `
      <div class="live-tune-bar">
        <div class="tune-group mono-dim">
          ${fact("job.mode", modeText)}
          ${fact("job.concurrency", tr("job.concurrencyValue", { files: job.parallel_files, sockets: job.workers_per_file }))}
          ${elapsedSec !== null ? fact("job.duration", fmtEta(elapsedSec)) : ""}
          ${fact("job.checksums", shaText)}
          ${isDownload(job) ? fact("job.extract", extractText) : ""}
        </div>
        <span class="mono-dim">${escHtml(job.source_path)}</span>
      </div>`
      : `
      <div class="live-tune-bar">
        <div class="tune-group">
          <label class="tune-inline">
            <span>${escHtml(tr("tune.parallelFiles"))}</span>
            <input id="liveParallel" type="number" min="1" max="6" value="${job.parallel_files}" />
          </label>
          <label class="tune-inline">
            <span>${escHtml(tr("tune.socketsPerFile"))}</span>
            <input id="liveWorkers" type="number" min="1" max="20" value="${job.workers_per_file}" />
          </label>
          ${isDownload(job) ? "" : `
          <label class="tune-inline">
            <span>${escHtml(tr("tune.cooldown"))}</span>
            <input id="liveCooldown" type="number" min="0.5" max="30" step="0.5" value="${job.commit_cooldown_s}" />
          </label>`}
        </div>
        <button id="btnApplyTune" class="btn btn--secondary btn--xs" type="button">${escHtml(tr("tune.apply"))}</button>
      </div>`;

    const button = (id, cls, key) =>
      `<button id="${id}" class="btn ${cls} btn--sm" type="button">${escHtml(tr(key))}</button>`;
    const legend = (items) =>
      `<div class="conveyor-legend">${items
        .map(([dot, key]) => `<span><i class="c-dot c-dot--${dot}"></i>${escHtml(tr(key))}</span>`)
        .join("")}</div>`;

    wrap.innerHTML = `
      <div class="active-header">
        <div>
          <div class="active-title-row">
            <h3 class="active-title">${escHtml(job.name)}</h3>
            <span class="badge ${statusBadgeClass(job.status)}">${escHtml(statusLabel(job.status))}</span>
            ${job.dry_run ? `<span class="badge badge--amber">${escHtml(tr("job.dryRun"))}</span>` : ""}
            ${job.manifest_msg_id ? `<span class="badge badge--teal">${escHtml(tr("job.manifest", { id: job.manifest_msg_id }))}</span>` : ""}
          </div>
          <div id="activeSubLine" class="active-sub">${subLineHtml(job, totalPct, parts.length)}</div>
        </div>
        <div class="active-controls">
          ${isRunning ? button("btnPauseJob", "btn--secondary", "job.pause") : ""}
          ${canResume ? button("btnResumeJob", "btn--primary", "job.resume") : ""}
          ${!isTerminal ? button("btnCancelJob", "btn--ghost", "job.cancel") : ""}
          ${button("btnDeleteJob", "btn--danger", "job.remove")}
        </div>
      </div>

      ${controlStrip}
      ${splitBanner}
      ${errorBanner}

      <div class="conveyor-section">
        <div class="conveyor-head">
          ${isDownload(job) ? `
          <h4>${escHtml(trn("conveyor.downloadTitle", parts.length))}</h4>
          ${legend([["posted", "legend.saved"], ["uploading", "legend.downloading"], ["queued", "legend.queued"]])}` : `
          <h4>${escHtml(trn("conveyor.uploadTitle", parts.length))}</h4>
          ${legend([["posted", "legend.posted"], ["staged", "legend.staged"], ["uploading", "legend.uploading"], ["queued", "legend.queued"]])}`}
        </div>
        <div id="conveyorGrid" class="conveyor-grid">${buildTilesHtml(parts, nextCommit)}</div>
      </div>
    `;

    // Wire action buttons
    const pauseBtn = $("btnPauseJob");
    if (pauseBtn) pauseBtn.onclick = () => api("POST", `/api/jobs/${job.id}/pause`);
    const resumeBtn = $("btnResumeJob");
    if (resumeBtn) resumeBtn.onclick = () => api("POST", `/api/jobs/${job.id}/resume`);
    const cancelBtn = $("btnCancelJob");
    if (cancelBtn) cancelBtn.onclick = () => api("POST", `/api/jobs/${job.id}/cancel`);
    const delBtn = $("btnDeleteJob");
    if (delBtn) {
      delBtn.onclick = async () => {
        await api("DELETE", `/api/jobs/${job.id}`);
        if (state.selectedJobId === job.id) {
          state.selectedJobId = null;
          state.renderedJobKey = null;
        }
      };
    }
    const tuneBtn = $("btnApplyTune");
    if (tuneBtn) {
      tuneBtn.onclick = async () => {
        const body = {
          parallel_files: Number($("liveParallel").value),
          workers_per_file: Number($("liveWorkers").value),
        };
        if ($("liveCooldown")) body.commit_cooldown_s = Number($("liveCooldown").value);
        await api("PATCH", `/api/jobs/${job.id}/tune`, body);
      };
    }
  }

  /* ---------- Event Log ---------- */
  function renderEvents() {
    const el = $("eventLog");
    $("logCount").textContent = trn("log.entries", state.events.length);
    const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 40;
    el.innerHTML = state.events
      .map(
        (ev) => `
        <div class="log-row">
          <span class="log-ts">${fmtTime(ev.created_at)}</span>
          <span class="log-lvl--${escHtml(ev.level)}">${escHtml(tr(`level.${ev.level}`))}</span>
          <span class="log-msg">${escHtml(ev.message)}</span>
        </div>`
      )
      .join("");
    if (atBottom) el.scrollTop = el.scrollHeight;
  }

  /* ---------- Composer Drawer ---------- */
  function openComposer() {
    $("composerError").classList.add("hidden");
    $("composerOverlay").classList.remove("hidden");
    $("composerOverlay").setAttribute("aria-hidden", "false");
    const safeMb = state.snapshot?.account?.safe_split_mb || 3900;
    $("splitVolumeMb").value = safeMb;
    loadChannels(false);
    updatePlannedSockets();
  }

  function closeOverlay(id) {
    $(id).classList.add("hidden");
    $(id).setAttribute("aria-hidden", "true");
  }

  function setComposerMode(mode) {
    state.composerMode = mode;
    document.querySelectorAll(".mode-tab").forEach((b) => {
      b.classList.toggle("active", b.dataset.mode === mode);
    });
    $("autosplitOptions").classList.toggle("hidden", mode !== "autosplit");
    if ($("jobSourcePath").value.trim()) {
      scanCurrentSource();
    }
  }

  function updatePlannedSockets() {
    const pf = Number($("jobParallelFiles").value);
    const wf = Number($("jobWorkersPerFile").value);
    const cd = Number($("jobCooldown").value);
    $("valParallelFiles").textContent = String(pf);
    $("valWorkersPerFile").textContent = String(wf);
    $("valCooldown").textContent = `${cd.toFixed(1)}s`;
    $("plannedSocketsLabel").textContent = trn("composer.plannedValue", pf, { files: pf, sockets: wf, total: pf * wf });
  }

  async function loadChannels(refresh) {
    try {
      const res = await api("GET", `/api/channels?refresh=${refresh ? "true" : "false"}`);
      state.channels = res.channels || [];
      const sel = $("jobChannelSelect");
      const current = sel.value;
      if (state.channels.length === 0) {
        sel.innerHTML = `<option value="me">${escHtml(tr("composer.savedMessagesSignIn"))}</option>`;
        return;
      }
      sel.innerHTML = state.channels
        .map((ch) => {
          const tag = ch.kind === "channel" ? tr("tag.channel") : ch.kind === "supergroup" ? tr("tag.group") : "";
          const handle = ch.username ? ` @${ch.username}` : "";
          return `<option value="${escHtml(ch.id)}" data-title="${escHtml(chatTitle(ch))}">${tag} ${escHtml(chatTitle(ch))}${escHtml(handle)}</option>`;
        })
        .join("");
      if (current && [...sel.options].some((o) => o.value === current)) {
        sel.value = current;
      }
    } catch {
      // Ignore if not signed in
    }
  }

  async function scanCurrentSource() {
    const path = $("jobSourcePath").value.trim();
    const box = $("scanPreview");
    const errEl = $("composerError");
    errEl.classList.add("hidden");
    if (!path) {
      box.classList.add("hidden");
      return;
    }

    try {
      const scan = await api("POST", "/api/fs/scan", {
        path,
        mode: state.composerMode,
        split_volume_mb: Number($("splitVolumeMb").value || 3900),
      });
      state.lastScan = scan;
      if (!$("jobName").value.trim() && scan.suggested_name) {
        $("jobName").value = scan.suggested_name;
      }
      box.classList.remove("hidden");

      if (scan.mode === "presplit") {
        const warn =
          scan.oversize_count > 0
            ? `<div class="alert alert--error mt-xs">${escHtml(tr("scan.oversize", { n: scan.oversize_count, max: scan.max_file_human }))}</div>`
            : "";
        const rows = scan.files
          .map(
            (f) => `
            <div class="scan-row ${f.oversize ? "scan-row--oversize" : ""}">
              <span>#${String(f.index).padStart(2, "0")}</span>
              <span>${escHtml(f.name)}</span>
              <span>${escHtml(f.size_human)}</span>
              <span>${escHtml(f.oversize ? tr("scan.oversizeTag") : tr("scan.chunks", { n: f.chunks }))}</span>
            </div>`
          )
          .join("");
        box.innerHTML = `
          <div class="scan-summary">
            <strong>${escHtml(tr("scan.volumes", { n: scan.file_count, size: scan.total_human }))}</strong>
            <span class="mono-dim">${escHtml(tr("scan.maxPerFile", { max: scan.max_file_human }))}</span>
          </div>
          ${warn}
          <div class="scan-table">${rows || `<div class="muted small">${escHtml(tr("scan.noFiles"))}</div>`}</div>`;
      } else {
        const zWarn = !scan.seven_zip_available
          ? `<div class="alert alert--error mt-xs">${escHtml(tr("scan.noSevenZip"))}</div>`
          : `<div class="mono-dim mt-xs">${escHtml(tr("scan.sevenZipFound", { path: scan.seven_zip_path }))}</div>`;
        box.innerHTML = `
          <div class="scan-summary">
            <strong>${escHtml(tr("scan.sourceFiles", { n: scan.file_count, size: scan.total_human }))}</strong>
            <span class="badge badge--amber">${escHtml(tr("scan.estimated", { n: scan.estimated_parts, mb: scan.split_volume_mb }))}</span>
          </div>
          ${zWarn}`;
      }
    } catch (err) {
      box.classList.add("hidden");
      errEl.textContent = err.message;
      errEl.classList.remove("hidden");
    }
  }

  async function submitJob() {
    const errEl = $("composerError");
    errEl.classList.add("hidden");

    const sourcePath = $("jobSourcePath").value.trim();
    const name = $("jobName").value.trim();
    const manualCh = $("jobChannelManual").value.trim();
    const sel = $("jobChannelSelect");
    const selOpt = sel.options[sel.selectedIndex];
    const targetId = manualCh || sel.value || "me";
    const targetTitle = manualCh || (selOpt ? selOpt.dataset.title || selOpt.textContent : targetId);

    if (!sourcePath) {
      errEl.textContent = tr("composer.errNoSource");
      errEl.classList.remove("hidden");
      return;
    }
    if (!name) {
      errEl.textContent = tr("composer.errNoName");
      errEl.classList.remove("hidden");
      return;
    }

    const payload = {
      name,
      mode: state.composerMode,
      source_path: sourcePath,
      target_channel_id: targetId,
      target_channel_title: targetTitle,
      caption_template: $("jobCaption").value,
      workers_per_file: Number($("jobWorkersPerFile").value),
      parallel_files: Number($("jobParallelFiles").value),
      commit_cooldown_s: Number($("jobCooldown").value),
      split_volume_mb: Number($("splitVolumeMb").value),
      compression_level: Number($("splitCompression").value),
      compute_sha256: $("jobComputeSha").checked,
      post_manifest: $("jobPostManifest").checked,
      cleanup_staging: $("jobCleanupStaging").checked,
      dry_run: $("jobDryRun").checked,
    };

    try {
      $("btnSubmitJob").disabled = true;
      const res = await api("POST", "/api/jobs", payload);
      state.selectedJobId = res.job.id;
      closeOverlay("composerOverlay");
    } catch (err) {
      errEl.textContent = err.message;
      errEl.classList.remove("hidden");
    } finally {
      $("btnSubmitJob").disabled = false;
    }
  }

  /* ---------- Download Drawer ---------- */
  const CHAT_TAG_KEYS = { channel: "tag.channel", supergroup: "tag.group", group: "tag.group", dm: "tag.dm", bot: "tag.bot" };
  const chatTag = (kind) => (CHAT_TAG_KEYS[kind] ? tr(CHAT_TAG_KEYS[kind]) : "");

  // Same rule as backend/downloader.py package_stem(): 'Pack.7z.001' -> 'Pack'.
  const PKG_SUFFIX = /(?:\.(?:7z|zip|rar)\.\d{2,4}|\.part\d+\.rar|\.(?:7z|zip|rar)|\.sha256(?:sum)?|_manifest\.txt)$/i;
  function packageStem(name) {
    const stem = String(name || "").replace(PKG_SUFFIX, "");
    return stem && stem !== name ? stem : null;
  }

  async function selectPackage(file) {
    showDlError("");
    const params = new URLSearchParams({ chat_id: state.dl.chatId, filename: file.filename });
    try {
      const res = await api("GET", `/api/download/package?${params}`);
      const found = res.files || [];
      if (!found.length) {
        showDlError(tr("dl.packageNotFound", { name: packageStem(file.filename) }));
        return;
      }
      // Add any parts not loaded yet (they may be further back than the loaded page).
      const known = new Set(state.dl.files.map((f) => f.message_id));
      for (const f of found) {
        if (!known.has(f.message_id)) state.dl.files.push(f);
        state.dl.selected.set(f.message_id, f);
      }
      state.dl.files.sort((a, b) => b.message_id - a.message_id);
      if (!$("dlName").value.trim()) $("dlName").value = packageStem(file.filename);
      renderDlFiles();
    } catch (err) {
      showDlError(err.message);
    }
  }

  function dlChatId() {
    return $("dlChatManual").value.trim() || $("dlChatSelect").value || "me";
  }

  function dlChatTitle() {
    const manual = $("dlChatManual").value.trim();
    if (manual) return manual;
    const sel = $("dlChatSelect");
    const opt = sel.options[sel.selectedIndex];
    return opt ? opt.dataset.title || opt.textContent.trim() : tr("composer.savedMessages");
  }

  function showDlError(msg) {
    const el = $("dlError");
    if (!msg) {
      el.classList.add("hidden");
      return;
    }
    el.textContent = msg;
    el.classList.remove("hidden");
  }

  function openDownloader() {
    showDlError("");
    $("downloadOverlay").classList.remove("hidden");
    $("downloadOverlay").setAttribute("aria-hidden", "false");
    if (!$("dlDestDir").value) $("dlDestDir").value = localStorage.getItem("tf.dlDest") || "";
    loadDlChats(false);
    updateDlTuning();
  }

  function updateDlTuning() {
    $("valDlParallel").textContent = $("dlParallelFiles").value;
    $("valDlWorkers").textContent = $("dlWorkersPerFile").value;
  }

  async function loadDlChats(refresh) {
    try {
      const res = await api("GET", `/api/download/chats?refresh=${refresh ? "true" : "false"}`);
      const chats = res.chats || [];
      const sel = $("dlChatSelect");
      const current = sel.value;
      if (!chats.length) {
        sel.innerHTML = `<option value="me">${escHtml(tr("dl.savedMessagesSignIn"))}</option>`;
        return;
      }
      sel.innerHTML = chats
        .map((ch) => {
          const handle = ch.username ? ` @${ch.username}` : "";
          return `<option value="${escHtml(ch.id)}" data-title="${escHtml(chatTitle(ch))}">${escHtml(chatTag(ch.kind))} ${escHtml(chatTitle(ch))}${escHtml(handle)}</option>`;
        })
        .join("");
      if (current && [...sel.options].some((o) => o.value === current)) sel.value = current;
    } catch {
      // Not signed in yet
    }
  }

  // reset=true: new chat/search, start from the newest files. false: load older ones.
  async function loadDlFiles(reset) {
    showDlError("");
    const chatId = dlChatId();
    if (reset || chatId !== state.dl.chatId) {
      state.dl = { chatId, chatTitle: dlChatTitle(), files: [], selected: new Map(), nextOffsetId: null };
      $("dlSelectAll").checked = false;
    }
    const params = new URLSearchParams({ chat_id: chatId, limit: "100", search: $("dlSearch").value.trim() });
    if (state.dl.nextOffsetId) params.set("offset_id", String(state.dl.nextOffsetId));
    $("btnDlLoadFiles").disabled = true;
    $("btnDlMore").disabled = true;
    try {
      const res = await api("GET", `/api/download/files?${params}`);
      state.dl.files.push(...(res.files || []));
      state.dl.nextOffsetId = res.next_offset_id;
      renderDlFiles();
    } catch (err) {
      showDlError(err.message);
    } finally {
      $("btnDlLoadFiles").disabled = false;
      $("btnDlMore").disabled = false;
    }
  }

  function renderDlFiles() {
    $("dlFilesBox").classList.remove("hidden");
    const list = $("dlFileList");
    if (!state.dl.files.length) {
      list.innerHTML = `<div class="muted small">${escHtml(tr($("dlSearch").value.trim() ? "dl.noFilesSearch" : "dl.noFiles"))}</div>`;
    } else {
      list.innerHTML = state.dl.files
        .map((f) => {
          const sel = state.dl.selected.has(f.message_id);
          const date = f.date ? new Date(f.date * 1000).toLocaleDateString() : "";
          const caption = f.caption ? `<span class="dl-caption">${escHtml(f.caption.split("\n")[0])}</span>` : "";
          const pkgBtn = packageStem(f.filename)
            ? `<button type="button" class="btn btn--ghost btn--xs dl-pkg-btn" data-pkg="${f.message_id}" title="${escHtml(tr("dl.packageTitle", { name: packageStem(f.filename) }))}">${escHtml(tr("dl.package"))}</button>`
            : `<span></span>`;
          return `
            <label class="dl-row ${sel ? "dl-row--selected" : ""}" title="${escHtml(f.filename)}">
              <input type="checkbox" data-mid="${f.message_id}" ${sel ? "checked" : ""} />
              <span class="dl-name">${escHtml(f.filename)}</span>
              <span>${fmtBytes(f.size_bytes)}</span>
              <span class="mono-dim">${escHtml(date)}</span>
              ${pkgBtn}
              ${caption}
            </label>`;
        })
        .join("");
      list.querySelectorAll("input[data-mid]").forEach((cb) => {
        cb.onchange = () => toggleDlFile(Number(cb.dataset.mid), cb.checked);
      });
      list.querySelectorAll("button[data-pkg]").forEach((btn) => {
        btn.onclick = (e) => {
          // Inside the row's <label>: don't let the click also toggle the checkbox.
          e.preventDefault();
          e.stopPropagation();
          const f = state.dl.files.find((x) => x.message_id === Number(btn.dataset.pkg));
          if (f) selectPackage(f);
        };
      });
    }
    $("btnDlMore").classList.toggle("hidden", !state.dl.nextOffsetId);
    updateDlSelectionLabel();
  }

  function toggleDlFile(mid, on) {
    const f = state.dl.files.find((x) => x.message_id === mid);
    if (!f) return;
    if (on) state.dl.selected.set(mid, f);
    else state.dl.selected.delete(mid);
    const cb = $("dlFileList").querySelector(`input[data-mid="${mid}"]`);
    if (cb) cb.closest(".dl-row").classList.toggle("dl-row--selected", on);
    updateDlSelectionLabel();
  }

  function updateDlSelectionLabel() {
    let total = 0;
    state.dl.selected.forEach((f) => (total += f.size_bytes));
    const n = state.dl.selected.size;
    $("dlSelectionLabel").textContent = n ? tr("dl.selected", { n, size: fmtBytes(total) }) : tr("dl.selectedNone");
  }

  async function submitDownload() {
    showDlError("");
    if (!state.dl.selected.size) {
      showDlError(tr("dl.errNoSelection"));
      return;
    }
    const dest = $("dlDestDir").value.trim();
    if (!dest) {
      showDlError(tr("dl.errNoDest"));
      return;
    }
    const payload = {
      chat_id: state.dl.chatId,
      chat_title: state.dl.chatTitle || state.dl.chatId,
      message_ids: [...state.dl.selected.keys()],
      dest_dir: dest,
      name: $("dlName").value.trim(),
      workers_per_file: Number($("dlWorkersPerFile").value),
      parallel_files: Number($("dlParallelFiles").value),
      verify_sha256: $("dlVerify").checked,
      extract: $("dlExtract").checked,
      delete_after_extract: $("dlExtract").checked && $("dlDeleteAfter").checked,
    };
    $("btnSubmitDownload").disabled = true;
    try {
      const res = await api("POST", "/api/downloads", payload);
      localStorage.setItem("tf.dlDest", dest);
      state.selectedJobId = res.job.id;
      closeOverlay("downloadOverlay");
    } catch (err) {
      showDlError(err.message);
    } finally {
      $("btnSubmitDownload").disabled = false;
    }
  }

  /* ---------- Local Filesystem Browser ---------- */
  async function openFsBrowser(inputId = "jobSourcePath", dirsOnly = false) {
    state.fsTarget = { inputId, dirsOnly };
    $("fsOverlay").classList.remove("hidden");
    $("fsOverlay").setAttribute("aria-hidden", "false");
    const dRes = await api("GET", "/api/fs/drives");
    const drivesBar = $("fsDrivesBar");
    drivesBar.innerHTML = (dRes.drives || [])
      .map((d) => `<button type="button" class="btn btn--ghost btn--xs" data-drive="${escHtml(d)}">${escHtml(d)}</button>`)
      .join("");
    drivesBar.querySelectorAll("button").forEach((b) => {
      b.onclick = () => loadFsDir(b.dataset.drive);
    });
    const startPath = $(inputId).value.trim() || dRes.default_path || "";
    await loadFsDir(startPath);
  }

  async function loadFsDir(dirPath) {
    try {
      const res = await api("GET", `/api/fs/list?path=${encodeURIComponent(dirPath)}`);
      state.fsPath = res.path;
      state.fsParent = res.parent;
      $("fsCurrentPath").textContent = res.path;
      $("btnFsUp").disabled = !res.parent;

      const list = $("fsEntriesList");
      list.innerHTML = (res.entries || [])
        .map((e) => {
          const cls = e.is_dir ? "fs-entry--dir" : "fs-entry--file";
          const prefix = e.is_dir ? tr("fs.dir") : "      ";
          return `
            <div class="fs-entry ${cls}" data-path="${escHtml(e.path)}" data-dir="${e.is_dir ? "1" : "0"}">
              <span>${prefix}${escHtml(e.name)}</span>
              <span class="mono-dim">${escHtml(e.size_human)}</span>
            </div>`;
        })
        .join("");

      list.querySelectorAll(".fs-entry").forEach((el) => {
        el.onclick = () => {
          if (el.dataset.dir === "1") {
            loadFsDir(el.dataset.path);
          } else if (!state.fsTarget.dirsOnly) {
            $(state.fsTarget.inputId).value = el.dataset.path;
            closeOverlay("fsOverlay");
            if (state.fsTarget.inputId === "jobSourcePath") scanCurrentSource();
          }
        };
      });
    } catch (err) {
      $("fsEntriesList").innerHTML = `<div class="alert alert--error">${escHtml(err.message)}</div>`;
    }
  }

  /* ---------- Settings & Auth Drawer ---------- */
  async function openSettings() {
    $("settingsOverlay").classList.remove("hidden");
    $("settingsOverlay").setAttribute("aria-hidden", "false");
    $("authMessage").classList.add("hidden");
    $("engineMessage").classList.add("hidden");

    const [cfg, auth] = await Promise.all([
      api("GET", "/api/settings"),
      api("GET", "/api/auth/status"),
    ]);

    if (cfg.api_id) $("cfgApiId").value = cfg.api_id;
    $("cfgApiHash").value = "";
    if (cfg.has_api_hash) delete $("cfgApiHash").dataset.i18nPh;
    else $("cfgApiHash").dataset.i18nPh = "settings.apiHashPh";
    $("cfgApiHash").placeholder = cfg.has_api_hash
      ? tr("settings.apiHashSaved", { preview: cfg.api_hash_preview })
      : tr("settings.apiHashPh");
    $("cfgSevenZip").value = cfg.seven_zip_path || "";
    $("cfgStagingDir").value = cfg.staging_dir || "";
    $("cfgMaxSockets").value = cfg.max_total_sockets || 16;
    $("cfgDefaultCooldown").value = cfg.commit_cooldown_s || 3.0;
    $("cfgAutoStepdown").checked = Boolean(cfg.auto_stepdown_on_flood);
    if (auth.phone) $("authPhone").value = auth.phone;

    renderAuthPanel(auth);
  }

  function renderAuthPanel(auth) {
    if (auth.authorized && auth.user) {
      $("authSignedInBox").classList.remove("hidden");
      $("authFlowBox").classList.add("hidden");
      const name = [auth.user.first_name, auth.user.last_name].filter(Boolean).join(" ") || auth.user.username || auth.user.phone;
      $("signedInName").textContent = `${name}${auth.user.username ? " (@" + auth.user.username + ")" : ""}`;
      const tier = tr(auth.is_premium ? "settings.tierPremium" : "settings.tierStandard");
      $("signedInMeta").textContent = `DC${auth.dc_id || "?"} · ${tier}`;
    } else {
      $("authSignedInBox").classList.add("hidden");
      $("authFlowBox").classList.remove("hidden");
      if (auth.awaiting_2fa) {
        $("authCodeStep").classList.remove("hidden");
      }
    }
  }

  function showAlert(id, text, isOk) {
    const el = $(id);
    el.textContent = text;
    el.className = `alert mt-sm ${isOk ? "alert--ok" : "alert--error"}`;
    el.classList.remove("hidden");
  }

  /* ---------- Suite views (Transfers / Releases) ---------- */
  function setView(view) {
    state.view = view === "releases" ? "releases" : "transfers";
    localStorage.setItem("tf.view", state.view);
    $("transfersView").classList.toggle("hidden", state.view !== "transfers");
    $("releasesView").classList.toggle("hidden", state.view !== "releases");
    document.querySelectorAll(".suite-tab").forEach((b) => {
      const on = b.dataset.view === state.view;
      b.classList.toggle("suite-tab--active", on);
      b.setAttribute("aria-selected", on ? "true" : "false");
    });
    if (state.view === "releases") {
      loadReleases();
    } else if (state.snapshot?.telemetry) {
      drawSpeedChart(state.snapshot.telemetry.history || [], state.snapshot.telemetry.max_sockets || 16);
    }
  }

  /* ---------- Releases ---------- */
  function fmtClock(ts) {
    return ts ? new Date(ts * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }) : "—";
  }

  function showRelNotice(text, ok) {
    const el = $("relNotice");
    if (!text) {
      el.classList.add("hidden");
      return;
    }
    el.textContent = text;
    el.className = `alert ${ok ? "alert--ok" : "alert--error"}`;
  }

  async function loadReleases() {
    loadBundles();
    try {
      const res = await api("GET", "/api/releases");
      state.rel.repos = res.repos || [];
      state.rel.status = res.status || {};
      renderReleases();
    } catch (err) {
      showRelNotice(err.message, false);
    }
  }

  function relDefaultLabel() {
    const st = state.rel.status || {};
    const name = st.default_channel_title || st.default_channel_id;
    return name ? tr("rel.defaultNamed", { name }) : tr("rel.defaultNotSet");
  }

  function renderReleases() {
    const st = state.rel.status || {};
    const repos = state.rel.repos;
    const bits = [trn("rel.watching", repos.filter((r) => r.enabled).length)];
    bits.push(st.watch_enabled ? tr("rel.every", { min: Math.max(1, Math.round((st.effective_interval_s || 300) / 60)) }) : tr("rel.autoOff"));
    if (st.last_poll_at) bits.push(tr("rel.lastCheck", { time: fmtClock(st.last_poll_at) }));
    if (st.rate_limit && st.rate_limit.remaining != null) {
      bits.push(tr("rel.quota", { left: st.rate_limit.remaining, limit: st.rate_limit.limit }));
    }
    if (!st.has_github_token) bits.push(tr("rel.noToken"));
    $("relStatusLine").textContent = bits.join(" · ");
    $("btnRelImport").classList.toggle("hidden", !st.releaserelay_found);

    const list = $("relRepoList");
    if (!repos.length) {
      list.innerHTML = `
        <div class="rel-empty" style="grid-column: 1 / -1">
          <h3>${escHtml(tr("rel.emptyTitle"))}</h3>
          <p>${escHtml(tr("rel.emptyBody"))}</p>
          <div class="empty-cta-row">
            <button class="btn btn--primary" type="button" data-act="add">${escHtml(tr("rel.addRepo"))}</button>
            <button class="btn btn--secondary" type="button" data-act="link">${escHtml(tr("link.button"))}</button>
            ${st.releaserelay_found ? `<button class="btn btn--secondary" type="button" data-act="import">${escHtml(tr("rel.import"))}</button>` : ""}
          </div>
        </div>`;
    } else {
      const badge = (cls, key) => `<span class="badge ${cls}">${escHtml(tr(key))}</span>`;
      list.innerHTML = repos
        .map((r) => {
          const channel = r.target_channel_id ? r.target_channel_title || r.target_channel_id : relDefaultLabel();
          const pre = r.prerelease_channel_id ? r.prerelease_channel_title || r.prerelease_channel_id : "";
          const cls = ["rel-card", r.enabled ? "" : "rel-card--paused", r.last_error ? "rel-card--error" : ""].join(" ");
          const act = (name, key, style = "btn--ghost") =>
            `<button class="btn ${style} btn--xs" type="button" data-act="${name}" data-id="${escHtml(r.id)}">${escHtml(tr(key))}</button>`;
          return `
            <div class="${cls}">
              <div class="rel-card-top">
                <a class="rel-slug" href="https://github.com/${escHtml(r.slug)}/releases" target="_blank" rel="noopener">${escHtml(r.slug)}</a>
                <div class="rel-badges">
                  ${r.enabled ? "" : badge("badge--neutral", "rel.paused")}
                  ${r.watch_stable ? badge("badge--teal", "rel.stable") : ""}
                  ${r.watch_prereleases ? badge("badge--amber", "rel.beta") : ""}
                </div>
              </div>
              <div class="rel-meta">
                <span>${escHtml(tr("rel.postsTo"))} <strong>${escHtml(channel)}</strong>${pre ? ` · ${escHtml(tr("rel.betasTo"))} <strong>${escHtml(pre)}</strong>` : ""}</span>
                <span>${escHtml(tr("rel.files"))} <strong>${escHtml(r.include_globs || "*")}</strong>${r.exclude_globs ? ` · ${escHtml(tr("rel.skips"))} <strong>${escHtml(r.exclude_globs)}</strong>` : ""}</span>
                <span>${escHtml(tr("rel.latest"))} <strong>${escHtml(r.latest_seen_tag || "—")}</strong> · ${escHtml(tr("rel.checked"))} <strong>${escHtml(fmtClock(r.last_checked_at))}</strong></span>
                <span>${escHtml(tr("rel.counts", { posted: r.releases_posted || 0, known: r.releases_known || 0 }))}</span>
              </div>
              ${r.last_error ? `<div class="rel-error">${escHtml(r.last_error)}</div>` : ""}
              <div class="rel-actions">
                ${act("check", "rel.check", "btn--secondary")}
                ${act("explore", "rel.releases")}
                ${act("edit", "rel.edit")}
                ${act("toggle", r.enabled ? "rel.pause" : "rel.resume")}
                ${act("remove", "rel.remove")}
              </div>
            </div>`;
        })
        .join("");
    }

    list.querySelectorAll("[data-act]").forEach((btn) => {
      btn.onclick = () => relAction(btn.dataset.act, btn.dataset.id);
    });
  }

  async function relAction(action, id) {
    const repo = state.rel.repos.find((r) => r.id === id);
    showRelNotice("");
    try {
      if (action === "add") return openRepoEditor(null);
      if (action === "link") return openLinkPanel();
      if (action === "import") return importReleaseRelay();
      if (!repo) return;
      if (action === "check") {
        const res = await api("POST", `/api/releases/repos/${id}/check`);
        showRelNotice(res.queued ? trn("rel.queuedN", res.queued) : tr("rel.nothingNew", { slug: repo.slug }), true);
      } else if (action === "explore") {
        return openExplorer(repo);
      } else if (action === "edit") {
        return openRepoEditor(repo);
      } else if (action === "toggle") {
        await api("PATCH", `/api/releases/repos/${id}`, { enabled: !repo.enabled });
      } else if (action === "remove") {
        if (!confirm(tr("rel.confirmRemove", { slug: repo.slug }))) return;
        await api("DELETE", `/api/releases/repos/${id}`);
      }
    } catch (err) {
      showRelNotice(err.message, false);
    }
    loadReleases();
  }

  async function importReleaseRelay() {
    showRelNotice("");
    try {
      const res = await api("POST", "/api/releases/import", {});
      showRelNotice(res.summary, true);
    } catch (err) {
      showRelNotice(err.message, false);
    }
    loadReleases();
  }

  // Channels you can post to (for the repo and settings pickers).
  async function fillPostableChannels(selectId, value, title, emptyLabel) {
    try {
      const res = await api("GET", "/api/channels");
      state.rel.channels = res.channels || [];
    } catch {
      state.rel.channels = [];
    }
    const opts = [`<option value="">${escHtml(emptyLabel)}</option>`];
    let found = !value;
    for (const ch of state.rel.channels) {
      const tag = ch.kind === "channel" ? tr("tag.channel") : ch.kind === "supergroup" ? tr("tag.group") : "";
      if (ch.id === value) found = true;
      opts.push(`<option value="${escHtml(ch.id)}" data-title="${escHtml(chatTitle(ch))}">${escHtml(`${tag} ${chatTitle(ch)}`.trim())}</option>`);
    }
    if (!found) opts.push(`<option value="${escHtml(value)}" data-title="${escHtml(title || value)}">${escHtml(title || value)}</option>`);
    $(selectId).innerHTML = opts.join("");
    $(selectId).value = value || "";
  }

  const selectedTitle = (selectId) => {
    const sel = $(selectId);
    const opt = sel.options[sel.selectedIndex];
    return sel.value && opt ? opt.dataset.title || opt.textContent.trim() : "";
  };

  async function openRepoEditor(repo) {
    state.rel.editingId = repo ? repo.id : null;
    $("relRepoTitle").dataset.i18n = repo ? "relRepo.editTitle" : "relRepo.addTitle";
    $("relRepoTitle").textContent = tr($("relRepoTitle").dataset.i18n);
    $("relSlug").value = repo ? repo.slug : "";
    $("relSlug").disabled = Boolean(repo);
    $("relInclude").value = repo ? repo.include_globs : "";
    $("relExclude").value = repo ? repo.exclude_globs : "";
    $("relStable").checked = repo ? repo.watch_stable : true;
    $("relPre").checked = repo ? repo.watch_prereleases : false;
    $("relNotes").checked = repo ? repo.post_notes : true;
    $("relVerify").checked = repo ? repo.verify_sha256 : true;
    $("relEnabled").checked = repo ? repo.enabled : true;
    $("relPreviewBox").classList.add("hidden");
    $("relRepoError").classList.add("hidden");
    $("relRepoOverlay").classList.remove("hidden");
    $("relRepoOverlay").setAttribute("aria-hidden", "false");
    await fillPostableChannels("relChannel", repo?.target_channel_id || "", repo?.target_channel_title, relDefaultLabel());
    await fillPostableChannels("relPreChannel", repo?.prerelease_channel_id || "", repo?.prerelease_channel_title, tr("rel.sameAsAbove"));
  }

  async function saveRepo() {
    const err = $("relRepoError");
    err.classList.add("hidden");
    const payload = {
      include_globs: $("relInclude").value.trim(),
      exclude_globs: $("relExclude").value.trim(),
      watch_stable: $("relStable").checked,
      watch_prereleases: $("relPre").checked,
      post_notes: $("relNotes").checked,
      verify_sha256: $("relVerify").checked,
      enabled: $("relEnabled").checked,
      target_channel_id: $("relChannel").value,
      target_channel_title: selectedTitle("relChannel"),
      prerelease_channel_id: $("relPreChannel").value,
      prerelease_channel_title: selectedTitle("relPreChannel"),
    };
    $("btnRelRepoSave").disabled = true;
    try {
      if (state.rel.editingId) {
        await api("PATCH", `/api/releases/repos/${state.rel.editingId}`, payload);
      } else {
        payload.slug = $("relSlug").value.trim();
        const res = await api("POST", "/api/releases/repos", payload);
        showRelNotice(tr("rel.added", { slug: res.repo.slug }), true);
      }
      closeOverlay("relRepoOverlay");
      loadReleases();
    } catch (e) {
      err.textContent = e.message;
      err.classList.remove("hidden");
    } finally {
      $("btnRelRepoSave").disabled = false;
    }
  }

  async function previewRepo() {
    const box = $("relPreviewBox");
    const err = $("relRepoError");
    err.classList.add("hidden");
    try {
      const res = await api("POST", "/api/releases/preview", {
        slug: $("relSlug").value.trim(),
        include_globs: $("relInclude").value.trim(),
        exclude_globs: $("relExclude").value.trim(),
      });
      box.classList.remove("hidden");
      if (!res.release) {
        box.innerHTML = `<div class="muted small">${escHtml(tr("relRepo.noReleases"))}</div>`;
        return;
      }
      const matched = res.assets.filter((a) => a.matched);
      const reasons = { matched: "relRepo.willPost", excluded: "relRepo.excluded", "no include match": "relRepo.noMatch" };
      box.innerHTML = `
        <div class="scan-summary">
          <strong>${escHtml(tr("relRepo.previewOf", { tag: res.release.tag_name }))}</strong>
          <span class="mono-dim">${escHtml(tr("relRepo.previewCount", { n: matched.length, total: res.assets.length }))}</span>
        </div>
        ${res.assets
          .map(
            (a) => `
          <div class="rel-preview-row ${a.matched ? "" : "rel-preview-row--miss"}">
            <span>${escHtml(a.name)}</span><span>${escHtml(a.size_human)}</span><span>${escHtml(tr(reasons[a.reason] || "relRepo.noMatch"))}</span>
          </div>`
          )
          .join("") || `<div class="muted small">${escHtml(tr("relRepo.noAssets"))}</div>`}`;
    } catch (e) {
      err.textContent = e.message;
      err.classList.remove("hidden");
    }
  }

  async function openExplorer(repo) {
    state.rel.exploring = repo;
    $("relExplorerSub").textContent = repo.slug;
    $("relExplorerError").classList.add("hidden");
    $("relExplorerList").innerHTML = `<div class="muted small">${escHtml(tr("relEx.loading"))}</div>`;
    $("relExplorerOverlay").classList.remove("hidden");
    $("relExplorerOverlay").setAttribute("aria-hidden", "false");
    try {
      const res = await api("GET", `/api/releases/repos/${repo.id}/releases`);
      const rows = res.releases || [];
      const statusText = (s) => (["new", "seen", "skipped", "queued"].includes(s) ? tr(`relStatus.${s}`) : statusLabel(s));
      $("relExplorerList").innerHTML =
        rows
          .map(
            (r) => `
          <div class="rel-ex-row">
            <div>
              <div class="rel-ex-tag">${escHtml(r.tag_name)} ${r.prerelease ? `<span class="badge badge--amber">${escHtml(tr("rel.beta"))}</span>` : ""}</div>
              <div class="muted small">${escHtml(r.name || "")} · ${escHtml(r.published_at ? new Date(r.published_at).toLocaleDateString() : "")}</div>
            </div>
            <span class="mono-dim small">${escHtml(tr("relEx.files", { n: r.matched_count, size: fmtBytes(r.matched_bytes) }))}</span>
            <span class="badge ${statusBadgeClass(r.status)}">${escHtml(statusText(r.status))}</span>
            <div class="rel-ex-actions">
              <button class="btn btn--primary btn--xs" type="button" data-post="${r.id}">${escHtml(tr("relEx.post"))}</button>
              <button class="btn btn--ghost btn--xs" type="button" data-dry="${r.id}">${escHtml(tr("relEx.dryRun"))}</button>
            </div>
          </div>`
          )
          .join("") || `<div class="muted small">${escHtml(tr("relEx.none"))}</div>`;
      $("relExplorerList").querySelectorAll("[data-post],[data-dry]").forEach((btn) => {
        btn.onclick = () => postRelease(repo, Number(btn.dataset.post || btn.dataset.dry), Boolean(btn.dataset.dry));
      });
    } catch (err) {
      $("relExplorerList").innerHTML = "";
      $("relExplorerError").textContent = err.message;
      $("relExplorerError").classList.remove("hidden");
    }
  }

  async function postRelease(repo, releaseId, dryRun) {
    try {
      const res = await api("POST", `/api/releases/repos/${repo.id}/post`, { release_id: releaseId, dry_run: dryRun });
      state.selectedJobId = res.job.id;
      showRelNotice(tr("rel.postQueued", { name: res.job.name }), true);
      openExplorer(repo);
    } catch (err) {
      $("relExplorerError").textContent = err.message;
      $("relExplorerError").classList.remove("hidden");
    }
  }

  /* ---------- Stable bundles ---------- */
  async function loadBundles() {
    try {
      const res = await api("GET", "/api/bundles");
      state.bun = res;
      renderBundles();
    } catch (err) {
      showRelNotice(err.message, false);
    }
  }

  function renderBundles() {
    const res = state.bun;
    if (!res) return;
    const s = res.settings || {};
    const bits = [];
    bits.push(tr(s.bundle_watch_enabled ? "bun.autoOn" : "bun.autoOff"));
    bits.push(s.bundle_watch_dir ? (s.watch_dir_ok ? s.bundle_watch_dir : tr("bun.dirMissing", { dir: s.bundle_watch_dir })) : tr("bun.noDir"));
    bits.push(tr("bun.postsTo", { channel: s.bundle_channel_title || s.bundle_channel_id || tr("rel.notSet") }));
    $("bunStatusLine").textContent = bits.join(" · ");

    const list = $("bunFolderList");
    const folders = res.folders || [];
    if (!s.watch_dir_ok) {
      list.innerHTML = `<div class="muted small">${escHtml(tr("bun.setupHint"))}</div>`;
      return;
    }
    if (!folders.length) {
      list.innerHTML = `<div class="muted small">${escHtml(tr("bun.noFolders"))}</div>`;
      return;
    }
    const stateText = (st) =>
      ["waiting", "ready", "rebuilt"].includes(st) ? tr(`bunState.${st}`) : st === "completed" ? tr("bunState.posted") : statusLabel(st);
    const stateClass = (st) =>
      st === "completed" ? "badge--teal" : st === "failed" || st === "rebuilt" ? "badge--crimson" : st === "waiting" ? "badge--neutral" : "badge--amber";
    const btn = (name, mode, key, style) =>
      `<button class="btn ${style} btn--xs" type="button" data-bun="${escHtml(name)}" data-mode="${mode}">${escHtml(tr(key))}</button>`;

    list.innerHTML = folders
      .map((f) => {
        let info = "";
        if (f.state === "waiting") info = tr("bun.infoWaiting");
        else if (f.error && f.state === "failed") info = f.error;
        else if (f.header_msg_id) info = tr("bun.infoPosted", { id: f.header_msg_id, time: fmtClock(f.posted_at) });
        if (f.last_test) info += `${info ? " · " : ""}${tr(f.last_test.kind === "test" ? "bun.lastTest" : "bun.lastDry", { status: statusLabel(f.last_test.status) })}`;
        const actions = [];
        if (f.ready) {
          if (f.state === "ready") actions.push(btn(f.name, "post", "bun.postNow", "btn--primary"));
          else if (["completed", "rebuilt", "failed", "cancelled"].includes(f.state)) actions.push(btn(f.name, "post", "bun.postAgain", "btn--secondary"));
          actions.push(btn(f.name, "test", "bun.test", "btn--ghost"));
          actions.push(btn(f.name, "dry_run", "relEx.dryRun", "btn--ghost"));
        }
        return `
          <div class="bun-row">
            <span class="bun-name">${escHtml(f.name)}</span>
            <span><span class="badge ${stateClass(f.state)}">${escHtml(stateText(f.state))}</span></span>
            <span class="bun-info ${f.state === "failed" ? "bun-info--error" : ""}" title="${escHtml(info)}">${escHtml(info)}</span>
            <span class="rel-ex-actions">${actions.join("")}</span>
          </div>`;
      })
      .join("");
    list.querySelectorAll("[data-bun]").forEach((b) => {
      b.onclick = () => bundleAction(b.dataset.bun, b.dataset.mode);
    });
  }

  async function bundleAction(name, mode) {
    const s = state.bun?.settings || {};
    if (mode === "post") {
      const channel = s.bundle_channel_title || s.bundle_channel_id || "?";
      if (!confirm(tr("bun.confirmPost", { name, channel }))) return;
    }
    showRelNotice("");
    try {
      const res = await api("POST", "/api/bundles/post", { folder: name, mode });
      state.selectedJobId = res.job.id;
      showRelNotice(tr("rel.postQueued", { name: res.job.name }), true);
    } catch (err) {
      showRelNotice(err.message, false);
    }
    loadBundles();
  }

  async function openBundleSettings() {
    $("bunSettingsMsg").classList.add("hidden");
    $("bunSettingsOverlay").classList.remove("hidden");
    $("bunSettingsOverlay").setAttribute("aria-hidden", "false");
    const s = (await api("GET", "/api/bundles")).settings || {};
    $("bunDir").value = s.bundle_watch_dir || "";
    $("bunInclude").value = s.bundle_include ?? "*.zip";
    $("bunExclude").value = s.bundle_exclude ?? "*-source-*";
    $("bunMarker").value = s.bundle_marker || "READY";
    $("bunReadmeFile").checked = Boolean(s.bundle_readme_as_file);
    $("bunAnnounce").checked = s.bundle_announcement !== false;
    $("bunCaption").value = s.bundle_caption_style === "name" ? "name" : "full";
    $("bunManifest").checked = Boolean(s.bundle_post_manifest);
    $("bunEnabled").checked = Boolean(s.bundle_watch_enabled);
    await fillPostableChannels("bunChannel", s.bundle_channel_id || "", s.bundle_channel_title, tr("rel.notSet"));
    const testLabel = s.test_fallback_title ? tr("rel.defaultNamed", { name: s.test_fallback_title }) : tr("rel.notSet");
    await fillPostableChannels("bunTestChannel", s.bundle_test_channel_id || "", s.bundle_test_channel_title, testLabel);
  }

  async function saveBundleSettings() {
    const body = {
      bundle_watch_dir: $("bunDir").value.trim(),
      bundle_channel_id: $("bunChannel").value,
      bundle_channel_title: selectedTitle("bunChannel"),
      bundle_test_channel_id: $("bunTestChannel").value,
      bundle_test_channel_title: selectedTitle("bunTestChannel"),
      bundle_include: $("bunInclude").value.trim(),
      bundle_exclude: $("bunExclude").value.trim(),
      bundle_marker: $("bunMarker").value.trim() || "READY",
      bundle_readme_as_file: $("bunReadmeFile").checked,
      bundle_announcement: $("bunAnnounce").checked,
      bundle_caption_style: $("bunCaption").value,
      bundle_post_manifest: $("bunManifest").checked,
      bundle_watch_enabled: $("bunEnabled").checked,
    };
    if (body.bundle_watch_enabled && (!body.bundle_watch_dir || !body.bundle_channel_id)) {
      showAlert("bunSettingsMsg", tr("bun.errEnable"), false);
      return;
    }
    try {
      await api("PUT", "/api/settings", body);
      showAlert("bunSettingsMsg", tr("relSet.saved"), true);
      loadBundles();
    } catch (err) {
      showAlert("bunSettingsMsg", err.message, false);
    }
  }

  /* ---------- Release link (one-off post from a pasted GitHub link) ---------- */
  async function openLinkPanel() {
    state.rel.link = null;
    $("relLinkUrl").value = "";
    $("relLinkInfo").classList.add("hidden");
    $("relLinkFilesBox").classList.add("hidden");
    $("relLinkError").classList.add("hidden");
    $("relLinkOverlay").classList.remove("hidden");
    $("relLinkOverlay").setAttribute("aria-hidden", "false");
    $("relLinkUrl").focus();
    const st = state.rel.status || {};
    await fillPostableChannels("relLinkChannel", st.default_channel_id || "", st.default_channel_title, tr("link.chooseChannel"));
  }

  function showLinkError(msg) {
    const el = $("relLinkError");
    el.textContent = msg || "";
    el.classList.toggle("hidden", !msg);
  }

  async function loadLink() {
    showLinkError("");
    const url = $("relLinkUrl").value.trim();
    if (!url) return showLinkError(tr("link.errUrl"));
    $("btnRelLinkLoad").disabled = true;
    $("relLinkInfo").classList.remove("hidden");
    $("relLinkInfo").innerHTML = `<div class="muted small">${escHtml(tr("link.loading"))}</div>`;
    try {
      const res = await api("POST", "/api/releases/link/preview", { url });
      state.rel.link = { ...res, url, selected: new Set(res.preselect || []) };
      const r = res.release;
      $("relLinkInfo").innerHTML = `
        <div class="rel-link-head">
          <span class="rel-link-title">${escHtml(r.name)} <code>${escHtml(r.tag_name)}</code>
            ${r.prerelease ? `<span class="badge badge--amber">${escHtml(tr("rel.beta"))}</span>` : ""}</span>
          <span class="mono-dim small">${escHtml(res.slug)} · ${escHtml(r.published_at ? new Date(r.published_at).toLocaleDateString() : "")}
            · <a href="${escHtml(r.html_url)}" target="_blank" rel="noopener">${escHtml(tr("link.openOnGithub"))}</a></span>
        </div>
        ${r.notes ? `<div class="rel-link-notes">${escHtml(r.notes)}</div>` : ""}`;
      renderLinkFiles();
    } catch (err) {
      $("relLinkInfo").classList.add("hidden");
      $("relLinkFilesBox").classList.add("hidden");
      showLinkError(err.message);
    } finally {
      $("btnRelLinkLoad").disabled = false;
    }
  }

  function renderLinkFiles() {
    const link = state.rel.link;
    if (!link) return;
    $("relLinkFilesBox").classList.remove("hidden");
    const list = $("relLinkFiles");
    if (!link.assets.length) {
      list.innerHTML = `<div class="muted small">${escHtml(tr("link.noFiles"))}</div>`;
    } else {
      list.innerHTML = link.assets
        .map((a) => {
          const on = link.selected.has(a.name);
          return `
            <label class="dl-row ${on ? "dl-row--selected" : ""}" title="${escHtml(a.name)}">
              <input type="checkbox" data-name="${escHtml(a.name)}" ${on ? "checked" : ""} />
              <span class="dl-name">${escHtml(a.name)}</span>
              <span>${escHtml(a.size_human)}</span>
              <span></span><span></span>
            </label>`;
        })
        .join("");
      list.querySelectorAll("input[data-name]").forEach((cb) => {
        cb.onchange = () => {
          if (cb.checked) link.selected.add(cb.dataset.name);
          else link.selected.delete(cb.dataset.name);
          cb.closest(".dl-row").classList.toggle("dl-row--selected", cb.checked);
          updateLinkCount();
        };
      });
    }
    $("relLinkAll").checked = link.assets.length > 0 && link.selected.size === link.assets.length;
    updateLinkCount();
  }

  function updateLinkCount() {
    const link = state.rel.link;
    if (!link) return;
    const bytes = link.assets.filter((a) => link.selected.has(a.name)).reduce((s, a) => s + a.size, 0);
    $("relLinkCount").textContent = tr("link.selected", { n: link.selected.size, total: link.assets.length, size: fmtBytes(bytes) });
  }

  async function postLink(dryRun) {
    showLinkError("");
    const link = state.rel.link;
    if (!link) return showLinkError(tr("link.errLoadFirst"));
    if (!$("relLinkChannel").value) return showLinkError(tr("link.errChannel"));
    const btn = dryRun ? $("btnRelLinkDry") : $("btnRelLinkPost");
    btn.disabled = true;
    try {
      const res = await api("POST", "/api/releases/link/post", {
        url: link.url,
        release_id: link.release.id,
        asset_names: link.assets.filter((a) => link.selected.has(a.name)).map((a) => a.name),
        channel_id: $("relLinkChannel").value,
        channel_title: selectedTitle("relLinkChannel"),
        post_notes: $("relLinkNotes").checked,
        verify_sha256: $("relLinkVerify").checked,
        dry_run: dryRun,
      });
      state.selectedJobId = res.job.id;
      closeOverlay("relLinkOverlay");
      showRelNotice(tr("rel.postQueued", { name: res.job.name }), true);
    } catch (err) {
      showLinkError(err.message);
    } finally {
      btn.disabled = false;
    }
  }

  async function openRelSettings() {
    $("relSettingsMsg").classList.add("hidden");
    $("relSettingsOverlay").classList.remove("hidden");
    $("relSettingsOverlay").setAttribute("aria-hidden", "false");
    const cfg = await api("GET", "/api/settings");
    $("relPollMinutes").value = cfg.release_poll_minutes || 5;
    $("relWatchEnabled").checked = cfg.release_watch_enabled !== false;
    $("relToken").value = "";
    $("relToken").placeholder = cfg.has_github_token ? tr("relSet.tokenSaved") : "ghp_…";
    await fillPostableChannels("relDefaultChannel", cfg.release_default_channel_id || "", cfg.release_default_channel_title, tr("rel.notSet"));
  }

  async function saveRelSettings() {
    const body = {
      release_default_channel_id: $("relDefaultChannel").value,
      release_default_channel_title: selectedTitle("relDefaultChannel"),
      release_poll_minutes: Number($("relPollMinutes").value) || 5,
      release_watch_enabled: $("relWatchEnabled").checked,
    };
    if ($("relToken").value.trim()) body.github_token = $("relToken").value.trim();
    try {
      await api("PUT", "/api/settings", body);
      showAlert("relSettingsMsg", tr("relSet.saved"), true);
      $("relToken").value = "";
      loadReleases();
    } catch (err) {
      showAlert("relSettingsMsg", err.message, false);
    }
  }

  /* ---------- Language ---------- */
  // Re-draw everything built by this script in the current language. (Static page
  // text is handled by I18N.apply(); server event messages stay in English.)
  function refreshLanguage() {
    document.querySelectorAll(".lang-btn").forEach((b) => {
      const on = b.dataset.lang === I18N.getLang();
      b.classList.toggle("lang-btn--active", on);
      b.setAttribute("aria-pressed", on ? "true" : "false");
    });
    state.renderedJobKey = null; // force a full re-render of the job view
    if (state.snapshot) {
      handleSnapshot(state.snapshot);
    } else {
      renderActiveJob(null, null);
    }
    renderEvents();
    updatePlannedSockets();
    updateDlSelectionLabel();
    if (!$("dlFilesBox").classList.contains("hidden")) renderDlFiles();
    if (state.view === "releases") {
      renderReleases();
      renderBundles();
    }
    // Chat lists include the translated "Saved Messages" entry: rebuild them if loaded.
    if (state.channels.length) loadChannels(false);
    if ($("dlChatSelect").options.length > 1) loadDlChats(false);
  }

  /* ---------- Event Wiring ---------- */
  function bindEvents() {
    document.querySelectorAll(".lang-btn").forEach((b) => {
      b.onclick = () => {
        if (I18N.setLang(b.dataset.lang)) refreshLanguage();
      };
    });

    document.querySelectorAll(".suite-tab").forEach((b) => {
      b.onclick = () => setView(b.dataset.view);
    });
    $("btnRelAdd").onclick = () => openRepoEditor(null);
    $("btnRelImport").onclick = importReleaseRelay;
    $("btnRelSettings").onclick = openRelSettings;
    $("btnRelCheckAll").onclick = async () => {
      showRelNotice("");
      try {
        const res = await api("POST", "/api/releases/check");
        showRelNotice(res.queued ? trn("rel.queuedN", res.queued) : tr("rel.nothingNewAll"), true);
      } catch (err) {
        showRelNotice(err.message, false);
      }
      loadReleases();
    };
    $("btnBunSettings").onclick = openBundleSettings;
    $("btnBunSettingsSave").onclick = saveBundleSettings;
    $("btnBunBrowse").onclick = () => openFsBrowser("bunDir", true);
    $("btnBunScan").onclick = async () => {
      showRelNotice("");
      try {
        const res = await api("POST", "/api/bundles/scan");
        showRelNotice(res.queued ? trn("bun.queuedN", res.queued) : tr("bun.nothingNew"), true);
      } catch (err) {
        showRelNotice(err.message, false);
      }
      loadBundles();
    };
    $("btnRelLink").onclick = openLinkPanel;
    $("btnRelLinkLoad").onclick = loadLink;
    $("relLinkUrl").onkeydown = (e) => {
      if (e.key === "Enter") loadLink();
    };
    $("relLinkAll").onchange = () => {
      const link = state.rel.link;
      if (!link) return;
      link.selected = new Set($("relLinkAll").checked ? link.assets.map((a) => a.name) : []);
      renderLinkFiles();
    };
    $("btnRelLinkPost").onclick = () => postLink(false);
    $("btnRelLinkDry").onclick = () => postLink(true);
    $("btnRelRepoSave").onclick = saveRepo;
    $("btnRelPreview").onclick = previewRepo;
    $("btnRelSettingsSave").onclick = saveRelSettings;
    // Keep the Releases view current (posted counts, last check) while it's open.
    setInterval(() => {
      const busy = document.querySelector(".overlay:not(.hidden)");
      if (state.view === "releases" && !busy) loadReleases();
    }, 15000);

    $("btnOpenComposer").onclick = openComposer;
    $("btnOpenSettings").onclick = openSettings;

    $("btnOpenDownloader").onclick = openDownloader;
    $("btnDlRefreshChats").onclick = () => loadDlChats(true);
    $("btnDlLoadFiles").onclick = () => loadDlFiles(true);
    $("dlSearch").onkeydown = (e) => {
      if (e.key === "Enter") loadDlFiles(true);
    };
    $("btnDlMore").onclick = () => loadDlFiles(false);
    $("dlSelectAll").onchange = () => {
      const on = $("dlSelectAll").checked;
      state.dl.files.forEach((f) => (on ? state.dl.selected.set(f.message_id, f) : state.dl.selected.delete(f.message_id)));
      renderDlFiles();
    };
    $("btnDlBrowse").onclick = () => openFsBrowser("dlDestDir", true);
    $("dlParallelFiles").oninput = updateDlTuning;
    $("dlWorkersPerFile").oninput = updateDlTuning;
    $("btnSubmitDownload").onclick = submitDownload;
    $("dlExtract").onchange = () => {
      $("dlDeleteAfter").disabled = !$("dlExtract").checked;
      if (!$("dlExtract").checked) $("dlDeleteAfter").checked = false;
    };
    $("accountPill").onclick = openSettings;

    document.querySelectorAll("[data-close]").forEach((btn) => {
      btn.onclick = () => closeOverlay(btn.dataset.close);
    });
    document.querySelectorAll(".overlay").forEach((ov) => {
      ov.onclick = (e) => {
        if (e.target === ov) closeOverlay(ov.id);
      };
    });

    document.querySelectorAll(".mode-tab").forEach((tab) => {
      tab.onclick = () => setComposerMode(tab.dataset.mode);
    });

    $("jobParallelFiles").oninput = updatePlannedSockets;
    $("jobWorkersPerFile").oninput = updatePlannedSockets;
    $("jobCooldown").oninput = updatePlannedSockets;

    $("btnBrowseFs").onclick = () => openFsBrowser("jobSourcePath", false);
    $("btnScanSource").onclick = scanCurrentSource;
    $("btnRefreshChannels").onclick = () => loadChannels(true);
    $("btnSubmitJob").onclick = submitJob;

    $("btnFsUp").onclick = () => {
      if (state.fsParent) loadFsDir(state.fsParent);
    };
    $("btnFsSelectDir").onclick = () => {
      if (state.fsPath) {
        $(state.fsTarget.inputId).value = state.fsPath;
        closeOverlay("fsOverlay");
        if (state.fsTarget.inputId === "jobSourcePath") scanCurrentSource();
      }
    };

    $("btnSaveCreds").onclick = async () => {
      const apiId = Number($("cfgApiId").value);
      const apiHash = $("cfgApiHash").value.trim();
      if (!apiId || !apiHash) {
        showAlert("authMessage", tr("settings.errCreds"), false);
        return;
      }
      try {
        const st = await api("POST", "/api/auth/credentials", { api_id: apiId, api_hash: apiHash });
        renderAuthPanel(st);
        showAlert("authMessage", tr("settings.credsSaved"), true);
      } catch (err) {
        showAlert("authMessage", err.message, false);
      }
    };

    $("btnSendCode").onclick = async () => {
      const phone = $("authPhone").value.trim();
      if (!phone) {
        showAlert("authMessage", tr("settings.errPhone"), false);
        return;
      }
      try {
        await api("POST", "/api/auth/start", { phone });
        $("authCodeStep").classList.remove("hidden");
        showAlert("authMessage", tr("settings.codeSent", { phone }), true);
      } catch (err) {
        showAlert("authMessage", err.message, false);
      }
    };

    $("btnVerifyCode").onclick = async () => {
      const code = $("authCode").value.trim();
      const password = $("auth2fa").value || null;
      try {
        const res = await api("POST", "/api/auth/verify", { code, password });
        if (res.step === "2fa_required") {
          showAlert("authMessage", tr("settings.need2fa"), false);
          $("auth2fa").focus();
        } else if (res.step === "authorized") {
          renderAuthPanel(res.status);
          showAlert("authMessage", tr("settings.signedIn"), true);
          loadChannels(true);
        }
      } catch (err) {
        showAlert("authMessage", err.message, false);
      }
    };

    $("btnLogout").onclick = async () => {
      const st = await api("POST", "/api/auth/logout");
      renderAuthPanel(st);
      showAlert("authMessage", tr("settings.signedOut"), true);
    };

    $("btnSaveEngine").onclick = async () => {
      try {
        await api("PUT", "/api/settings", {
          seven_zip_path: $("cfgSevenZip").value.trim(),
          staging_dir: $("cfgStagingDir").value.trim(),
          max_total_sockets: Number($("cfgMaxSockets").value),
          commit_cooldown_s: Number($("cfgDefaultCooldown").value),
          auto_stepdown_on_flood: $("cfgAutoStepdown").checked,
        });
        showAlert("engineMessage", tr("settings.engineSaved"), true);
      } catch (err) {
        showAlert("engineMessage", err.message, false);
      }
    };

    $("btnSimFlood").onclick = () => api("POST", "/api/debug/simulate-flood?seconds=4");

    window.addEventListener("resize", () => {
      if (state.snapshot?.telemetry) {
        drawSpeedChart(state.snapshot.telemetry.history || [], state.snapshot.telemetry.max_sockets || 16);
      }
    });
  }

  I18N.apply();
  bindEvents();
  refreshLanguage();
  setView(localStorage.getItem("tf.view") || "transfers");
  connectWs();
})();
