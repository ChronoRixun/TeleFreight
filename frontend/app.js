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
  };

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
      $("wsLabel").textContent = "Live telemetry (2 Hz)";
    };

    ws.onclose = () => {
      $("wsDot").className = "dot dot--warn";
      $("wsLabel").textContent = "Reconnecting…";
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
        tierBadge.textContent = "PREMIUM · 4 GB";
      } else {
        tierBadge.className = "badge badge--neutral";
        tierBadge.textContent = "STANDARD · 2 GB";
      }
    } else {
      pill.className = "status-pill status-pill--offline";
      pillText.textContent = acc.has_credentials ? "Sign in required" : "Configure Telegram API";
      tierBadge.className = "badge badge--neutral";
      tierBadge.textContent = "NOT CONNECTED";
    }

    cryptgBadge.className = acc.cryptg_enabled ? "badge badge--teal" : "badge badge--crimson";
    cryptgBadge.textContent = acc.cryptg_enabled ? "CRYPTG ON" : "PYAES FALLBACK";

    const flood = snap.telemetry?.flood_wait_s || 0;
    const fb = $("floodBanner");
    if (flood > 0.1) {
      fb.classList.remove("hidden");
      $("floodBannerText").textContent = `${snap.telemetry.flood_reason || "FLOOD WAIT"} · ${Math.ceil(flood)}s`;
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
      $("kpiNextCommit").textContent = `${aj.parts_posted || 0}/${aj.parts.length} saved`;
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
      case "hashing": return "badge--amber";
      case "flood_wait":
      case "failed": return "badge--crimson";
      default: return "badge--neutral";
    }
  }

  function renderJobRoster(snap) {
    const jobs = snap.jobs || [];
    $("jobCountBadge").textContent = `${jobs.length} job${jobs.length === 1 ? "" : "s"}`;
    const listEl = $("jobList");

    if (jobs.length === 0) {
      listEl.innerHTML = `
        <div class="empty-roster">
          <p>No upload manifests queued.</p>
          <p class="muted">Create a job to push split mod archives concurrently while keeping channel order intact.</p>
          <button id="btnEmptyNewJob" class="btn btn--primary btn--sm" type="button">Create First Job</button>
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
        const dryTag = j.dry_run ? `<span class="badge badge--amber">DRY</span> ` : "";
        const dlTag = isDownload(j) ? `<span class="badge badge--teal">&darr; DL</span> ` : "";
        const chatLabel = escHtml(j.target_channel_title || j.target_channel_id);
        return `
          <div class="job-card ${selected}" data-job-id="${escHtml(j.id)}">
            <div class="job-card-top">
              <div class="job-card-name">${dlTag}${dryTag}${escHtml(j.name)}</div>
              <span class="badge ${statusBadgeClass(j.status)}">${escHtml(j.status.toUpperCase())}</span>
            </div>
            <div class="job-card-meta">
              <span>${isDownload(j) ? `From ${chatLabel}` : chatLabel}</span>
              <span>${j.parts_posted || 0}/${j.parts_total || 0} ${isDownload(j) ? "saved" : "posted"}</span>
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
      return `<div class="muted small">Parts will appear here once 7-Zip splitting completes.</div>`;
    }
    return parts
      .map((p) => {
        const pct = p.size_bytes > 0 ? Math.min(100, Math.round((p.uploaded_bytes / p.size_bytes) * 100)) : 0;
        const idxStr = String(p.part_index).padStart(2, "0");
        const css = PART_CSS[p.status] || p.status;
        const done = css === "posted" || p.status === "staged";
        let tagLabel = p.status;
        let holdNote = "";
        if (p.status === "saved") {
          tagLabel = "SAVED";
        } else if (p.status === "downloading") {
          tagLabel = p.speed_mbps > 0 ? `${p.speed_mbps.toFixed(1)} MB/s` : `${pct}%`;
        } else if (p.status === "staged") {
          tagLabel = "STAGED";
          holdNote = `<div class="part-hold-note">ORDER HOLD &middot; waiting for #${String(nextCommit).padStart(2, "0")}</div>`;
        } else if (p.status === "posted") {
          tagLabel = p.tg_message_id ? `MSG #${p.tg_message_id}` : "POSTED";
        } else if (p.status === "uploading") {
          tagLabel = p.speed_mbps > 0 ? `${p.speed_mbps.toFixed(1)} MB/s` : `${pct}%`;
        } else if (p.status === "committing") {
          tagLabel = "POSTING…";
        }

        return `
          <div class="part-tile part-tile--${escHtml(css)}" title="${escHtml(p.filename)}${p.error_message ? "\nError: " + p.error_message : ""}">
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
    if (isDownload(job)) {
      return `
        From: <strong>${escHtml(job.target_channel_title || job.target_channel_id)}</strong>
        &nbsp;&rarr;&nbsp; <span class="mono">${escHtml(job.source_path)}</span>
        &nbsp;&middot;&nbsp; ${fmtBytes(job.uploaded_bytes)} / ${fmtBytes(job.total_bytes)} (${totalPct.toFixed(1)}%)
        &nbsp;&middot;&nbsp; ${job.parts_posted || 0}/${partCount} saved`;
    }
    return `
        Target: <strong>${escHtml(job.target_channel_title || job.target_channel_id)}</strong>
        &nbsp;&middot;&nbsp; ${fmtBytes(job.uploaded_bytes)} / ${fmtBytes(job.total_bytes)} (${totalPct.toFixed(1)}%)
        &nbsp;&middot;&nbsp; ${job.parts_posted || 0}/${partCount} posted`;
  }

  function renderActiveJob(job, telemetry) {
    const wrap = $("activeJobContainer");
    if (!job) {
      if (state.renderedJobKey !== "__empty__") {
        state.renderedJobKey = "__empty__";
        wrap.innerHTML = `
          <div class="deck-empty-state">
            <div class="deck-empty-inner">
              <h3>Ready for heavy cargo</h3>
              <p>
                TeleFreight decouples parallel <code>upload.saveBigFilePart</code> transfers from sequential
                <code>messages.sendMedia</code> channel commits. Parts upload at multi-socket speed and hold in the order buffer until their turn to post.
              </p>
              <div class="empty-cta-row">
                <button id="btnDeckNewJob" class="btn btn--primary" type="button">+ New Upload Job</button>
                <button id="btnDeckDownload" class="btn btn--secondary" type="button">&darr; Download Files</button>
                <button id="btnDeckAuth" class="btn btn--ghost" type="button">Sign in to Telegram</button>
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
      if ((job.status === "splitting" || job.status === "extracting") && $("splitPctLabel") && $("splitPctBar")) {
        const pct = telemetry?.split_pct || 0;
        $("splitPctLabel").textContent = `${pct}%`;
        $("splitPctBar").style.width = `${pct}%`;
      }
      return;
    }

    state.renderedJobKey = structuralKey;
    const isRunning = ["running", "splitting", "hashing", "extracting", "flood_wait", "queued"].includes(job.status);
    const canResume = ["paused", "failed"].includes(job.status);
    const isTerminal = ["completed", "cancelled"].includes(job.status);

    const bannerTitle =
      job.status === "extracting"
        ? `7-ZIP EXTRACTING INTO ${escHtml(job.source_path)}`
        : `7-ZIP VOLUME SPLITTING (-mx=${job.compression_level}, ${job.split_volume_mb} MiB)`;
    const splitBanner =
      job.status === "splitting" || job.status === "extracting"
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

    const controlStrip = isTerminal
      ? `
      <div class="live-tune-bar">
        <div class="tune-group mono-dim">
          <span>Mode: <strong style="color:var(--ink-primary)">${isDownload(job) ? "Download" : job.mode === "autosplit" ? "Auto-Split 7z" : "Pre-Split"}</strong></span>
          <span>Concurrency: <strong style="color:var(--ink-primary)">${job.parallel_files} &times; ${job.workers_per_file} sockets</strong></span>
          ${elapsedSec !== null ? `<span>Duration: <strong style="color:var(--ink-primary)">${fmtEta(elapsedSec)}</strong></span>` : ""}
          <span>Checksums: <strong style="color:var(--ink-primary)">${job.compute_sha256 ? (isDownload(job) ? "Verify .sha256" : "SHA-256") : "Off"}</strong></span>
          ${isDownload(job) ? `<span>Extract: <strong style="color:var(--ink-primary)">${job.extract ? (job.delete_after_extract ? "Yes, then delete volumes" : "Yes") : "Off"}</strong></span>` : ""}
        </div>
        <span class="mono-dim">${escHtml(job.source_path)}</span>
      </div>`
      : `
      <div class="live-tune-bar">
        <div class="tune-group">
          <label class="tune-inline">
            <span>Parallel Files</span>
            <input id="liveParallel" type="number" min="1" max="6" value="${job.parallel_files}" />
          </label>
          <label class="tune-inline">
            <span>Sockets / File</span>
            <input id="liveWorkers" type="number" min="1" max="20" value="${job.workers_per_file}" />
          </label>
          ${isDownload(job) ? "" : `
          <label class="tune-inline">
            <span>Commit Cooldown (s)</span>
            <input id="liveCooldown" type="number" min="0.5" max="30" step="0.5" value="${job.commit_cooldown_s}" />
          </label>`}
        </div>
        <button id="btnApplyTune" class="btn btn--secondary btn--xs" type="button">Apply Live Tuning</button>
      </div>`;

    wrap.innerHTML = `
      <div class="active-header">
        <div>
          <div class="active-title-row">
            <h3 class="active-title">${escHtml(job.name)}</h3>
            <span class="badge ${statusBadgeClass(job.status)}">${escHtml(job.status.toUpperCase())}</span>
            ${job.dry_run ? `<span class="badge badge--amber">DRY RUN</span>` : ""}
            ${job.manifest_msg_id ? `<span class="badge badge--teal">MANIFEST #${job.manifest_msg_id}</span>` : ""}
          </div>
          <div id="activeSubLine" class="active-sub">${subLineHtml(job, totalPct, parts.length)}</div>
        </div>
        <div class="active-controls">
          ${isRunning ? `<button id="btnPauseJob" class="btn btn--secondary btn--sm" type="button">Pause</button>` : ""}
          ${canResume ? `<button id="btnResumeJob" class="btn btn--primary btn--sm" type="button">Resume</button>` : ""}
          ${!isTerminal ? `<button id="btnCancelJob" class="btn btn--ghost btn--sm" type="button">Cancel</button>` : ""}
          <button id="btnDeleteJob" class="btn btn--danger btn--sm" type="button">Remove</button>
        </div>
      </div>

      ${controlStrip}
      ${splitBanner}
      ${errorBanner}

      <div class="conveyor-section">
        <div class="conveyor-head">
          ${isDownload(job) ? `
          <h4>Download Files (${parts.length} File${parts.length === 1 ? "" : "s"})</h4>
          <div class="conveyor-legend">
            <span><i class="c-dot c-dot--posted"></i>Saved</span>
            <span><i class="c-dot c-dot--uploading"></i>Downloading</span>
            <span><i class="c-dot c-dot--queued"></i>Queued</span>
          </div>` : `
          <h4>Cargo Conveyor Matrix (${parts.length} Volume${parts.length === 1 ? "" : "s"})</h4>
          <div class="conveyor-legend">
            <span><i class="c-dot c-dot--posted"></i>Posted</span>
            <span><i class="c-dot c-dot--staged"></i>Staged (Order Hold)</span>
            <span><i class="c-dot c-dot--uploading"></i>Uploading</span>
            <span><i class="c-dot c-dot--queued"></i>Queued</span>
          </div>`}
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
    $("logCount").textContent = `${state.events.length} entries`;
    const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 40;
    el.innerHTML = state.events
      .map(
        (ev) => `
        <div class="log-row">
          <span class="log-ts">${fmtTime(ev.created_at)}</span>
          <span class="log-lvl--${escHtml(ev.level)}">${escHtml(ev.level.toUpperCase())}</span>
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
    $("plannedSocketsLabel").textContent = `${pf} file${pf > 1 ? "s" : ""} × ${wf} sockets = ${pf * wf} total streams`;
  }

  async function loadChannels(refresh) {
    try {
      const res = await api("GET", `/api/channels?refresh=${refresh ? "true" : "false"}`);
      state.channels = res.channels || [];
      const sel = $("jobChannelSelect");
      const current = sel.value;
      if (state.channels.length === 0) {
        sel.innerHTML = `<option value="me">Saved Messages (me) — sign in to load channels</option>`;
        return;
      }
      sel.innerHTML = state.channels
        .map((ch) => {
          const tag = ch.kind === "channel" ? "[Channel]" : ch.kind === "supergroup" ? "[Group]" : "";
          const handle = ch.username ? ` @${ch.username}` : "";
          return `<option value="${escHtml(ch.id)}" data-title="${escHtml(ch.title)}">${tag} ${escHtml(ch.title)}${escHtml(handle)}</option>`;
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
            ? `<div class="alert alert--error mt-xs">${scan.oversize_count} file(s) exceed Telegram's ${scan.max_file_human} ceiling. Re-split at &le; 3900 MiB or switch to Auto-Split mode.</div>`
            : "";
        const rows = scan.files
          .map(
            (f) => `
            <div class="scan-row ${f.oversize ? "scan-row--oversize" : ""}">
              <span>#${String(f.index).padStart(2, "0")}</span>
              <span>${escHtml(f.name)}</span>
              <span>${escHtml(f.size_human)}</span>
              <span>${f.oversize ? "OVERSIZE" : `${f.chunks} ch`}</span>
            </div>`
          )
          .join("");
        box.innerHTML = `
          <div class="scan-summary">
            <strong>${scan.file_count} naturally-sorted volume(s) &middot; ${escHtml(scan.total_human)}</strong>
            <span class="mono-dim">Max per file: ${escHtml(scan.max_file_human)}</span>
          </div>
          ${warn}
          <div class="scan-table">${rows || '<div class="muted small">No files found in directory.</div>'}</div>`;
      } else {
        const zWarn = !scan.seven_zip_available
          ? `<div class="alert alert--error mt-xs">7-Zip executable not found. Configure 7z.exe in Account &amp; Engine Settings.</div>`
          : `<div class="mono-dim mt-xs">7-Zip detected: ${escHtml(scan.seven_zip_path)}</div>`;
        box.innerHTML = `
          <div class="scan-summary">
            <strong>${scan.file_count} source file(s) &middot; ${escHtml(scan.total_human)}</strong>
            <span class="badge badge--amber">~${scan.estimated_parts} output volume(s) @ ${scan.split_volume_mb} MiB</span>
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
      errEl.textContent = "Choose or enter a source folder or archive path first.";
      errEl.classList.remove("hidden");
      return;
    }
    if (!name) {
      errEl.textContent = "Enter a package name for this job.";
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
  const CHAT_TAGS = { channel: "[Channel]", supergroup: "[Group]", group: "[Group]", dm: "[DM]", bot: "[Bot]", saved: "" };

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
        showDlError(`Couldn't find other parts of ${packageStem(file.filename)} in this chat.`);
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
    return opt ? opt.dataset.title || opt.textContent.trim() : "Saved Messages";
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
        sel.innerHTML = `<option value="me">Saved Messages (me) — sign in to load chats</option>`;
        return;
      }
      sel.innerHTML = chats
        .map((ch) => {
          const handle = ch.username ? ` @${ch.username}` : "";
          return `<option value="${escHtml(ch.id)}" data-title="${escHtml(ch.title)}">${CHAT_TAGS[ch.kind] || ""} ${escHtml(ch.title)}${escHtml(handle)}</option>`;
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
      list.innerHTML = `<div class="muted small">No files found in this chat${$("dlSearch").value.trim() ? " for that search" : ""}.</div>`;
    } else {
      list.innerHTML = state.dl.files
        .map((f) => {
          const sel = state.dl.selected.has(f.message_id);
          const date = f.date ? new Date(f.date * 1000).toLocaleDateString() : "";
          const caption = f.caption ? `<span class="dl-caption">${escHtml(f.caption.split("\n")[0])}</span>` : "";
          const pkgBtn = packageStem(f.filename)
            ? `<button type="button" class="btn btn--ghost btn--xs dl-pkg-btn" data-pkg="${f.message_id}" title="Select every part of ${escHtml(packageStem(f.filename))}">Package</button>`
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
    $("dlSelectionLabel").textContent = n ? `${n} selected · ${fmtBytes(total)}` : "0 selected";
  }

  async function submitDownload() {
    showDlError("");
    if (!state.dl.selected.size) {
      showDlError("Load a chat's files and select at least one.");
      return;
    }
    const dest = $("dlDestDir").value.trim();
    if (!dest) {
      showDlError("Choose a folder to save the files to.");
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
          const prefix = e.is_dir ? "[DIR] " : "      ";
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
    $("cfgApiHash").placeholder = cfg.has_api_hash ? `Saved (${cfg.api_hash_preview})` : "32-char hex hash";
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
      const tier = auth.is_premium ? "Telegram Premium — 4 GB cap (3900 MiB safe split)" : "Standard Account — 2 GB cap (1950 MiB safe split)";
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

  /* ---------- Event Wiring ---------- */
  function bindEvents() {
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
        showAlert("authMessage", "Enter both API ID and API Hash.", false);
        return;
      }
      try {
        const st = await api("POST", "/api/auth/credentials", { api_id: apiId, api_hash: apiHash });
        renderAuthPanel(st);
        showAlert("authMessage", "API credentials saved. You can now send a login code.", true);
      } catch (err) {
        showAlert("authMessage", err.message, false);
      }
    };

    $("btnSendCode").onclick = async () => {
      const phone = $("authPhone").value.trim();
      if (!phone) {
        showAlert("authMessage", "Enter your phone number with country code (e.g. +12285551234).", false);
        return;
      }
      try {
        await api("POST", "/api/auth/start", { phone });
        $("authCodeStep").classList.remove("hidden");
        showAlert("authMessage", `Login code sent to ${phone}. Check your Telegram app.`, true);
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
          showAlert("authMessage", "Two-step verification enabled — enter your 2FA password and click Complete Sign-In again.", false);
          $("auth2fa").focus();
        } else if (res.step === "authorized") {
          renderAuthPanel(res.status);
          showAlert("authMessage", "Signed in successfully. Channels are ready in the New Job composer.", true);
          loadChannels(true);
        }
      } catch (err) {
        showAlert("authMessage", err.message, false);
      }
    };

    $("btnLogout").onclick = async () => {
      const st = await api("POST", "/api/auth/logout");
      renderAuthPanel(st);
      showAlert("authMessage", "Signed out.", true);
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
        showAlert("engineMessage", "Engine defaults saved.", true);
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

  bindEvents();
  connectWs();
})();
