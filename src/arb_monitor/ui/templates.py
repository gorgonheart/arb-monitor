"""Self-contained offline HTML/CSS/JS template for the Phase 2 read-only console."""


def render_console_html() -> str:
    """Return a zero-CDN 4-tab operator console HTML page."""
    return """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>arb-monitor Phase 2 — Multi-Hop Arbitrage & Trial Handoff Console</title>
  <style>
    :root {
      --bg: #0d1117;
      --panel: #161b22;
      --border: #30363d;
      --text: #e6edf3;
      --muted: #8b949e;
      --accent: #58a6ff;
      --green: #3fb950;
      --amber: #d29922;
      --red: #f85149;
      --purple: #bc8cff;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0; font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: var(--bg); color: var(--text); font-size: 14px;
    }
    header {
      display: flex; justify-content: space-between; align-items: center;
      padding: 12px 20px; border-bottom: 1px solid var(--border); background: var(--panel);
    }
    .brand { font-weight: 700; font-size: 16px; display: flex; align-items: center; gap: 10px; }
    .pill {
      display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600;
      border: 1px solid var(--border); background: #21262d;
    }
    .pill.tier-a { color: var(--green); border-color: var(--green); }
    .pill.tier-b { color: var(--amber); border-color: var(--amber); }
    .pill.quarantined { color: var(--purple); border-color: var(--purple); }
    .pill.rejected { color: var(--red); border-color: var(--red); }
    .tabs {
      display: flex; gap: 6px; padding: 10px 20px; border-bottom: 1px solid var(--border);
      background: #10151c;
    }
    .tab-btn {
      background: transparent; color: var(--muted); border: 1px solid transparent;
      padding: 6px 12px; border-radius: 6px; cursor: pointer; font-weight: 600;
    }
    .tab-btn.active { color: var(--text); background: var(--panel); border-color: var(--border); }
    main { padding: 18px 20px; max-width: 1400px; margin: 0 auto; }
    .tab-pane { display: none; }
    .tab-pane.active { display: block; }
    .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin-bottom: 16px; }
    .card {
      background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 12px 14px;
    }
    .card .label { color: var(--muted); font-size: 12px; }
    .card .val { font-size: 20px; font-weight: 700; margin-top: 4px; }
    table { width: 100%; border-collapse: collapse; background: var(--panel); border: 1px solid var(--border); }
    th, td { padding: 8px 10px; border-bottom: 1px solid var(--border); text-align: left; }
    th { color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: 0.03em; }
    tr:hover { background: #1c222b; cursor: pointer; }
    .toolbar { display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px; gap: 10px; }
    .btn {
      background: #21262d; color: var(--text); border: 1px solid var(--border);
      padding: 6px 10px; border-radius: 6px; cursor: pointer; font-size: 12px; font-weight: 600;
    }
    .btn.primary { background: #1f6feb; border-color: #388bfd; }
    .leg-flow { display: flex; flex-wrap: wrap; gap: 10px; margin-top: 12px; }
    .leg-box {
      background: var(--panel); border: 1px solid var(--border); border-radius: 8px;
      padding: 10px 12px; min-width: 220px; flex: 1;
    }
    pre {
      background: #0b0f14; border: 1px solid var(--border); border-radius: 8px;
      padding: 14px; overflow: auto; max-height: 540px; font-size: 12px;
    }
    details { margin-top: 16px; background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 10px 14px; }
    summary { cursor: pointer; font-weight: 600; color: var(--muted); }
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <span>arb-monitor Phase 2</span>
      <span class="pill">READ-ONLY OBSERVATION CONSOLE</span>
    </div>
    <div id="status-line" style="color: var(--muted); font-size: 12px;">Loading status...</div>
  </header>

  <nav class="tabs">
    <button class="tab-btn active" data-tab="board">Top-K Ranked Board</button>
    <button class="tab-btn" data-tab="visualizer">Multi-Hop Visualizer</button>
    <button class="tab-btn" data-tab="inspector">JSON Handoff Inspector</button>
    <button class="tab-btn" data-tab="mappings">L1-L3 Mapping &amp; Wallet Matrix</button>
  </nav>

  <main>
    <section id="tab-board" class="tab-pane active">
      <div class="cards" id="kpi-cards"></div>
      <table>
        <thead>
          <tr>
            <th>Rank</th>
            <th>Token</th>
            <th>Tier</th>
            <th>Score</th>
            <th>Route</th>
            <th>Hops / Legs</th>
            <th>Duration</th>
            <th>Net Spread</th>
            <th>Optimal Profit</th>
            <th>MEV</th>
          </tr>
        </thead>
        <tbody id="top-tbody"></tbody>
      </table>
      <details>
        <summary id="drawer-summary">Quarantined &amp; Rejected Candidates (0)</summary>
        <table style="margin-top: 10px;">
          <thead>
            <tr><th>Token</th><th>Tier</th><th>Score</th><th>Flags / Reasons</th><th>Summary</th></tr>
          </thead>
          <tbody id="rejected-tbody"></tbody>
        </table>
      </details>
    </section>

    <section id="tab-visualizer" class="tab-pane">
      <div class="toolbar">
        <div>
          <strong id="viz-title">Select a candidate from Top-K Board</strong>
          <span id="viz-badges" style="margin-left: 10px;"></span>
        </div>
        <div>
          <button class="btn primary" id="btn-mode-trial">$100 Trial Capital</button>
          <button class="btn" id="btn-mode-optimal">Optimal Capital</button>
        </div>
      </div>
      <div class="leg-flow" id="leg-flow"></div>
    </section>

    <section id="tab-inspector" class="tab-pane">
      <div class="toolbar">
        <strong>ExecutionCandidatePacket JSON</strong>
        <button class="btn" id="btn-refresh">Refresh Data</button>
      </div>
      <pre id="json-pre">{}</pre>
    </section>

    <section id="tab-mappings" class="tab-pane">
      <div class="cards" id="mapping-cards"></div>
      <table>
        <thead>
          <tr><th>Venue</th><th>Total Mapped</th><th>Wallet Verified</th><th>Deposit Enabled</th><th>Withdraw Enabled</th></tr>
        </thead>
        <tbody id="mapping-tbody"></tbody>
      </table>
    </section>
  </main>

  <script>
    let allCandidates = [];
    let selectedCandidate = null;
    let legMode = "trial";

    function tierClass(tier) {
      if (tier === "TIER_A_TRIAL_EXEC") return "tier-a";
      if (tier === "TIER_B_AI_AUDIT_FIRST") return "tier-b";
      if (tier === "QUARANTINED") return "quarantined";
      if (tier === "REJECTED") return "rejected";
      return "";
    }

    function selectCandidate(pkt) {
      selectedCandidate = pkt;
      renderVisualizer();
      document.getElementById("json-pre").textContent = JSON.stringify(pkt, null, 2);
    }

    function renderVisualizer() {
      const title = document.getElementById("viz-title");
      const badges = document.getElementById("viz-badges");
      const flow = document.getElementById("leg-flow");
      if (!selectedCandidate) {
        title.textContent = "No candidate selected";
        badges.innerHTML = "";
        flow.innerHTML = "";
        return;
      }
      const p = selectedCandidate;
      title.textContent = `#${p.rank} ${p.target_symbol} (${p.route_type})`;
      const mev = (p.risk_profile && p.risk_profile.mev_exposure_level) || "NONE";
      badges.innerHTML = `<span class="pill ${tierClass(p.handoff_tier)}">${p.handoff_tier}</span> `
        + `<span class="pill">Duration: ${p.estimated_total_duration_s}s</span> `
        + `<span class="pill">MEV: ${mev}</span>`;

      const legs = (legMode === "trial" && p.trial_legs && p.trial_legs.length) ? p.trial_legs : (p.legs || []);
      flow.innerHTML = legs.map(l => `
        <div class="leg-box">
          <div style="font-size: 11px; color: var(--muted);">STEP ${l.step} &middot; ${l.kind}</div>
          <div style="font-weight: 700; margin: 4px 0;">${l.venue} (${l.pair_or_route})</div>
          <div>In: ${Number(l.in_amount).toFixed(4)} ${l.in_asset}</div>
          <div>Out: ${Number(l.expected_out_amount).toFixed(4)} ${l.out_asset}</div>
          <div style="color: var(--muted); font-size: 12px;">Min Out: ${Number(l.min_out_amount).toFixed(4)} | Fee: $${Number(l.fee_usd).toFixed(2)} | ${l.estimated_seconds}s</div>
        </div>
      `).join("");
    }

    async function refreshAll() {
      const [statusRes, allRes, mapRes] = await Promise.all([
        fetch("/api/v1/status").then(r => r.json()),
        fetch("/api/v1/candidates/all").then(r => r.json()),
        fetch("/api/v1/mappings/summary").then(r => r.json()),
      ]);

      document.getElementById("status-line").textContent =
        `Cycle: ${statusRes.cycle_ts || "cold-start"} | Hubs: ${statusRes.active_hub_count || 0} | Candidates: ${statusRes.total_candidates || 0}`;

      const tc = statusRes.tier_counts || {};
      document.getElementById("kpi-cards").innerHTML = `
        <div class="card"><div class="label">Total Candidates</div><div class="val">${statusRes.total_candidates || 0}</div></div>
        <div class="card"><div class="label">Tier A (Trial Ready)</div><div class="val" style="color: var(--green);">${tc.TIER_A_TRIAL_EXEC || 0}</div></div>
        <div class="card"><div class="label">Tier B (AI Audit First)</div><div class="val" style="color: var(--amber);">${tc.TIER_B_AI_AUDIT_FIRST || 0}</div></div>
        <div class="card"><div class="label">Quarantined</div><div class="val" style="color: var(--purple);">${tc.QUARANTINED || 0}</div></div>
        <div class="card"><div class="label">Rejected</div><div class="val" style="color: var(--red);">${tc.REJECTED || 0}</div></div>
      `;

      allCandidates = allRes.candidates || [];
      const active = allCandidates.filter(c => c.handoff_tier !== "QUARANTINED" && c.handoff_tier !== "REJECTED");
      const sidelined = allCandidates.filter(c => c.handoff_tier === "QUARANTINED" || c.handoff_tier === "REJECTED");

      const topBody = document.getElementById("top-tbody");
      topBody.innerHTML = "";
      active.forEach(p => {
        const tr = document.createElement("tr");
        const mev = (p.risk_profile && p.risk_profile.mev_exposure_level) || "NONE";
        tr.innerHTML = `
          <td>#${p.rank}</td>
          <td><strong>${p.target_symbol}</strong></td>
          <td><span class="pill ${tierClass(p.handoff_tier)}">${p.handoff_tier}</span></td>
          <td>${Number(p.actionability_score).toFixed(1)}</td>
          <td>${p.route_type}</td>
          <td>${p.hop_count} / ${p.leg_count}</td>
          <td>${p.estimated_total_duration_s}s</td>
          <td>${(Number(p.expected_net_spread_pct) * 100).toFixed(2)}%</td>
          <td>$${Number(p.expected_net_profit_usd).toFixed(2)} (@$${Number(p.optimal_capital_usd).toFixed(0)})</td>
          <td>${mev}</td>
        `;
        tr.addEventListener("click", () => selectCandidate(p));
        topBody.appendChild(tr);
      });

      document.getElementById("drawer-summary").textContent = `Quarantined & Rejected Candidates (${sidelined.length})`;
      const rejBody = document.getElementById("rejected-tbody");
      rejBody.innerHTML = "";
      sidelined.forEach(p => {
        const flags = [
          ...((p.risk_profile && p.risk_profile.hard_reject_reasons) || []),
          ...((p.risk_profile && p.risk_profile.dislocation_flags) || [])
        ].join(", ");
        const tr = document.createElement("tr");
        tr.innerHTML = `
          <td>${p.target_symbol}</td>
          <td><span class="pill ${tierClass(p.handoff_tier)}">${p.handoff_tier}</span></td>
          <td>${Number(p.actionability_score).toFixed(1)}</td>
          <td>${flags || "-"}</td>
          <td>${p.path_summary}</td>
        `;
        tr.addEventListener("click", () => selectCandidate(p));
        rejBody.appendChild(tr);
      });

      if (!selectedCandidate && allCandidates.length > 0) {
        selectCandidate(allCandidates[0]);
      }

      document.getElementById("mapping-cards").innerHTML = `
        <div class="card"><div class="label">Total Mappings</div><div class="val">${mapRes.total_mappings || 0}</div></div>
        <div class="card"><div class="label">Wallet Verified</div><div class="val" style="color: var(--green);">${mapRes.verified_wallet_mappings || 0}</div></div>
      `;
      const byVenue = mapRes.by_venue || {};
      document.getElementById("mapping-tbody").innerHTML = Object.entries(byVenue).map(([venue, st]) => `
        <tr>
          <td><strong>${venue}</strong></td>
          <td>${st.total}</td>
          <td>${st.verified}</td>
          <td>${st.deposit_enabled}</td>
          <td>${st.withdraw_enabled}</td>
        </tr>
      `).join("");
    }

    document.querySelectorAll(".tab-btn").forEach(btn => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".tab-btn").forEach(b => b.classList.remove("active"));
        document.querySelectorAll(".tab-pane").forEach(p => p.classList.remove("active"));
        btn.classList.add("active");
        document.getElementById("tab-" + btn.dataset.tab).classList.add("active");
      });
    });

    document.getElementById("btn-mode-trial").addEventListener("click", () => {
      legMode = "trial";
      document.getElementById("btn-mode-trial").classList.add("primary");
      document.getElementById("btn-mode-optimal").classList.remove("primary");
      renderVisualizer();
    });
    document.getElementById("btn-mode-optimal").addEventListener("click", () => {
      legMode = "optimal";
      document.getElementById("btn-mode-optimal").classList.add("primary");
      document.getElementById("btn-mode-trial").classList.remove("primary");
      renderVisualizer();
    });
    document.getElementById("btn-refresh").addEventListener("click", refreshAll);

    refreshAll();
  </script>
</body>
</html>
"""
