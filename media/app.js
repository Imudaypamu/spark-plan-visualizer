/* Spark Plan Visualizer dashboard */
(function () {
  const { h, clear, fmt, post, on, badge, hero, btn, kpis, card, empty, table, segmented } = UI;
  const app = document.getElementById('app');
  const KINDS = {
    scan: { label: 'Scan', color: 'var(--s1)' }, exchange: { label: 'Shuffle', color: 'var(--s2)' }, aggregate: { label: 'Aggregate', color: 'var(--s3)' },
    sort: { label: 'Sort', color: 'var(--s4)' }, python: { label: 'Python UDF', color: 'var(--s5)' }, transform: { label: 'Filter / Project', color: 'var(--s6)' },
    join: { label: 'Join', color: 'var(--s7)' }, broadcast: { label: 'Broadcast', color: 'var(--s8)' }, other: { label: 'Other', color: 'var(--ink-3)' }
  };
  const SEV_RANK = { critical: 0, serious: 1, warning: 2, info: 3, good: 4 };
  let plan = (window.__INITIAL__ || {}).plan || null;
  let sectionIdx = plan ? plan.defaultIndex : 0;
  let dagEl = null; let detailHost = null;

  on('plan', (p) => { plan = p; sectionIdx = p.defaultIndex; render(); });
  on('error', (e) => UI.toast(e.message));

  function shortSummary(n) {
    if (n.scan) return [n.scan.format, n.scan.table || (n.scan.location || '').split('/').slice(-2).join('/')].filter(Boolean).join(' · ');
    if (n.exchange) return `${n.exchange.partitioning}${n.exchange.keys.length ? '(' + n.exchange.keys.join(', ') + ')' : ''}${n.exchange.partitions ? ' · ' + n.exchange.partitions : ''}`;
    if (n.join) return [n.join.type, n.join.build, (n.join.leftKeys || []).join(',')].filter(Boolean).join(' · ');
    if (n.window) return n.window.partitionSpec.length ? 'partitionBy ' + n.window.partitionSpec.join(', ') : 'no partitionBy';
    const m = n.content.match(/keys=\[([^\]]*)\]/); if (m) return 'keys: ' + (m[1].replace(/#\d+L?/g, '') || '—');
    const rest = n.content.slice(n.op.length).replace(/#\d+L?/g, '').trim();
    return rest.slice(0, 60);
  }

  function render() {
    clear(app);
    if (!plan) return renderInput();
    const s = plan.sections[sectionIdx];
    app.appendChild(hero({
      icon: '🧭', title: 'Spark Plan Visualizer', subtitle: `${plan.source} · ${s.name}`,
      meta: [s.isAqe ? 'Adaptive Query Execution' : 'Static plan', `${plan.sections.length} section${plan.sections.length > 1 ? 's' : ''}`, `depth ${s.depth + 1}`],
      actions: [btn('✎ New plan', () => { plan = null; render(); }), btn('⤓ Export report', exportReport, { kind: 'primary' })]
    }));
    if (plan.sections.length > 1) {
      app.appendChild(h('div', { class: 'row mt-16' }, h('span', { class: 'muted' }, 'Plan stage'),
        segmented(plan.sections.map((x, i) => ({ label: x.name.replace(' Plan', ''), value: i })), sectionIdx, (v) => { sectionIdx = v; render(); })));
    }
    const st = s.stats;
    const counts = { critical: 0, serious: 0, warning: 0 }; s.insights.forEach((i) => { if (i.severity in counts) counts[i.severity]++; });
    app.appendChild(kpis([
      { label: 'Plan score', value: s.score + '/100', status: s.score >= 90 ? 'good' : s.score >= 70 ? 'warning' : s.score >= 50 ? 'serious' : 'critical', foot: `${counts.critical + counts.serious} high-risk · ${counts.warning} warnings` },
      { label: 'Operators', value: fmt.num(st.operators), foot: st.codegenStages ? `${st.codegenStages} codegen stages` : 'nodes in tree' },
      { label: 'Shuffles', value: fmt.num(st.shuffles), status: st.shuffles >= 4 ? 'warning' : '', foot: `${st.broadcasts} broadcast exchange${st.broadcasts === 1 ? '' : 's'}` },
      { label: 'Joins', value: fmt.num(st.joins), foot: joinMix(s) },
      { label: 'Scans', value: fmt.num(st.scans), foot: [...new Set(s.nodes.filter((n) => n.scan).map((n) => n.scan.format).filter(Boolean))].join(', ') || '—' },
      { label: 'Python stages', value: fmt.num(st.python), status: st.python ? 'warning' : 'good', foot: st.python ? 'rows serialised to Python' : 'pure JVM execution' }
    ]));

    const grid = h('div', { class: 'grid' }); app.appendChild(grid);
    const graph = {
      nodes: s.nodes.map((n) => {
        const worst = s.insights.filter((i) => i.node === n.id && i.severity !== 'good' && i.severity !== 'info').sort((a, b) => SEV_RANK[a.severity] - SEV_RANK[b.severity])[0];
        const label = (typeof n.codegen === 'number' ? `*(${n.codegen}) ` : '') + n.op + (n.scan && n.scan.format ? ' ' + n.scan.format : '');
        return { id: n.id, label, sub: shortSummary(n), color: (KINDS[n.kind] || KINDS.other).color, flag: worst ? worst.severity : null,
          rows: [{ k: 'Kind', v: KINDS[n.kind].label }].concat(worst ? [{ k: 'Risk', v: worst.title }] : []), title: n.text.replace(/#\d+L?/g, '').slice(0, 600) };
      }),
      edges: s.nodes.filter((n) => n.parent).map((n) => ({ from: n.id, to: n.parent }))
    };
    dagEl = Charts.dag(graph, { direction: 'TB', height: 640, nodeWidth: 230, onNodeClick: (n) => showNode(n.id), ariaLabel: 'Spark plan graph' });
    const legend = Charts.legend(Object.entries(KINDS).filter(([k]) => st.kinds[k]).map(([k, v]) => ({ label: `${v.label} (${st.kinds[k]})`, color: v.color })));
    grid.appendChild(card('Execution graph', [legend, dagEl], { span: 8, hint: 'data flows top → bottom · scroll to zoom, drag to pan, click a node' }));

    const side = h('div', { class: 'span-4 stack', style: { gap: '16px' } });
    detailHost = h('div');
    side.appendChild(card('Operator details', detailHost));
    showNode(null);
    const insights = [...s.insights].sort((a, b) => SEV_RANK[a.severity] - SEV_RANK[b.severity]);
    side.appendChild(card(`Insights (${insights.length})`, UI.findingsList(insights.map((i) => ({ ...i, severityLabel: i.severity === 'good' ? 'Good' : i.severity })), {
      onClick: (f) => { if (f.node) { dagEl.api.focus(f.node); showNode(f.node); } }, emptyTitle: 'No risks detected', emptyText: 'This plan has no obvious anti-patterns.' })));
    grid.appendChild(side);

    const mix = Object.entries(st.kinds).sort((a, b) => b[1] - a[1]).map(([k, v]) => ({ label: KINDS[k].label, value: v, color: KINDS[k].color }));
    grid.appendChild(card('Operator mix', Charts.hbars(mix, { valueLabel: 'Operators', fmt: fmt.num }), { span: 4 }));
    const scans = s.nodes.filter((n) => n.scan).map((n) => ({ id: n.id, op: n.op, ...n.scan, pushed: n.scan.pushedFilters.length, part: n.scan.partitionFilters.length }));
    grid.appendChild(card('Data sources', scans.length ? table(scans, [
      { key: 'format', label: 'Format', render: (r) => h('span', { class: 'pill' }, r.format || r.op) },
      { key: 'table', label: 'Table / location', render: (r) => h('div', null, h('div', { style: { fontWeight: 600 } }, r.table || '—'), h('div', { class: 'muted mono ellipsis', style: { maxWidth: '380px' }, title: r.location || '' }, r.location || '')) },
      { key: 'columns', label: 'Cols', num: true },
      { key: 'pushed', label: 'Pushed filters', num: true, render: (r) => r.hasPushedKey ? (r.pushed ? badge('good', String(r.pushed)) : badge('warning', 'none')) : '—' },
      { key: 'part', label: 'Partition filters', num: true, render: (r) => r.hasPartitionKey ? (r.part ? badge('good', String(r.part)) : h('span', { class: 'muted' }, '0')) : '—' }
    ], { search: false, onRowClick: (r) => { dagEl.api.focus(r.id); showNode(r.id); } }) : empty('∅', 'No scans in this stage', ''), { span: 8, flush: true }));

    const joins = s.nodes.filter((n) => n.join || n.exchange).map((n) => ({ id: n.id, op: n.op, kind: n.kind,
      detail: n.join ? `${n.join.type || ''} ${n.join.build ? '· ' + n.join.build : ''}` : `${n.exchange.partitioning}${n.exchange.partitions ? ' · ' + n.exchange.partitions + ' partitions' : ''}`,
      keys: n.join ? `${(n.join.leftKeys || []).join(', ')} = ${(n.join.rightKeys || []).join(', ')}` : n.exchange.keys.join(', ') }));
    grid.appendChild(card('Joins & shuffles', joins.length ? table(joins, [
      { key: 'op', label: 'Operator', render: (r) => h('span', { class: 'row', style: { gap: '6px' } }, h('span', { class: 'swatch-dot', style: { background: KINDS[r.kind].color } }), r.op) },
      { key: 'detail', label: 'Strategy' }, { key: 'keys', label: 'Keys', render: (r) => h('span', { class: 'mono' }, r.keys || '—') }
    ], { search: false, onRowClick: (r) => { dagEl.api.focus(r.id); showNode(r.id); } }) : empty('∅', 'No joins or shuffles', ''), { span: 12, flush: true }));

    const raw = h('pre', { class: 'code' }, s.raw);
    grid.appendChild(card('Raw plan text', raw, { span: 12, tools: [btn('Copy', () => UI.copy(s.raw), { sm: true })] }));
  }

  function joinMix(s) {
    const m = {}; s.nodes.filter((n) => n.join).forEach((n) => { const k = n.op.replace('Join', ''); m[k] = (m[k] || 0) + 1; });
    return Object.entries(m).map(([k, v]) => `${v}× ${k}`).join(', ') || 'no joins';
  }

  function showNode(id) {
    if (!detailHost) return;
    clear(detailHost);
    const s = plan.sections[sectionIdx];
    const n = s.nodes.find((x) => x.id === id);
    if (!n) { detailHost.appendChild(h('div', { class: 'muted' }, 'Click an operator in the graph or an insight to see its details.')); return; }
    const k = KINDS[n.kind];
    detailHost.appendChild(h('div', { class: 'row' }, h('span', { class: 'swatch-dot', style: { background: k.color, width: '12px', height: '12px' } }), h('b', null, n.op), h('span', { class: 'pill' }, k.label), typeof n.codegen === 'number' ? h('span', { class: 'pill' }, 'codegen ' + n.codegen) : null));
    const rows = [];
    if (n.scan) rows.push(['Format', n.scan.format], ['Table', n.scan.table], ['Location', n.scan.location], ['Columns', n.scan.columns], ['Pushed filters', n.scan.pushedFilters.join(', ') || 'none'], ['Partition filters', n.scan.partitionFilters.join(', ') || 'none'], ['Data filters', n.scan.dataFilters.join(', ')]);
    if (n.exchange) rows.push(['Partitioning', n.exchange.partitioning], ['Partitions', n.exchange.partitions], ['Keys', n.exchange.keys.join(', ')]);
    if (n.join) rows.push(['Strategy', n.join.strategy], ['Join type', n.join.type], ['Build side', n.join.build], ['Left keys', (n.join.leftKeys || []).join(', ')], ['Right keys', (n.join.rightKeys || []).join(', ')]);
    if (n.window) rows.push(['Partition by', n.window.partitionSpec.join(', ') || 'none'], ['Order by', n.window.orderSpec.join(', ')]);
    if (n.formatted) Object.entries(n.formatted.props).forEach(([kk, v]) => rows.push([kk, v]));
    const kv = h('div', { class: 'kv mt-12' });
    rows.filter((r) => r[1] !== null && r[1] !== undefined && r[1] !== '').forEach(([kk, v]) => { kv.appendChild(h('div', { class: 'k' }, kk)); kv.appendChild(h('div', { class: 'v mono' }, String(v).replace(/#\d+L?/g, ''))); });
    detailHost.appendChild(kv);
    detailHost.appendChild(h('pre', { class: 'code mt-12', style: { whiteSpace: 'pre-wrap', maxHeight: '180px' } }, n.text));
    const rel = s.insights.filter((i) => i.node === n.id);
    if (rel.length) detailHost.appendChild(h('div', { class: 'mt-12' }, UI.findingsList(rel)));
  }

  function renderInput() {
    app.appendChild(hero({ icon: '🧭', title: 'Spark Plan Visualizer', subtitle: 'Turn explain() output into an interactive execution graph with risk analysis' }));
    const ta = h('textarea', { class: 'input', rows: 16, placeholder: '== Physical Plan ==\nAdaptiveSparkPlan isFinalPlan=false\n+- HashAggregate(keys=[...], functions=[...])\n   +- Exchange hashpartitioning(...)\n      ...' });
    const grid = h('div', { class: 'grid' });
    grid.appendChild(card('Paste a Spark plan', [ta, h('div', { class: 'row mt-12' },
      btn('Visualize plan', () => { if (ta.value.trim()) post('parse', { text: ta.value }); else UI.toast('Paste a plan first'); }, { kind: 'primary' }),
      btn('Load sample: join + aggregate', () => post('loadSample', { name: 'sales_by_region.plan' })),
      btn('Load sample: UDF + window (formatted)', () => post('loadSample', { name: 'udf_window_formatted.plan' })))], { span: 8 }));
    grid.appendChild(card('How to get a plan', h('div', { class: 'stack' },
      h('div', null, h('b', null, 'PySpark'), h('pre', { class: 'code mt-8' }, 'df.explain()                 # physical\ndf.explain(True)             # all 4 stages\ndf.explain(mode="formatted") # tree + details')),
      h('div', null, h('b', null, 'Spark SQL'), h('pre', { class: 'code mt-8' }, 'EXPLAIN FORMATTED\nSELECT ...')),
      h('div', { class: 'muted' }, 'Also works with plan text copied from the Spark UI SQL tab, EMR / Glue logs and notebook output. In any text file containing "== Physical Plan ==", click the "Visualize Spark plan" CodeLens.')), { span: 4 }));
    app.appendChild(grid);
  }

  function exportReport() {
    const s = plan.sections[sectionIdx]; const st = s.stats;
    const md = [`# Spark plan report`, '', `Source: ${plan.source} · Stage: ${s.name}`, '',
      '| Metric | Value |', '|---|---|', `| Score | **${s.score}/100** |`, `| Operators | ${st.operators} |`, `| Shuffles | ${st.shuffles} |`, `| Joins | ${st.joins} |`, `| Scans | ${st.scans} |`, `| Python stages | ${st.python} |`, '',
      '## Insights', '', ...s.insights.map((i) => `- **${i.severity.toUpperCase()}** — ${i.title}  \n  ${i.detail}  \n  _Fix:_ ${i.fix}`), '',
      '## Data sources', '', '| Format | Table | Location | Pushed filters |', '|---|---|---|---|',
      ...s.nodes.filter((n) => n.scan).map((n) => `| ${n.scan.format || ''} | ${n.scan.table || ''} | ${n.scan.location || ''} | ${n.scan.pushedFilters.join(', ') || 'none'} |`), '',
      '## Plan', '', '```', s.raw, '```'];
    post('saveReport', { markdown: md.join('\n') });
  }

  render();
  post('ready');
})();
