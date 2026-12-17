'use strict';
/**
 * Spark explain() plan parser + analyzer (pure JS).
 * Supports df.explain(), explain(True) / "extended", explain("formatted"), explain("cost"),
 * AQE plans (AdaptiveSparkPlan / Final Plan / Initial Plan) and Spark UI plan text.
 */

const KINDS = {
  scan: { label: 'Scan', color: 'var(--s1)' },
  exchange: { label: 'Shuffle', color: 'var(--s2)' },
  aggregate: { label: 'Aggregate', color: 'var(--s3)' },
  sort: { label: 'Sort', color: 'var(--s4)' },
  python: { label: 'Python UDF', color: 'var(--s5)' },
  transform: { label: 'Filter / Project', color: 'var(--s6)' },
  join: { label: 'Join', color: 'var(--s7)' },
  broadcast: { label: 'Broadcast', color: 'var(--s8)' },
  other: { label: 'Other', color: 'var(--ink-3)' }
};

function classify(op, content) {
  const o = op || '';
  if (/^(Broadcast(Exchange|QueryStage))/.test(o)) return 'broadcast';
  if (/Join$|^CartesianProduct/.test(o)) return 'join';
  if (/^(Exchange|ShuffleExchange|ShuffleQueryStage|AQEShuffleRead|CustomShuffleReader|Repartition|RepartitionByExpression)/.test(o)) return 'exchange';
  if (/^(FileScan|Scan|BatchScan|InMemoryTableScan|InMemoryRelation|LocalTableScan|HiveTableScan|RowDataSourceScan|Relation|LogicalRDD|LocalRelation|UnresolvedRelation|SubqueryAlias|DataSourceV2Relation|RDDScan|ExistingRDD|ColumnarToRow|Range)/.test(o)) return o === 'SubqueryAlias' ? 'other' : (o === 'ColumnarToRow' ? 'other' : 'scan');
  if (/Aggregate$/.test(o)) return 'aggregate';
  if (/^(Sort|TakeOrderedAndProject)$/.test(o)) return 'sort';
  if (/^(BatchEvalPython|ArrowEvalPython|FlatMapGroupsInPandas|FlatMapCoGroupsInPandas|MapInPandas|MapInArrow|PythonMapInArrow|AggregateInPandas|WindowInPandas|ArrowEvalPythonUDTF|BatchEvalPythonUDTF)/.test(o)) return 'python';
  if (/^(Filter|Project|Generate|Expand|SerializeFromObject|DeserializeToObject|MapElements)$/.test(o)) return 'transform';
  return 'other';
}

/** Split bracket-aware "Key: value, Key: value" pairs. */
function splitTopLevel(s, sep = ',') {
  const out = []; let depth = 0; let cur = '';
  for (const ch of s) {
    if ('([{<'.includes(ch)) depth++;
    else if (')]}>'.includes(ch)) depth = Math.max(0, depth - 1);
    if (ch === sep && depth === 0) { out.push(cur.trim()); cur = ''; } else cur += ch;
  }
  if (cur.trim()) out.push(cur.trim());
  return out;
}

function parseKeyValues(s) {
  const kv = {};
  for (const part of splitTopLevel(s)) {
    const m = part.match(/^([A-Za-z][\w ]*?):\s*(.*)$/s);
    if (m) kv[m[1].trim()] = m[2].trim();
  }
  return kv;
}

function stripIds(s) { return String(s || '').replace(/#\d+L?/g, '').replace(/\[plan_id=\d+\]|\[id=#\d+\]/g, '').trim(); }

function listItems(s) {
  if (!s) return [];
  const inner = s.replace(/^\[/, '').replace(/\]$/, '').trim();
  return inner ? splitTopLevel(inner).map(stripIds) : [];
}

function parseNodeContent(raw) {
  let content = raw.trim();
  let codegen = null; let fid = null;
  let m = content.match(/^\*\((\d+)\)\s*/);
  if (m) { codegen = +m[1]; content = content.slice(m[0].length); }
  else if (/^\*\s/.test(content)) { codegen = true; content = content.replace(/^\*\s+/, ''); }
  m = content.match(/\s\((\d+)\)$/);
  if (m) { fid = +m[1]; content = content.slice(0, m.index).trim(); }
  const opm = content.match(/^([A-Za-z][\w$]*)/);
  let op = opm ? opm[1] : content.split(/\s/)[0];
  let format = null;
  if (/^(FileScan|Scan|BatchScan)$/.test(op)) {
    const fm = content.match(/^\w+\s+([A-Za-z][\w.]*)/); if (fm) format = fm[1];
  }
  if (/^==.*==$/.test(content)) op = content.replace(/=/g, '').trim();
  return { op, content, codegen, fid, format };
}

/** Parse the tree part of one plan section into nodes. */
function parseTree(lines) {
  const nodes = []; const stack = []; const detailsStart = lines.findIndex((l) => /^\(\d+\)\s/.test(l));
  const treeLines = detailsStart >= 0 ? lines.slice(0, detailsStart) : lines;
  for (const line of treeLines) {
    if (!line.trim()) continue;
    let prefix; let marker; let text;
    const m = line.match(/^([ :|]*?)(\+- |:- )(.*)$/);
    if (m) { prefix = m[1]; marker = m[2]; text = m[3]; }
    else { const m2 = line.match(/^(\s*)(.*)$/); prefix = m2[1]; marker = null; text = m2[2]; }
    if (!text.trim()) continue;
    if (!marker && prefix.trim() === '' && prefix.length > 0 && nodes.length) {
      // wrapped continuation of previous node text
      nodes[nodes.length - 1].text += ' ' + text.trim();
      Object.assign(nodes[nodes.length - 1], parseNodeContent(nodes[nodes.length - 1].text));
      continue;
    }
    const col = prefix.length + (marker ? 3 : 0);
    const parsed = parseNodeContent(text);
    const node = { id: 'n' + nodes.length, text: text.trim(), ...parsed, children: [], parent: null, depth: 0 };
    if (marker) {
      const c = prefix.length;
      while (stack.length && stack[stack.length - 1].col > c) stack.pop();
      const parent = stack.length ? stack[stack.length - 1].node : null;
      if (parent) { node.parent = parent.id; parent.children.push(node.id); node.depth = parent.depth + 1; }
    } else {
      stack.length = 0;
    }
    stack.push({ col, node });
    nodes.push(node);
  }
  // formatted-mode details: "(n) Name [codegen id : x]" followed by "Key: value" lines
  if (detailsStart >= 0) {
    const details = {}; let cur = null;
    for (const line of lines.slice(detailsStart)) {
      const h = line.match(/^\((\d+)\)\s+(.*)$/);
      if (h) { cur = details[+h[1]] = { header: h[2].trim(), props: {} }; continue; }
      if (!cur || !line.trim()) continue;
      const kv = line.match(/^([A-Za-z][\w ]*?)\s*(?:\[\d+\])?\s*:\s*(.*)$/);
      if (kv) cur.props[kv[1].trim()] = kv[2].trim();
    }
    nodes.forEach((n) => { if (n.fid && details[n.fid]) { n.formatted = details[n.fid]; } });
  }
  return nodes;
}

function enrich(n) {
  n.kind = classify(n.op, n.content);
  const c = n.content;
  const props = n.formatted ? n.formatted.props : {};
  if (n.kind === 'scan') {
    const after = c.replace(/^\w+\s+(\w+\s+)?(\S+\s+)?/, '');
    const kvSrc = c.includes('Batched:') || c.includes('Location:') ? c.slice(c.search(/\b(Batched|Format|Location|PushedFilters|ReadSchema|DataFilters|PartitionFilters):/)) : after;
    const kv = Object.assign(parseKeyValues(kvSrc), props);
    const schema = kv.ReadSchema || '';
    const cols = schema.startsWith('struct<') ? splitTopLevel(schema.slice(7, -1)).length : 0;
    const locRaw = kv.Location || '';
    const loc = (locRaw.match(/\[([^\]]+)\]\s*$/) || [null, locRaw])[1];
    const table = (c.match(/(?:HiveTableScan|Scan \w+|FileScan \w+)\s+([\w.]+(?:\.\w+)?)\[/) || c.match(/^(?:Scan|BatchScan)\s+\w+\s+([\w.`]+)\s*$/) || c.match(/Relation\s+(?:\[[^\]]*\]\s*)?([\w.`]+)/) || [])[1] || null;
    n.scan = {
      format: n.format || (kv.Format || '').toLowerCase() || (n.op === 'InMemoryTableScan' ? 'cache' : null) || (n.op === 'Relation' ? (c.match(/\]\s+(\w+)\s*$/) || [])[1] || null : null),
      location: loc ? stripIds(loc) : null,
      table: table && !/^\w+#/.test(table) ? table.replace(/`/g, '') : null,
      pushedFilters: listItems(kv.PushedFilters), partitionFilters: listItems(kv.PartitionFilters), dataFilters: listItems(kv.DataFilters),
      columns: cols, readSchema: schema, hasPushedKey: 'PushedFilters' in kv, hasPartitionKey: 'PartitionFilters' in kv
    };
  }
  if (n.kind === 'exchange' && /^Exchange|^ShuffleExchange/.test(n.op)) {
    const m = c.match(/(hashpartitioning|rangepartitioning|SinglePartition|RoundRobinPartitioning|RoundRobin|UnknownPartitioning)\s*(\(([^)]*)\))?/i) || (props.Arguments || '').match(/(hashpartitioning|rangepartitioning|SinglePartition|RoundRobinPartitioning)\s*(\(([^)]*)\))?/i);
    if (m) {
      const args = m[3] ? splitTopLevel(m[3]) : [];
      const last = args.length ? args[args.length - 1] : '';
      n.exchange = { partitioning: m[1], partitions: /^\d+$/.test(last) ? +last : null, keys: args.filter((a) => !/^\d+$/.test(a)).map(stripIds) };
    } else n.exchange = { partitioning: 'unknown', partitions: null, keys: [] };
  }
  if (n.kind === 'join') {
    const strategy = n.op;
    const type = (c.match(/\b(Inner|LeftOuter|RightOuter|FullOuter|LeftSemi|LeftAnti|Cross|ExistenceJoin\([^)]*\))\b/) || props['Join type'] && [null, props['Join type']] || [])[1] || null;
    const build = (c.match(/\b(BuildLeft|BuildRight)\b/) || props['Join type'] && [null, props['Build side'] || null] || [])[1] || null;
    const keys = (c.match(/^\w+\s+\[([^\]]*)\],\s*\[([^\]]*)\]/) || []);
    n.join = { strategy, type, build, leftKeys: keys[1] ? splitTopLevel(keys[1]).map(stripIds) : listItems(props['Left keys']), rightKeys: keys[2] ? splitTopLevel(keys[2]).map(stripIds) : listItems(props['Right keys']) };
  }
  if (n.op === 'Window') {
    // Spark omits empty Seq arguments, so "Window [exprs], [order]" means no partitionBy.
    const parts = c.replace(/^Window\s*/, '') || props.Arguments || '';
    const segs = splitTopLevel(parts);
    const isOrder = (s) => /\b(ASC|DESC)\b/.test(s || '');
    if (segs.length >= 3) n.window = { partitionSpec: listItems(segs[1]), orderSpec: listItems(segs[2]) };
    else if (segs.length === 2) n.window = isOrder(segs[1]) ? { partitionSpec: [], orderSpec: listItems(segs[1]) } : { partitionSpec: listItems(segs[1]), orderSpec: [] };
    else n.window = null;
    if (n.window && !segs.length) n.window = null;
  }
  return n;
}

function splitSections(text) {
  const lines = text.replace(/\r\n?/g, '\n').split('\n');
  const sections = []; let cur = null;
  for (const line of lines) {
    const h = line.match(/^==\s*(.+?)\s*==\s*$/);
    if (h && !/^\s/.test(line)) { cur = { name: h[1], lines: [] }; sections.push(cur); continue; }
    if (!cur) { if (!line.trim()) continue; cur = { name: 'Physical Plan', lines: [] }; sections.push(cur); }
    cur.lines.push(line);
  }
  return sections.filter((s) => s.lines.some((l) => l.trim()));
}

function analyzeSection(section) {
  const nodes = parseTree(section.lines).map(enrich);
  const byId = new Map(nodes.map((n) => [n.id, n]));
  const insights = [];
  const add = (severity, title, detail, fix, node) => insights.push({ severity, title, detail, fix, node: node ? node.id : null });
  const isAqe = nodes.some((n) => n.op === 'AdaptiveSparkPlan');
  const finalFalse = nodes.find((n) => n.op === 'AdaptiveSparkPlan' && /isFinalPlan=false/.test(n.content));
  const physical = /physical|final|initial/i.test(section.name) || nodes.some((n) => /^(FileScan|Exchange|HashAggregate|WholeStageCodegen|BroadcastHashJoin|SortMergeJoin|Project)$/.test(n.op) && n.codegen !== null) || nodes.some((n) => /^(Exchange|HashAggregate|SortMergeJoin|BroadcastHashJoin|FileScan)$/.test(n.op));

  const shuffles = nodes.filter((n) => n.exchange);
  shuffles.forEach((n) => {
    if (/SinglePartition/i.test(n.exchange.partitioning)) add('serious', 'All rows shuffled into a single partition', `Exchange SinglePartition forces the whole dataset through one task. Usually caused by a global sort, Window without partitionBy, or a final aggregate without keys.`, 'Add a partitionBy to window functions, avoid global orderBy before writing, or limit the data first.', n);
  });
  if (shuffles.length >= 4) add('warning', `${shuffles.length} shuffle exchanges`, 'Every Exchange writes and reads all data over the network and disk. Plans with many shuffles are usually the slowest part of a job.', 'Re-use partitioning (repartition once on the join/agg key), broadcast small sides, and combine aggregations.', shuffles[0]);
  else if (shuffles.length) add('info', `${shuffles.length} shuffle exchange${shuffles.length > 1 ? 's' : ''}`, shuffles.map((n) => `${n.exchange.partitioning}(${n.exchange.keys.join(', ') || '–'}${n.exchange.partitions ? ', ' + n.exchange.partitions : ''})`).join(' · '), 'Shuffles are expected for joins and aggregations; check that partition counts suit your data size.', shuffles[0]);
  const defaultParts = shuffles.filter((n) => n.exchange.partitions === 200);
  if (defaultParts.length && !isAqe) add('info', 'Default 200 shuffle partitions', 'spark.sql.shuffle.partitions is at its default of 200, which is rarely right: too many tiny tasks for small data, too few for TBs.', 'Enable AQE (spark.sql.adaptive.enabled=true, coalescePartitions) or tune spark.sql.shuffle.partitions.', defaultParts[0]);

  nodes.filter((n) => n.kind === 'join').forEach((n) => {
    if (/BroadcastNestedLoopJoin|CartesianProduct/.test(n.op)) add('critical', `${n.op} detected`, 'Nested-loop / Cartesian joins compare every row with every row - O(n×m). Typically caused by a missing or non-equi join condition.', 'Use equi-join keys. If a range join is required, bucket or pre-filter both sides.', n);
    else if (n.op === 'SortMergeJoin') add('info', 'Sort-merge join (shuffle + sort on both sides)', `Keys: ${(n.join.leftKeys || []).join(', ') || '–'} = ${(n.join.rightKeys || []).join(', ') || '–'}. ${isAqe ? 'AQE may convert it to a broadcast join at runtime if one side is small.' : ''}`, 'If one side is < ~10-100 MB, use F.broadcast(small_df) or raise spark.sql.autoBroadcastJoinThreshold.', n);
    else if (n.op === 'BroadcastHashJoin') add('good', 'Broadcast hash join', `Build side: ${n.join.build || '–'}. No shuffle of the large side.`, 'Keep broadcast tables small (driver and executors hold a full copy).', n);
    else if (n.op === 'ShuffledHashJoin') add('info', 'Shuffled hash join', 'Both sides are shuffled; the build side is hashed in memory per partition.', 'Watch for OOM on skewed keys; enable AQE skew join handling.', n);
    if (n.join && n.join.type && /FullOuter/.test(n.join.type)) add('info', 'Full outer join', 'Full outer joins cannot be broadcast and always shuffle both sides.', 'Check whether a left join is sufficient.', n);
  });

  nodes.filter((n) => n.scan).forEach((n) => {
    const s = n.scan;
    const parent = n.parent ? byId.get(n.parent) : null;
    const filterAbove = parent && parent.op === 'Filter' || (parent && parent.op === 'ColumnarToRow' && parent.parent && byId.get(parent.parent).op === 'Filter');
    if (s.hasPushedKey && !s.pushedFilters.length && filterAbove) add('warning', 'Filter not pushed down to the scan', `${s.table || s.location || 'Scan'}: PushedFilters is empty although a Filter runs right after the scan. Casts, UDFs or non-deterministic expressions block predicate pushdown.`, 'Filter on raw columns with built-in comparisons so the reader can skip row groups.', n);
    if (s.hasPartitionKey && !s.partitionFilters.length && s.location && /=/.test(s.location)) add('warning', 'No partition pruning', `${s.location}: the path looks partitioned but PartitionFilters is empty, so every partition is listed and read.`, 'Filter on the partition columns (e.g. dt, year/month) directly.', n);
    if (s.columns > 30) add('info', `Reading ${s.columns} columns`, `${s.table || s.location || 'Scan'} reads a wide schema. Columnar formats only pay for columns you select.`, 'Select only the columns you need as early as possible.', n);
    if (s.format && /^(csv|json|text)$/i.test(s.format)) add('info', `Row-oriented ${s.format.toUpperCase()} input`, 'CSV/JSON cannot skip columns or row groups and need parsing on every read.', 'Convert hot datasets to Parquet/ORC (or Iceberg/Delta) once and read those.', n);
    if (n.op === 'InMemoryTableScan') add('good', 'Reads from cache', 'This branch is served from a cached DataFrame.', 'Remember to unpersist when done.', n);
  });

  nodes.filter((n) => n.kind === 'python').forEach((n) => add(/Arrow|Pandas/.test(n.op) ? 'info' : 'warning', `${n.op}: Python execution`, /Arrow|Pandas/.test(n.op) ? 'Vectorised (Arrow) Python execution - much faster than row UDFs, but still serialises data to Python workers.' : 'Row-at-a-time Python UDF: every row is pickled to a Python worker and back. Catalyst cannot optimise through it.', 'Replace with built-in functions when possible, otherwise a pandas_udf.', n));
  nodes.filter((n) => n.window).forEach((n) => { if (!n.window.partitionSpec.length) add('serious', 'Window without partitionBy', 'The window has no partition spec, so all rows are moved to one partition.', 'Add Window.partitionBy(...) on a suitable key.', n); });
  nodes.filter((n) => n.op === 'Generate').forEach((n) => add('info', 'explode / Generate', 'Generate can multiply row counts dramatically; downstream shuffles grow accordingly.', 'Filter before exploding and select only needed columns.', n));
  nodes.filter((n) => /^Reused(Exchange|Subquery)/.test(n.op)).forEach((n) => add('good', `${n.op}`, 'Spark reuses an already computed exchange/subquery instead of recomputing it.', '–', n));
  if (finalFalse) add('info', 'Initial AQE plan (isFinalPlan=false)', 'Adaptive Query Execution will re-optimise this plan at runtime (join strategies, partition coalescing, skew handling).', 'To see the final plan, call explain() after an action or check the SQL tab in the Spark UI.', finalFalse);
  const sorts = nodes.filter((n) => n.op === 'Sort' && /true,\s*\d+\s*$|\btrue\b/.test(n.content) && /\btrue\b/.test(n.content.split(']').pop()));
  sorts.forEach((n) => add('info', 'Global sort', 'A global sort (orderBy) requires a range-partitioning shuffle plus sampling.', 'Use sortWithinPartitions when global order is not required.', n));

  const kinds = {}; nodes.forEach((n) => { kinds[n.kind] = (kinds[n.kind] || 0) + 1; });
  const pen = { critical: 25, serious: 12, warning: 6, info: 1, good: 0 };
  const score = Math.max(0, 100 - insights.reduce((a, i) => a + (pen[i.severity] || 0), 0));
  const depth = nodes.reduce((a, n) => Math.max(a, n.depth), 0);
  return {
    name: section.name, physical, isAqe, nodes, insights, score, depth,
    stats: {
      operators: nodes.length, shuffles: shuffles.length, broadcasts: nodes.filter((n) => n.kind === 'broadcast').length,
      joins: nodes.filter((n) => n.kind === 'join').length, scans: nodes.filter((n) => n.scan).length,
      python: nodes.filter((n) => n.kind === 'python').length, codegenStages: new Set(nodes.filter((n) => typeof n.codegen === 'number').map((n) => n.codegen)).size, kinds
    },
    raw: section.lines.join('\n')
  };
}

function parse(text) {
  const sections = splitSections(String(text || '')).map(analyzeSection).filter((s) => s.nodes.length);
  const preferred = sections.findIndex((s) => /physical/i.test(s.name));
  return { sections, defaultIndex: preferred >= 0 ? preferred : Math.max(0, sections.length - 1) };
}

function looksLikePlan(text) {
  return /==\s*(Physical|Optimized Logical|Analyzed Logical|Parsed Logical)\s*Plan\s*==/.test(text) || /^\s*(\*\(\d+\)\s*)?(AdaptiveSparkPlan|HashAggregate|Project|FileScan|CollectLimit|SortMergeJoin|BroadcastHashJoin)\b/m.test(text) && /\+- /.test(text);
}

module.exports = { parse, parseTree, splitSections, analyzeSection, classify, looksLikePlan, KINDS, splitTopLevel, parseKeyValues };
