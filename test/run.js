'use strict';
const fs = require('fs');
const path = require('path');
const { test, run, assert } = require('./harness');
const { parse, parseTree, looksLikePlan, splitTopLevel } = require('../lib/plan');

const sample = (f) => fs.readFileSync(path.join(__dirname, '..', 'samples', f), 'utf8');

test('splitTopLevel respects brackets', () => {
  assert.deepStrictEqual(splitTopLevel('a, f(b, c), [d, e], g'), ['a', 'f(b, c)', '[d, e]', 'g']);
});

test('parses tree structure with :- and +- markers', () => {
  const nodes = parseTree([
    'Project [a]',
    '+- SortMergeJoin [k], [k], Inner',
    '   :- Sort [k ASC], false, 0',
    '   :  +- FileScan parquet t1[k] Batched: true',
    '   +- Sort [k ASC], false, 0',
    '      +- FileScan parquet t2[k] Batched: true'
  ]);
  assert.strictEqual(nodes.length, 6);
  const join = nodes[1];
  assert.strictEqual(join.children.length, 2);
  assert.strictEqual(nodes[3].parent, nodes[2].id);
  assert.strictEqual(nodes[5].parent, nodes[4].id);
  assert.strictEqual(nodes[4].parent, join.id);
});

test('extended sample: 4 sections, physical selected by default', () => {
  const r = parse(sample('sales_by_region.plan'));
  assert.strictEqual(r.sections.length, 4);
  const phys = r.sections[r.defaultIndex];
  assert.strictEqual(phys.name, 'Physical Plan');
  assert.strictEqual(phys.stats.shuffles, 4);
  assert.strictEqual(phys.stats.joins, 1);
  assert.strictEqual(phys.stats.scans, 2);
  assert.ok(phys.isAqe);
});

test('extended sample: scan details are extracted', () => {
  const phys = parse(sample('sales_by_region.plan')).sections[3];
  const scans = phys.nodes.filter((n) => n.scan);
  const orders = scans.find((n) => n.scan.table === 'sales.orders');
  assert.ok(orders, 'orders scan');
  assert.strictEqual(orders.scan.format, 'parquet');
  assert.strictEqual(orders.scan.pushedFilters.length, 3);
  assert.strictEqual(orders.scan.columns, 3);
  const cust = scans.find((n) => n.scan.table === 'sales.customers');
  assert.strictEqual(cust.scan.format, 'csv');
  const titles = phys.insights.map((i) => i.title);
  assert.ok(titles.some((t) => /Filter not pushed down/.test(t)), titles.join(' | '));
  assert.ok(titles.some((t) => /No partition pruning/.test(t)), titles.join(' | '));
  assert.ok(titles.some((t) => /Sort-merge join/.test(t)));
  assert.ok(titles.some((t) => /CSV/.test(t)));
  assert.ok(titles.some((t) => /Global sort/.test(t)), titles.join(' | '));
});

test('formatted sample: details attach by id and risks are found', () => {
  const r = parse(sample('udf_window_formatted.plan'));
  const s = r.sections[0];
  assert.strictEqual(s.nodes.length, 14);
  const scan = s.nodes.find((n) => n.scan && n.scan.table === 'events.clicks');
  assert.ok(scan && scan.formatted, 'formatted details');
  assert.strictEqual(scan.scan.location, 's3://acme-lake/events/clicks');
  const sev = (re) => s.insights.find((i) => re.test(i.title));
  assert.strictEqual(sev(/single partition/).severity, 'serious');
  assert.strictEqual(sev(/Window without partitionBy/).severity, 'serious');
  assert.strictEqual(sev(/BatchEvalPython/).severity, 'warning');
  assert.strictEqual(sev(/Broadcast hash join/).severity, 'good');
  assert.ok(sev(/Filter not pushed down/));
  assert.ok(s.score < 70);
});

test('cartesian product is critical', () => {
  const s = parse('== Physical Plan ==\nBroadcastNestedLoopJoin BuildRight, Inner\n:- FileScan parquet a[x] Batched: true\n+- BroadcastExchange IdentityBroadcastMode\n   +- FileScan parquet b[y] Batched: true').sections[0];
  assert.strictEqual(s.insights.find((i) => /NestedLoop/.test(i.title)).severity, 'critical');
});

test('looksLikePlan detection', () => {
  assert.ok(looksLikePlan(sample('sales_by_region.plan')));
  assert.ok(looksLikePlan('*(2) HashAggregate(keys=[a#1])\n+- Exchange hashpartitioning(a#1, 200)'));
  assert.ok(!looksLikePlan('def foo():\n    return 1'));
});

run();
