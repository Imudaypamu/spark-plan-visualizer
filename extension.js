'use strict';
const vscode = require('vscode');
const path = require('path');
const fs = require('fs');
const { parse, looksLikePlan } = require('./lib/plan');
const { createPanel } = require('./lib/panel');

let current = null; // { panel, post }

function show(context, text, source) {
  const result = text ? parse(text) : null;
  if (text && (!result || !result.sections.length)) {
    vscode.window.showWarningMessage('Spark Plan Visualizer: no plan tree found. Paste the output of df.explain(), df.explain(True) or df.explain("formatted").');
  }
  const payload = result && result.sections.length ? { ...result, source: source || 'Pasted plan', text } : null;
  const { panel, reused, post } = createPanel(context, {
    viewType: 'sparkPlan.dashboard', title: 'Spark Plan', script: 'app.js',
    initial: { plan: payload },
    onMessage: async (msg, _p, postMsg) => {
      if (msg.type === 'ready') { if (current && current.pending) { postMsg('plan', current.pending); current.pending = null; } }
      else if (msg.type === 'parse') {
        const r = parse(msg.payload.text || '');
        if (!r.sections.length) { postMsg('error', { message: 'No plan tree found in the pasted text.' }); return; }
        postMsg('plan', { ...r, source: 'Pasted plan', text: msg.payload.text });
      } else if (msg.type === 'loadSample') {
        const file = path.join(context.extensionPath, 'samples', msg.payload.name);
        const t = fs.readFileSync(file, 'utf8');
        postMsg('plan', { ...parse(t), source: `Sample: ${msg.payload.name}`, text: t });
      } else if (msg.type === 'saveReport') {
        const doc = await vscode.workspace.openTextDocument({ language: 'markdown', content: msg.payload.markdown });
        await vscode.window.showTextDocument(doc, vscode.ViewColumn.Beside);
      }
    }
  });
  current = { panel, post, pending: payload };
  panel.onDidDispose(() => { current = null; });
  if (reused && payload) { post('plan', payload); current.pending = null; }
}

function textFromEditor() {
  const ed = vscode.window.activeTextEditor;
  if (!ed) return null;
  const sel = ed.selection;
  const text = sel && !sel.isEmpty ? ed.document.getText(sel) : ed.document.getText();
  return { text, source: path.basename(ed.document.fileName || 'Untitled') + (sel && !sel.isEmpty ? ' (selection)' : '') };
}

class PlanLens {
  constructor() { this._onDidChange = new vscode.EventEmitter(); this.onDidChangeCodeLenses = this._onDidChange.event; }
  provideCodeLenses(doc) {
    if (doc.lineCount > 20000) return [];
    const lenses = [];
    for (let i = 0; i < doc.lineCount; i++) {
      const t = doc.lineAt(i).text;
      if (/^==\s*(Physical Plan|Parsed Logical Plan)\s*==/.test(t) || (i === 0 && /^(AdaptiveSparkPlan|\*\(\d+\)|CollectLimit|HashAggregate|Project)/.test(t))) {
        const end = findPlanEnd(doc, i);
        lenses.push(new vscode.CodeLens(new vscode.Range(i, 0, i, 0), { title: '$(type-hierarchy) Visualize Spark plan', command: 'sparkPlan.visualizeRange', arguments: [doc.uri, i, end] }));
      }
    }
    return lenses;
  }
}
function findPlanEnd(doc, start) {
  // extend through consecutive explain sections until two blank lines or a non-plan line after a blank
  let blank = 0; let i = start + 1;
  for (; i < doc.lineCount; i++) {
    const t = doc.lineAt(i).text;
    if (!t.trim()) { blank++; if (blank >= 3) break; continue; }
    if (blank && !/^(==|\(\d+\)|[A-Z*+:| ]|Output|Input|Arguments|Location|ReadSchema|Batched|PushedFilters|Condition|Left keys|Right keys|Join)/.test(t)) break;
    blank = 0;
  }
  return i;
}

function activate(context) {
  const lens = new PlanLens();
  context.subscriptions.push(
    vscode.commands.registerCommand('sparkPlan.open', () => show(context, null)),
    vscode.commands.registerCommand('sparkPlan.visualizeSelection', () => {
      const t = textFromEditor();
      if (!t || !t.text.trim()) { show(context, null); return; }
      if (!looksLikePlan(t.text)) vscode.window.showInformationMessage('This does not look like a Spark plan, trying anyway…');
      show(context, t.text, t.source);
    }),
    vscode.commands.registerCommand('sparkPlan.visualizeClipboard', async () => {
      const t = await vscode.env.clipboard.readText();
      if (!t.trim()) { vscode.window.showWarningMessage('Clipboard is empty.'); return; }
      show(context, t, 'Clipboard');
    }),
    vscode.commands.registerCommand('sparkPlan.visualizeFile', async (uri) => {
      const target = uri || (vscode.window.activeTextEditor && vscode.window.activeTextEditor.document.uri);
      if (!target) return;
      const doc = await vscode.workspace.openTextDocument(target);
      show(context, doc.getText(), path.basename(target.fsPath));
    }),
    vscode.commands.registerCommand('sparkPlan.visualizeRange', async (uri, start, end) => {
      const doc = await vscode.workspace.openTextDocument(uri);
      show(context, doc.getText(new vscode.Range(start, 0, end, 0)), `${path.basename(uri.fsPath)}:${start + 1}`);
    }),
    vscode.languages.registerCodeLensProvider([{ language: 'sparkplan' }, { language: 'plaintext' }, { language: 'log' }, { language: 'markdown' }], lens)
  );
  return { parse };
}
function deactivate() {}
module.exports = { activate, deactivate };
