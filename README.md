# 🧭 Spark Plan Visualizer

![VS Code](https://img.shields.io/badge/VS%20Code-%5E1.85-007ACC?logo=visualstudiocode) ![License](https://img.shields.io/badge/license-MIT-green) ![Dependencies](https://img.shields.io/badge/runtime%20deps-0-brightgreen) ![Spark](https://img.shields.io/badge/Apache%20Spark-3.x-E25A1C?logo=apachespark&logoColor=white)

**Spark Plan Visualizer turns the wall of text from `df.explain()` into an interactive execution graph.** It also reviews the plan for performance risks: unnecessary shuffles, missing predicate pushdown, Cartesian joins, single-partition bottlenecks, Python UDF stages and more.

> Stop squinting at `+- Exchange hashpartitioning(...)` trees. See the plan, find the shuffle, fix the job.

© 2026 Imudaypamu · Source: [github.com/Imudaypamu/spark-plan-visualizer](https://github.com/Imudaypamu/spark-plan-visualizer)

---

## Features

### 🗺 Interactive execution graph
- Parses **all explain modes**: `explain()`, `explain(True)` / `extended` (all four stages), `explain("formatted")` (tree plus numbered details) and `explain("cost")`.
- Understands **Adaptive Query Execution** plans (`AdaptiveSparkPlan`, `Final Plan` / `Initial Plan`, query stages) and whole-stage codegen markers `*(n)`.
- A layered DAG shows data flowing from the scans down to the result. Nodes are color-coded by kind: Scan, Shuffle, Broadcast, Join, Aggregate, Sort, Filter/Project and Python UDF.
- **Zoom** with the scroll wheel, **pan** by dragging, use **Fit** to reset, and **export the graph as SVG**.
- Click any node to highlight its full upstream and downstream lineage and open its details.
- Switch between **Parsed → Analyzed → Optimized → Physical** stages with one click.

### 🚨 Risk analysis and plan score
Every plan gets a **0–100 score** and a ranked list of insights. Click an insight to zoom the graph to that operator.

| Severity | Detects |
|---|---|
| Critical | `BroadcastNestedLoopJoin`, `CartesianProduct` |
| Serious | `Exchange SinglePartition` (all rows through one task), `Window` with no `partitionBy` |
| Warning | Filters **not pushed down** to the scan, **no partition pruning** on partitioned paths, row-at-a-time `BatchEvalPython`, 4+ shuffles |
| Info | Sort-merge joins (with broadcast advice), default 200 shuffle partitions without AQE, global sorts, CSV/JSON inputs, wide reads (30+ columns), `explode`, initial AQE plans |
| Good | Broadcast hash joins, cache hits (`InMemoryTableScan`), reused exchanges |

### 📊 Dashboard panels
- **KPIs**: plan score, operators, codegen stages, shuffles, broadcasts, join mix, scan formats and Python stages.
- **Operator details**: partitioning, keys, join type and build side, pushed / partition / data filters, read schema, plus all `formatted` properties.
- **Data sources** table: format, table, S3/HDFS location, column count, pushed filters and partition filters.
- **Joins & shuffles** table: strategy, partition counts and keys.
- **Operator mix** chart and **raw plan** view with copy.
- **Export report** as Markdown, ready to paste into a pull request or Jira ticket.

### ✍️ Editor integration
- **`Spark Plan` language mode** with syntax highlighting for `.plan` / `.sparkplan` files.
- A **CodeLens** ("Visualize Spark plan") appears above any `== Physical Plan ==` block in text, log or Markdown files. That's handy for EMR or Glue driver logs.
- Visualize the **selection**, the **current file**, the **clipboard**, or a file from the Explorer context menu.

---

## Usage

1. In PySpark, print a plan: `df.explain(mode="formatted")` or `df.explain(True)`.
2. Copy the output, then run **Spark Plan: Visualize Plan from Clipboard**. Or select it in any editor and press `Ctrl+Alt+P` (`Cmd+Alt+P` on Mac).
3. Explore the graph, read the insights, and export a report.

No plan handy? Run **Spark Plan: Open Plan Visualizer** and click one of the two built-in samples.

## Commands

| Command | Keybinding | Description |
|---|---|---|
| `Spark Plan: Open Plan Visualizer` | | Open the dashboard with a paste box and samples |
| `Spark Plan: Visualize Selection / Current File` | `Ctrl+Alt+P` | Visualize selected text, or the whole file |
| `Spark Plan: Visualize Plan from Clipboard` | | Visualize whatever plan text is on the clipboard |
| Explorer → **Visualize Spark Plan File** | | Right-click `.plan`, `.txt` or `.log` files |

## Samples
- [`samples/sales_by_region.plan`](samples/sales_by_region.plan): `explain(True)` output of a join plus aggregation over Parquet and CSV on S3, with AQE.
- [`samples/udf_window_formatted.plan`](samples/udf_window_formatted.plan): `explain("formatted")` output with a broadcast join, a Python UDF, and a window without `partitionBy`.

## Privacy
Plans are parsed locally in VS Code. Nothing is uploaded.

<!-- common:start -->
## Installation

**From a release (recommended)**

1. Download `spark-plan-visualizer-x.y.z.vsix` from the [Releases](https://github.com/Imudaypamu/spark-plan-visualizer/releases) page.
2. In VS Code, open the Extensions view → `⋯` menu → **Install from VSIX…** and pick the file.
   Or from a terminal: `code --install-extension spark-plan-visualizer-1.0.0.vsix`

**From source**

```bash
git clone https://github.com/Imudaypamu/spark-plan-visualizer.git
cd spark-plan-visualizer
code .        # then press F5 to launch an Extension Development Host
```

The extension is written in plain JavaScript with **zero runtime dependencies**. There's no `npm install` and no build step.

## Development

| Task | Command |
|---|---|
| Run unit tests | `node test/run.js` (or `npm test`) |
| Debug the extension | Open the folder in VS Code and press **F5** |
| Build a `.vsix` | `npx @vscode/vsce package` |
| Publish to the Marketplace | `npx @vscode/vsce publish` (requires a publisher + PAT) |

Project layout:

```
extension.js      # activation, commands, providers
lib/              # analysis engine (unit-tested, no VS Code dependency) + webview helper
media/            # dashboard UI: app.js, ui.css and charts.js (self-contained SVG charts, no CDN)
samples/          # example inputs to try the extension instantly
test/             # zero-dependency unit tests
```

## Branching model

| Branch | Purpose |
|---|---|
| `main` | Stable, released code. Every commit is tagged and shippable. |
| `develop` | Integration branch. Feature branches merge here first. |
| `release` | Release staging: version bumps, changelog and final QA before merging into `main`. |

Workflow: `feature/*` → `develop` → `release` → `main` (tagged `vX.Y.Z`).

## License

[MIT](LICENSE) · © 2026 Imudaypamu · Source: [github.com/Imudaypamu/spark-plan-visualizer](https://github.com/Imudaypamu/spark-plan-visualizer)
<!-- common:end -->
