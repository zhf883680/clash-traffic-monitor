# Traffic Monitor Dashboard UI Refresh Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove the redundant dashboard context, make the secondary list fully readable without horizontal scrolling, and refresh the light console UI for long node and rule names.

**Architecture:** Keep the existing single-binary Go service and embedded static frontend. Treat `web/index.html`, `web/app.js`, and `web/styles.css` as one UI unit; preserve all API calls, drilldown state, persistence, and backend behavior.

**Tech Stack:** Go, embedded HTML/CSS/JavaScript, existing `main_test.go` static asset assertions, `go test ./...`, ego-browser for visual verification.

---

### Task 1: Replace the dashboard context panel with compact header status

**Files:**
- Modify: `web/index.html`
- Modify: `web/app.js`
- Modify: `main_test.go`

- [ ] **Step 1: Write the failing test**

Update `TestEmbeddedIndexIncludesGithubAndLicenseFooter` so it rejects `id="runtimeSummary"` and `id="selectionPath"`, and requires:

```go
`id="connectionStatus"`
`id="connectionStatusText"`
`id="autoSwitchBtn"`
```

Update `TestEmbeddedAppScriptIncludesContextualDashboardLabels` so it requires `function syncHeaderStatus()` and `elements.connectionStatusText.textContent =`, and no longer requires the removed selection-path references.

- [ ] **Step 2: Run the focused tests and watch them fail**

Run: `go test ./... -run 'TestEmbeddedIndexIncludesGithubAndLicenseFooter|TestEmbeddedAppScriptIncludesContextualDashboardLabels' -count=1`

Expected: FAIL because the old runtime summary is still present and the compact status elements do not exist.

- [ ] **Step 3: Implement the compact header status**

In `web/index.html`, remove the entire `runtimeSummary` section. Add a compact connection indicator before the settings button:

```html
<div id="connectionStatus" class="connection-status" aria-live="polite">
  <span class="connection-dot" aria-hidden="true"></span>
  <span id="connectionStatusText">待连接</span>
</div>
```

In `web/app.js`:

- Replace the runtime-summary element references with `connectionStatus`, `connectionStatusText`, and `autoSwitchBtn`.
- Replace `syncContextSummary()` with `syncHeaderStatus()`.
- Mark the connection as configured or pending and mark the auto-switch button active when enabled.
- Use `buildAutoSwitchSummary()` as the status title/tooltip.
- Replace all `syncContextSummary()` calls with `syncHeaderStatus()`.
- Remove selection-path rendering from `updateViewHints()`.

- [ ] **Step 4: Run the focused tests and watch them pass**

Run: `go test ./... -run 'TestEmbeddedIndexIncludesGithubAndLicenseFooter|TestEmbeddedAppScriptIncludesContextualDashboardLabels' -count=1`

Expected: PASS.

### Task 2: Remove custom time-field clutter and fix secondary-list overflow

**Files:**
- Modify: `web/index.html`
- Modify: `web/app.js`
- Modify: `web/styles.css`
- Modify: `main_test.go`

- [ ] **Step 1: Write the failing tests**

Add a focused test in `main_test.go` that reads all three embedded assets and requires:

```go
`id="customRangeFields"`
`function syncCustomRangeVisibility()`
`class="traffic-cell"`
`secondary-traffic-breakdown`
```

Also reject the old fixed secondary-table width:

```go
if strings.Contains(styles, ".secondary-table {\n  min-width: 760px;") {
    t.Fatalf("secondary table must not require horizontal scrolling")
}
```

- [ ] **Step 2: Run the new test and watch it fail**

Run: `go test ./... -run TestEmbeddedSecondaryListAvoidsHorizontalOverflow -count=1`

Expected: FAIL because the new structure and responsive visibility logic do not exist.

- [ ] **Step 3: Implement custom range visibility**

Wrap the start and end toolbar fields in:

```html
<div id="customRangeFields" class="custom-range-fields hidden">
```

Add `customRangeFields` to the `elements` map. Add `syncCustomRangeVisibility()` and call it from `updateCustomInputs()`, the range change handler, summary-mode synchronization, and initialization. Show the fields only when `elements.range.value === "-1"`.

- [ ] **Step 4: Implement the adaptive secondary list**

Change the secondary table to three semantic columns: rank, label, traffic. Render each row as:

```html
<tr class="secondary-row" tabindex="0" data-secondary="...">
  <td class="rank-cell"><span class="rank">1</span></td>
  <td class="secondary-label-cell">...</td>
  <td class="traffic-cell">
    <strong>...</strong>
    <span class="secondary-traffic-breakdown">...</span>
  </td>
</tr>
```

Use `table-layout: fixed`, remove the secondary table minimum width, give the rank and traffic columns bounded widths, and let the label column consume remaining space. In the narrow breakpoint, stack upload/download inside the traffic cell.

- [ ] **Step 5: Run the focused test and watch it pass**

Run: `go test ./... -run TestEmbeddedSecondaryListAvoidsHorizontalOverflow -count=1`

Expected: PASS.

### Task 3: Stabilize long text and refresh the light console visual system

**Files:**
- Modify: `web/styles.css`
- Modify: `main_test.go`

- [ ] **Step 1: Write the failing style test**

Add assertions for the required layout behavior:

```go
`.secondary-table {`
`table-layout: fixed;`
`-webkit-line-clamp: 2;`
`overflow-wrap: anywhere;`
`.detail-card-title`
`.connection-status`
`.custom-range-fields`
```

- [ ] **Step 2: Run the focused test and watch it fail**

Run: `go test ./... -run TestEmbeddedStylesSupportDenseReadableLayout -count=1`

Expected: FAIL because the new visual and text rules are not present yet.

- [ ] **Step 3: Refresh tokens and panel styling**

Adjust `:root` tokens to a cooler light background, clearer border colors, slightly smaller panel radii, and restrained shadows. Keep the purple-blue accent, blue upload, green download, and red danger colors. Tighten toolbar spacing, card padding, panel title sizing, and focus treatment.

- [ ] **Step 4: Stabilize long labels**

Change truncated labels to a two-line clamp with `overflow-wrap: anywhere`. Keep full text in the existing `title` attributes. Ensure ranking totals, card totals, chips, and action controls remain non-shrinking while name regions yield width.

- [ ] **Step 5: Run the focused test and watch it pass**

Run: `go test ./... -run TestEmbeddedStylesSupportDenseReadableLayout -count=1`

Expected: PASS.

### Task 4: Full verification and visual browser review

**Files:**
- Verify: `web/index.html`
- Verify: `web/app.js`
- Verify: `web/styles.css`
- Verify: `main_test.go`

- [ ] **Step 1: Run all Go tests**

Run: `go test ./...`

Expected: PASS with no failures.

- [ ] **Step 2: Build the Go binary**

Run: `go build -o /private/tmp/traffic-monitor-ui-refresh main.go`

Expected: command exits successfully.

- [ ] **Step 3: Inspect the browser at desktop width**

Use ego-browser with real deployment data to verify:

- The runtime summary is gone.
- Secondary rows show upload, download, and total without horizontal scrolling.
- Long node and rule names occupy at most two lines and do not displace totals.
- The toolbar remains readable.

- [ ] **Step 4: Inspect a narrow viewport**

Set a narrow browser viewport and verify:

- No page-level horizontal overflow.
- Secondary traffic metrics stack beneath the label.
- Controls and cards stack cleanly.

- [ ] **Step 5: Review the final diff**

Run: `git diff --check`

Run: `git status --short`

Expected: no whitespace errors; only the design/plan docs and intended UI/test files are changed. Preserve the user's existing `main.go` and trend-test changes.
