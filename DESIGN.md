---
version: alpha
name: Lakehouse Studio
description: Operational visual pipelines for a Kubernetes lakehouse.
colors:
  primary: "#67E8C1"
  on-primary: "#10251F"
  surface: "#101215"
  on-surface: "#EDF1F7"
  panel: "#191D23"
  on-panel: "#EDF1F7"
  muted: "#A3AFBF"
  border: "#343D49"
  ring: "#A7F3D0"
  danger: "#FFB4B4"
  on-danger: "#341414"
  warning: "#F3C969"
  on-warning: "#302511"
  subtle: "#232A33"
  on-subtle: "#EDF1F7"
typography:
  h1:
    fontFamily: 'IBM Plex Sans, Pretendard, -apple-system, BlinkMacSystemFont, Segoe UI, sans-serif'
    fontSize: 1.375rem
    fontWeight: 600
    lineHeight: 1.35
  body-md:
    fontFamily: 'IBM Plex Sans, Pretendard, -apple-system, BlinkMacSystemFont, Segoe UI, sans-serif'
    fontSize: 0.875rem
    fontWeight: 400
    lineHeight: 1.6
  code:
    fontFamily: 'IBM Plex Mono, SFMono-Regular, Consolas, monospace'
    fontSize: 0.8125rem
    lineHeight: 1.5
spacing:
  xs: 4px
  sm: 8px
  md: 16px
  lg: 24px
  xl: 32px
rounded:
  sm: 4px
  md: 8px
  lg: 12px
components:
  canvas:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.on-surface}"
  panel:
    backgroundColor: "{colors.panel}"
    textColor: "{colors.on-panel}"
    rounded: "{rounded.md}"
  button-primary:
    backgroundColor: "{colors.primary}"
    textColor: "{colors.on-primary}"
    rounded: "{rounded.sm}"
    padding: 8px
  button-secondary:
    backgroundColor: "{colors.subtle}"
    textColor: "{colors.on-subtle}"
    rounded: "{rounded.sm}"
  badge-warning:
    backgroundColor: "{colors.on-warning}"
    textColor: "{colors.warning}"
  badge-error:
    backgroundColor: "{colors.on-danger}"
    textColor: "{colors.danger}"
---

## Overview
Primary direction: operational, precise, calm, information-dense. A Korean developer/data-engineer tool, not a marketing page. n8n informs the canvas-node-inspector interaction, not copied code or branding. Avoid cream/serif editorial defaults.

## Signature Element
A connected lakehouse path on a dotted workspace, with separate data/control node colors and an execution drawer attached to the canvas. Real node status, not decorative moving particles.

## Colors
Dark neutral workspace and raised panels; mint is reserved for primary execution actions and selection. A restrained blue/amber/cyan/violet node palette may denote source/Spark/storage/verification, not global branding. Text retains AA contrast. Missing connections are neutral or amber, never green.

## Typography
System-local fonts only; no network font requirement. Korean body and labels at least 14px. Code can be 13px. Use tabular figures for execution durations. `word-break: keep-all` for Korean prose; identifiers wrap or truncate with title text.

## Layout
Desktop: compact navigation rail, pipeline list/library, central canvas, right inspector, bottom execution/plan drawer. 1440px reference viewport. At 768px inspector becomes a drawer; at 375px use a navigable step list and full-width forms rather than unreadably shrinking the graph. Main workspace owns scroll. Primary run action stays reachable.

## Elevation & Depth
Borders and layered surfaces provide hierarchy. Shadow only for dialogs, drawers and draggable nodes. No glass blur or gradients.

## Shapes
8px base radius; compact controls 4px and modal 12px. Ports clearly connectable, arrows show direction.

## Components
Reusable buttons, labeled inputs/selects, node cards, status badges, tabs, dialogs, workflow list, connection list, validation list and run timeline. States: default/hover/focus/active/disabled/loading/error/empty. Disabled actions explain why. Persisted save feedback distinct from run success. Empty run history says no runs; no invented dashboard metrics.

## Motion & Interaction
120ms color/opacity transitions; no bounce. Respect reduced motion. Nodes movable, connectable, deletable; keyboard alternatives allow adding/deleting and editing. Unsaved changes visible, explicit save. Validate/compile never implies execution.

## Do's and Don'ts
Do show readable forms and exact upstream errors after redaction. Do distinguish sample input from production. Don't claim a connection is healthy without a check. Don't expose inert navigation or dummy success messages. Don't use n8n trademarks or copied UI assets.

## Accessibility Constraints & Accepted Debt
Semantic controls with labels, visible focus, dialog focus/escape behavior, aria-live for status. Canvas has a step-list alternative. Initial implementation has no multi-user auth UI; local-only default and server token gate documented. Performance budget: avoid whole-graph rerenders on unrelated forms; fixed dimensions prevent layout shifts. Browser interaction and viewport checks are required; field p75 performance is not claimed.

## Research Log
- https://docs.n8n.io/workflows/components/nodes/ : node library, inspector, trigger/action distinction, execute/delete controls.
- https://docs.n8n.io/workflows/executions/ : execution history separate from draft editing; observed statuses only.
- https://raw.githubusercontent.com/n8n-io/n8n/master/LICENSE.md : Sustainable Use/Enterprise restrictions; use interaction references only, no copied source.
- Local auto-workflow-using-n8n is a separate Java/Gradle project with uncommitted changes; not modified.
