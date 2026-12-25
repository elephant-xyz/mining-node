---
name: Mining Node Dashboard
description: One operator's live view of a mining node, drawn as one pipe.
colors:
  background: "oklch(0.985 0.004 78)"
  foreground: "oklch(0.29 0.008 30)"
  card: "oklch(1 0 0)"
  muted: "oklch(0.955 0.005 75)"
  muted-foreground: "oklch(0.49 0.009 40)"
  border: "oklch(0.885 0.007 70)"
  input: "oklch(0.62 0.01 60)"
  ring: "oklch(0.29 0.008 30)"
  primary: "oklch(0.818 0.197 154)"
  primary-foreground: "oklch(0.29 0.008 30)"
  primary-ink: "oklch(0.5 0.12 155)"
  accent: "oklch(0.937 0.055 153)"
  accent-foreground: "oklch(0.33 0.055 160)"
  destructive: "oklch(0.53 0.195 27)"
  destructive-soft: "oklch(0.955 0.022 20)"
  success: "oklch(0.5 0.12 155)"
  warning: "oklch(0.53 0.11 68)"
  warning-soft: "oklch(0.96 0.035 85)"
  info: "oklch(0.51 0.13 250)"
  sidebar: "oklch(0.368 0.006 17)"
  sidebar-foreground: "oklch(0.97 0.004 75)"
  sidebar-muted: "oklch(0.8 0.008 60)"
  sidebar-accent: "oklch(0.3 0.006 17)"
  chart-1: "oklch(0.65 0.11 180)"
  chart-2: "oklch(0.52 0.18 290)"
  chart-3: "oklch(0.44 0.12 50)"
  chart-4: "oklch(0.63 0.12 225)"
  chart-5: "oklch(0.45 0.18 350)"
  chart-6: "oklch(0.56 0.18 140)"
  chart-7: "oklch(0.53 0.16 252)"
  chart-8: "oklch(0.61 0.13 105)"
typography:
  figure:
    fontFamily: "Inter Variable, system-ui, sans-serif"
    fontSize: "1.25rem"
    fontWeight: 600
    lineHeight: "1.75rem"
    letterSpacing: "-0.025em"
    fontFeature: "tnum"
  headline:
    fontFamily: "Inter Variable, system-ui, sans-serif"
    fontSize: "1.125rem"
    fontWeight: 600
    letterSpacing: "-0.025em"
  title:
    fontFamily: "Inter Variable, system-ui, sans-serif"
    fontSize: "0.8125rem"
    fontWeight: 600
    lineHeight: "1.25rem"
  body:
    fontFamily: "Inter Variable, system-ui, sans-serif"
    fontSize: "0.8125rem"
    fontWeight: 400
    lineHeight: "1.25rem"
    fontFeature: "tnum"
  label:
    fontFamily: "Inter Variable, system-ui, sans-serif"
    fontSize: "0.75rem"
    fontWeight: 400
    lineHeight: "1rem"
    fontFeature: "tnum"
  mono:
    fontFamily: "ui-monospace, SF Mono, Menlo, Consolas, monospace"
    fontSize: "0.75rem"
    fontWeight: 400
rounded:
  sm: "4px"
  md: "6px"
  lg: "8px"
spacing:
  tight: "8px"
  panel-gap: "12px"
  page: "16px"
components:
  button-primary:
    backgroundColor: "{colors.primary}"
    textColor: "{colors.primary-foreground}"
    rounded: "{rounded.md}"
    padding: "0 10px"
    height: "28px"
  button-outline:
    backgroundColor: "{colors.background}"
    textColor: "{colors.foreground}"
    rounded: "{rounded.md}"
    padding: "0 10px"
    height: "28px"
  button-outline-hover:
    backgroundColor: "{colors.muted}"
  choice:
    textColor: "{colors.foreground}"
    rounded: "{rounded.lg}"
    padding: "0 8px"
    height: "28px"
  choice-selected:
    backgroundColor: "{colors.accent}"
    textColor: "{colors.accent-foreground}"
  input:
    textColor: "{colors.foreground}"
    rounded: "{rounded.lg}"
    padding: "4px 10px"
    height: "32px"
  panel:
    backgroundColor: "{colors.card}"
    rounded: "{rounded.lg}"
  band:
    backgroundColor: "{colors.sidebar}"
    textColor: "{colors.sidebar-foreground}"
    height: "48px"
  band-page-current:
    backgroundColor: "{colors.sidebar-accent}"
    textColor: "{colors.sidebar-foreground}"
  track:
    backgroundColor: "{colors.border}"
    height: "4px"
  track-done:
    backgroundColor: "{colors.primary}"
---

# Design System: Mining Node Dashboard

## Overview

**Creative North Star: "One Pipe"**

The node is one pipe: Data Source, Prepare, Transform, Upload, Publish. The home page is one table with those stages as columns, and every county is one line running through them, with one bar for each stage under its own number. Green fills what is behind us.

The rest is quiet: warm paper or dark roast ground, one espresso band on top, flat 1px lines, small dense type. One operator watches this for hours. Show a number only if it helps run the node, and show the unknown as unknown.

**Key Characteristics:**

- Dense rows and tables, not a grid of metric cards.
- Colour marks progress, state, selection or a chart series. It is never decoration.
- Numbers change in place, without a reload or a jump.
- Light and dark are equal. Use tokens and both work.

## Colors

Warm neutrals, espresso ink and one green. All values, light and dark, live in `src/index.css`; the values above are the light ones.

### Primary

- **Elephant Green** (`--primary`): the filled part of a track. Too bright for text: green text and thin lines use `--primary-ink`.

### Neutral

- **Warm Paper** (`--background`) under **White Card** (`--card`), split by **Paper Line** (`--border`).
- **Espresso Ink** (`--foreground`) for text, `--muted-foreground` for notes and labels.
- **Espresso Band** (`--sidebar`): the top band only.
- **Stone Grey** (`--input`): control borders, waiting work and "everything else".

### Status

- `--success`, `--warning`, `--destructive` and `--info` (work going on). The `-soft` versions are backgrounds for full-width notices.

### Named Rules

**The Green Means Done Rule.** `--primary` as a fill means finished work and nothing else. The main button and the checked box still use it as shadcn defaults; do not take that as leave for a third use.

**The Hover and Selected Rule.** Hover is `--muted`, selected is `--accent`. Never swap them. On the band they are lighter text and `--sidebar-accent`.

**The Fixed Slots Rule.** Chart slots 1 to 8 keep their order: never sort, skip ahead or cycle. A slot has one meaning per page. "Everything else" is always grey (`REST`), never a slot. Import `COLORS` and `REST` from `components/chart.tsx`; with more than eight series, `leaders` and `biggest` in `lib/series.ts` keep seven and fold the others into grey.

**The State Colours Rule.** A chart uses status colours only when its series are states, such as done, rejected and failed (`OUTCOMES`).

## Typography

**Body Font:** Inter Variable, then system-ui. One family for everything. **Mono Font:** the system mono, only for file text, record ids and raw errors.

### Hierarchy

- **Figure** (600, 20px/28px): the one number that leads a stage or the disk.
- **Headline** (600, 18px): the page's `h1`.
- **Title** (600, 13px/20px): panel and chart headings, stage heads.
- **Body** (400, 13px/20px): everything else; 500 for the number or name that leads a row.
- **Label** (400, 12px/16px): notes, table heads, legends. Chart axes are 11px.

### Named Rules

**The Title Case Rule.** Page, panel, chart and dialog headings and buttons use Title Case: "Why Records Are Rejected", "Save and Apply". Table heads, field labels, choices and sentences use sentence case.

**The Steady Numbers Rule.** Numbers are tabular (set once on `body`), right-aligned in tables, and come from `lib/format.ts`. Unknown is "–", never 0.

**The Local Time Rule.** Times are in the reader's own time zone. Use `Ago`, `Since`, `Until` or `Clock` from `components/time.tsx`; the title shows the full moment. The publish schedule is cron in UTC, and its field says so.

## Layout

- `Page` gives a page its title, its actions on the right, 16px side padding and a 1600px limit. The pipeline alone runs edge to edge. `Title` names the browser tab: page, then node.
- Every page ends in the same line: the releases and who is looking. It stands at the bottom of the window, or after the content when that is longer. Do not stretch panels to reach it.
- What runs from edge to edge keeps clear of a notch with `px-safe`; the band and the last line also at the top and the bottom.
- Panels sit 12px apart, in one column, and in two from 768px (`md`).
- `lg` is the main break. Below it the band takes two rows: the one with the name scrolls away, the page list stays and scrolls sideways.
- A phone that is folded or turned keeps its place on the page (`lib/keep-place.ts`).
- The pipeline's heads, counties and data groups share one set of columns (`COLUMNS`). Change it there only.

**The True Line Rule.** Things on one line belong together, for that is how everybody reads a table. An open county shows its data groups as lines through the same columns. Its sources have a list of their own below, because one source can feed several groups. Never put two unrelated lists side by side.

**The One Unit Rule.** All five columns count records, one for each data group that a property is in. Downloads are something else and are called downloads.

**The Standing Still Rule.** A page has its final height before its numbers arrive: "–" in a table, "Loading…" in a chart, a `Skeleton` of the real size. A count that comes and goes keeps its place (`invisible`). The room for the scrollbar is always there.

**The Wide Table Rule.** A wide table scrolls sideways inside its panel (`table.wrap`), never the page, and a shade at the edge says that there is more. Do not drop columns to make it fit; put the ones that matter most right after the name. One exception: below `md` the data groups are cards, because a list of names without states says nothing.

**The Phone Strip Rule.** Below `lg` a closed county, and every data group, is one compact strip: name, state and four short bars, each with its stage and percent. The five full stages appear only for the county that is opened. Never stack five cells for every county or group.

**The Finger Rule.** With a finger (`pointer-coarse:`) whatever is pressed is 44px high, icon buttons are 44px wide too, and fields have 16px letters, or an iPhone zooms in. Stop acts at once, so it stands apart from its neighbours. A finger cannot read a `title`: an error must also be on the page as text.

## Elevation & Depth

Flat. Pages use 1px lines and the step from `--background` to `--card`, no shadows but the shade at the edge of a wide table. Only what floats over the page (the node's menu, chart readout) has a small shadow. A dialog has a hairline ring and a dimmed page behind it.

## Shapes

Panels, fields and choices have 8px corners, small buttons and list rows 6px, core bars and checkboxes 4px. Tracks and count pills are fully round at their ends. The pipeline table has no corners.

## Components

Reuse these before making a new one. The parts in `components/ui/` are shadcn.

### Buttons

Outline, 28px high (`size="sm"`), with an icon if it helps. One filled button at most, for the step that writes. Row actions are ghost icon buttons with a label and a title. Pressing moves a button down 1px; disabled is 50% opacity.

### Choice

`Choice` shows a few options side by side, the selected one in `--accent`. For a long list use `NativeSelect`: the browser's own list suits a phone and a keyboard, and costs nothing. Keep the value in the address with `useParam`, so a link and a reload show the same page.

### Panel and Table

`Panel` is a bordered card with a heading and a quiet right side. Put tables in it with `table.wrap`, `table.table`, `table.head` and `table.body`. An empty panel says so in one line with `None`; loading shows a `Skeleton`.

### Inputs

32px high, `--input` border, and a 3px focus ring like every other control. The placeholder is the default in use. Errors appear in words next to the field or in a toast.

### Navigation

One sticky espresso band: mark and node name, pages, CPU, RAM and free disk (on a phone the disk alone), share, theme. Whoever came by a share link sees no addresses and no Settings (`GUEST` in `lib/live.ts`). A new page goes into `PAGES` in `shell.tsx` and in `App.tsx`. All pages come in one file; only the YAML editor and the share dialog load when they are opened. Counts in it are pills of one width.

**The Visible Link Rule.** A word that leads somewhere is underlined at rest, in `--input`, and the line darkens under the pointer. Never show it only on hover: a finger has none, and nobody looks for it. A county's line on the pipeline opens the county wherever it is clicked; the arrow at its left only unfolds the data groups.

### Track

`Track` is a 4px bar. Green is done, amber was rejected or failed, and bare ground is still to come. Every bar of a county or data group is a share of the number under Data Source, so no stage seems ahead of the one before it, and that column needs no bar. It always has a label with the numbers.

What nobody can know is said, never guessed. A total that will grow has a plus, its percent says "of known" where there is room, and the end of its track is hatched, so it never looks full. Without a total there is no percent and the track stays empty, except that Prepare shows how many of its dates a source has walked through. A county ends with the data groups that have an end, and names the others: "5 d left, without Tax".

### Problems

There is one list of what is wrong, and one word for it: a problem. It is sorted by what happens next. **Stopped**: no work is done there, mostly until the operator acts. **Slowed Down**: the node goes on and keeps trying. **Rejected Records**: left out of what is published. Nothing is in it twice.

A problem is one line: what is wrong, why, and at the right how many records or when the next try is. Under a stopped one stands what to do, in full. A line opens to its causes or places at the left and their records at the right, with Copy. No bars and no percent: the numbers are aligned and sorted, that is enough. All filters stand together at the top and in the address. A county's own page has the same lines.

### Status

**The Icon and Word Rule.** Status is always an icon plus a word, never colour alone. Use `HealthMark`, `PhaseMark` and `SeverityMark` from `components/status.tsx`. Two of them carry the word only as a label for screen readers, so put the reason or state in text beside them.

### Chart

`Chart` has the title, unit, legend, keyboard reading and the same numbers as a table. Use bars for amounts per hour, lines for rates and shares, stacks for parts of a whole. A gap in the data stays a gap. All charts are equally high, and a long legend takes room from the plot. Charts that share colours appear together, when all their answers are in.

### Motion

Going into a county slides forward, coming back slides back. Other pages change at once, like the band: a fade between them reads as blinking. Live numbers, tracks, core bars and the icons of running work stand still: something always runs here, and motion without an end costs more than the rest of the page. Only a button that waits for its answer spins. Everything respects reduced motion.

## Do's and Don'ts

### Do:

- **Do** use tokens, and look at the page in light, in dark and at phone width.
- **Do** give amber and red a reason in words. A reject share turns amber only above 5%.
- **Do** say what an action does to running work before it is taken.

### Don't:

- **Don't** fill anything with `--primary` unless it shows finished work.
- **Don't** reorder chart colours or give one colour two meanings on a page.
- **Don't** show a status by icon or colour alone.
- **Don't** let a table widen the page.
- **Don't** add a grid of metric cards, a sidebar or shadows on panels.
