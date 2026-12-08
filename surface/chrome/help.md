<!-- AUTO-GENERATED from this component's src/help.rs. Do not edit. -->
# chrome

The in-tree default chrome component. Chrome owns the page's layout, connection
banner, theme axis, takeover overlay, and toasts. It is an ordinary contract-v1
`dom` component: the kernel activates it like any other, and it learns everything
it renders from the ports bound to it — never from DOM queries or a side channel.

Exactly one component per surface is the chrome (`chrome = true`). Chrome places
every *other* mounted instance into a layout section; it never places itself.

## Inputs (bind these on the chrome instance)

Chrome reads 6 ports. Bind each to the channel it carries:

| Port | Channel | Carries |
|---|---|---|
| `layout` | a `brenn:` layout channel (retained, depth ≥ 1) | the layout doc (below) |
| `theme` | `local:brenn/theme` | `{ v, theme }` — the runtime theme axis |
| `takeover` | `local:brenn/takeover` | a component's request/release of the screen, `{ v, action, mode, instance }` — `mode` is `takeover` (replace the layout, and the default when absent) or `overlay` (draw over it); a `takeover` request preempts an `overlay` holder (needs the instance's `takeover` grant) |
| `link-state` | `local:brenn/link-state` | `{ v, state }` — the connection banner |
| `surface-state` | `local:brenn/surface-state` | the mounted-instance set chrome arranges |
| `toast` | `local:brenn/toast` | transient notices (live-only, retains nothing) |

A surface with no `layout` binding renders the default layout: the first three mounted instances in configured order, laid out by count (1 → `single`, 2 → `columns-2`, 3 or more → `columns-3`).

The `theme` field on the theme plane is `dark` or `light`; a surface with no theme-driving component stays `dark`.

## Output (bind this on the chrome instance)

| Port | Channel | Carries |
|---|---|---|
| `overlay-state` | `local:brenn/overlay-state` | `{ v, holder, since_stamp }` — which instance holds the fullscreen overlay (needs the surface `takeover` grant) |

Chrome publishes it on every overlay transition and only on a transition:
`holder` names the instance that took the overlay, or is `null` when the overlay
popped; `since_stamp` is the wall-clock millisecond reading of the activation the
fold ran in. The kernel reads the plane and reports the holder in the surface's
status document, which is where a fullscreen-wedged surface becomes visible.

Bind it on every surface holding the `takeover` grant. A surface that leaves the
port unbound still renders identically, but its status document reports no
overlay whether or not one is held — the instrument is dark, and a wedged bar is
indistinguishable from a healthy one. The kernel draws one warn at connect when
a takeover-granted surface's chrome has no `overlay-state` output.

## Takeover modes

One instance holds the takeover plane at a time, in the mode its request named
(`mode` is optional and defaults to `takeover`):

- `takeover` replaces the layout with the holder alone, and `#surface-root`
  carries `data-takeover`.
- `overlay` keeps the layout applied and visible and draws the holder's section
  full-viewport above it, transparent and inert to the pointer unless the
  holder's own content opts in; `#surface-root` and that section carry
  `data-overlay`.

A request on a free plane is granted. A `takeover` request while another
instance holds `overlay` preempts it: the overlay pops and the takeover is
pushed in one transition, so `overlay-state` names the new holder once. Every
other request while another instance holds the plane is denied with a warn and
nothing sent back; a holder asking for the other mode is ignored, and changes
mode by releasing first. A release pops whichever mode its sender holds. A
holder that fails or leaves is popped on the next `surface-state`.

## The layout doc

A JSON document naming which instance fills each slot of a layout kind:

```json
{
  "v": 1,
  "kind": "columns-2",
  "panels": {
    "a": {
      "instance": "left-panel",
      "label": "Inbox"
    },
    "b": {
      "instance": "right-panel"
    }
  },
  "ratio": 0.6
}
```

`kind` is one of:

- `single` — one panel filling the surface. Slots `a`; no `ratio`.
- `columns-2` — two side-by-side columns, split by `ratio`. Slots `a`, `b`; takes `ratio`.
- `columns-3` — three side-by-side columns of equal width. Slots `a`, `b`, `c`; no `ratio`.
- `main-side` — a main column beside a side column of two stacked panels — one split each way; `ratio` splits the main column from the side. Slots `a`, `b`, `c`; takes `ratio`.

Every slot the kind names must be present in `panels`, and no other key may be.
Each panel's `instance` must be a mounted, arrangeable instance (not chrome itself). `label`, if present, renders as a text header above the panel.
`ratio` is an optional split fraction, valid in `[0.15, 0.85]` inclusive, set on `#surface-root` as `--surface-ratio`, which chrome's own stylesheet sizes the first region by; present on a kind that takes no `ratio`, it rejects the whole doc. `v` must be `1`.

Chrome keeps the **last valid** layout on screen: a doc that fails to parse or
names an unknown instance is dropped and reported, never partially applied, and
never blanks the surface. A doc published while a `takeover`-mode holder is up
is stored and applied when the holder pops; under an `overlay`-mode holder it
applies at once.
