.PHONY: setup-hooks scrub-selfcheck scrub-tree check bazel-check bazel-dsl-coherence bazel-release bazel-release-dir bazel-policy-parity example-check xtask-deny build run-artifacts timing clean launchdev stopdev npm-audit e2e e2e-measure e2e-mounts dev-mounts dev-bin
# Delete partially-written targets on recipe failure. Without this, a failing
# recipe leaves the target file with a fresh mtime, causing subsequent
# incremental builds to skip it entirely.
.DELETE_ON_ERROR:

# Build identifier shared between the Rust binary (env! in
# brenn/src/build_info.rs) and the JS bundle (esbuild --define).
# Both ends must match for the stale-tab force-refresh handshake to
# green-light a WS connect. `bazel/workspace_status.sh` reads this and refuses
# to stamp an unidentifiable build; CI and the deploy pipeline set it from the
# resolved version, local dev falls back to the short git SHA so same-checkout
# builds handshake cleanly.
BRENN_BUILD_ID ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown-dev)
export BRENN_BUILD_ID

# Extra flags for every bazel invocation. Public CI sets --config=ci, the
# private deploy pipeline --config=cd; locally the .bazelrc defaults apply.
BAZEL_CONFIG ?=

# Extra flags for the example consumer workspace's bazel invocations
# (`example-check`). Separate from BAZEL_CONFIG because the example's own
# .bazelrc carries none of brenn's `ci`/`cd` configs and runs from its own
# directory, so a lane's cache flags are spelled here with absolute paths.
# EXAMPLE_LANE=ci|cd selects the block that flattens the same-named stanza in
# .bazelrc (the caches, their GC caps, the non-interactive output flags), which
# is the canonical text. Every module that builds against brenn from its own
# output base carries a flattened copy of it — this one, and one per out-of-tree
# bundle repository — so a flag change is made in .bazelrc and then transcribed.
# Unset runs the example with its own defaults.
EXAMPLE_LANE ?=
ifeq ($(EXAMPLE_LANE),)
EXAMPLE_BAZEL_CONFIG ?=
else ifeq ($(EXAMPLE_LANE),ci)
EXAMPLE_BAZEL_CONFIG ?= --disk_cache=$(CURDIR)/.bazel-disk-cache --experimental_disk_cache_gc_max_size=8G --repository_cache=$(CURDIR)/.bazel-repo-cache --repo_contents_cache= --show_timestamps --announce_rc --color=no --curses=no --keep_going
else ifeq ($(EXAMPLE_LANE),cd)
EXAMPLE_BAZEL_CONFIG ?= --disk_cache=$(HOME)/.build-cache/bazel-disk --experimental_disk_cache_gc_max_size=40G --experimental_disk_cache_gc_max_age=30d --repository_cache=$(HOME)/.build-cache/bazel-repo --show_timestamps --announce_rc --color=no --curses=no --keep_going
else
$(error EXAMPLE_LANE must be ci, cd or unset, not "$(EXAMPLE_LANE)")
endif

# The timing record: what each Bazel invocation a recipe
# makes executed rather than took from a cache, and how long it took.
#
# `$(REC)` goes in front of a recipe's command. It is the recorder script and the
# target whose recipe is running, so the script can ask Bazel for its build event
# file and compact execution log, time the command from outside — which is what
# covers a `bazel run` binary's own run time — and file the record in the
# per-user store. It is a prefix, not a replacement for the word `bazel`: the
# `bazel-check` guard in xtask's sync_guard reads that recipe as text and looks
# for `bazel test ` on one line, which a prefix keeps true.
#
# BAZEL_TIMING=off makes `$(REC)` empty and exports nothing, so every recipe line
# is then textually what it would be without the recorder — the only meaning of
# "off" that holds when the recorder itself is the suspect. The default follows
# BAZEL_CONFIG: every CI and deploy lane passes one, and a store growing on a
# runner nobody reads is not something a developer default should start.
#
# The run id is simply expanded so its `$(shell)` runs once, at parse time: an
# exported recursively expanded variable is re-expanded for every recipe line's
# environment, which would file each step of one `make check` as a run of its
# own. The goals stay recursive because `.DEFAULT_GOAL` is not set until the
# first rule below has been read. One parse is one run; no recipe here runs a
# sub-make. `REC` is recursive so `$@` is the target running it.
#
# docs/build-timing.md describes the record, the store and the reader.
ifeq ($(BAZEL_CONFIG),)
BAZEL_TIMING ?= on
else
BAZEL_TIMING ?= off
endif
ifeq ($(BAZEL_TIMING),on)
BRENN_TIMING_RUN := $(shell date -u +%Y%m%dT%H%M%S.%NZ-$$PPID)
BRENN_TIMING_GOALS = $(or $(MAKECMDGOALS),$(.DEFAULT_GOAL))
export BRENN_TIMING_RUN BRENN_TIMING_GOALS
REC = bazel/timing/record.sh $@
else ifeq ($(BAZEL_TIMING),off)
REC :=
else
$(error BAZEL_TIMING must be on or off, not "$(BAZEL_TIMING)")
endif

# Where bazel plants its convenience symlinks (--symlink_prefix in .bazelrc).
# Every path below that names a build output goes through this, because the
# configuration segment of a real output path is Bazel's to choose.
BAZEL_BIN := .bazel-bin

# The Bazel gate.
#
# Three invocations, not five. The host lane is one: the clippy and rustfmt
# aspects apply to the same `//...` in the same configuration the tests build
# in, so requesting them alongside `test` loads and analyzes that graph once and
# schedules one action pool instead of three back-to-back. Action keys are what
# the disk cache stores, not invocation shapes, so the verdict and the cached
# results are identical either way.
#
# The two wasm lanes stay separate because they are not the same graph: both
# wasm trees are reached through a platform transition (the component rule's,
# the wasm-bindgen rule's), and an aspect only applies to top-level targets, so
# clippy needs its own request under the wasm32 platform for each. The rustfmt
# aspect rides those same two requests, for the same reason.
bazel-check: bazel-dsl-coherence
	$(REC) bazel test $(BAZEL_CONFIG) --config=clippy --config=rustfmt //...
	$(REC) bazel build $(BAZEL_CONFIG) --config=clippy --config=rustfmt --platforms=//bazel/platforms:wasm32 //brenn-wasm/components/...
	$(REC) bazel build $(BAZEL_CONFIG) --config=clippy --config=rustfmt --platforms=//bazel/platforms:wasm32 //surface/...

# What //brenn-dsl and //brenn-facts-filter link out of the fltk module, asserted
# over the resolved dependency graph.
#
# Two things a test target cannot see. First, pyo3: fltk ships two flavors of
# each runtime crate and only the `:no_python` ones may appear here — a
# pyo3-flavor label compiles fine and would ship unflagged, so nothing else
# would catch it. Second, serde: `fltk-serde-core` takes its serde from a
# label_flag that `.bazelrc` points at `@crates//:serde`, and with the flag
# unset the crate silently links fltk's module-private hub instead. That one
# does fail the build, as a wall of "two different versions of crate `serde`" —
# this turns it into a named policy failure.
#
# Every reachability question is asked in labels, not in the text of labels.
# Repo names are bzlmod's to mangle, so a grep over raw cquery output either
# invents failures on a rules_rust bump or, for the negative assertions, quietly
# stops guarding anything. `somepath` resolves through Bazel's own label
# machinery instead, and the serde question gets its real form: not "is fltk's
# hub serde absent" but "does fltk-serde-core reach ours", which is the seam
# itself. The pyo3 question is the exception and is a text `filter`, because the
# flavor it looks for is a property of the crate name in whatever hub supplies
# it, not a label this workspace can name.
#
# The cquery carries the same config flags as the `bazel test` above. Bazel keys
# its analysis cache on the build options, so alternating two option sets in one
# server discards it and re-analyzes `//...` — on a path that runs at every local
# commit.
#
# The pyo3 question is asked of `//brenn-dsl:all` and `//brenn-facts-filter:all`,
# the two packages that link fltk, not of the libraries alone:
# `brennfmt` names fltk's fmt-cli and every test target names the runtime crates
# directly, so a flavor mix-up in any of those deps lists is outside a graph
# rooted at a library.
#
# `cq` writes to a file and aborts the recipe when the query itself fails, rather
# than being read through `$(...)`: a failed query produces empty stdout, which
# the negative assertion would read as "nothing found" and pass. That is the one
# assertion nothing else catches, so it must not fail open, and a command
# substitution cannot abort the recipe from inside.
#
# A step of `bazel-check` rather than a lane of its own, so every pipeline that
# already runs that verb inherits it with no workflow edit.
bazel-dsl-coherence:
	@set -e; \
	out="$$(mktemp)"; err="$$(mktemp)"; trap 'rm -f "$$out" "$$err"' EXIT; \
	cq() { $(REC) bazel cquery $(BAZEL_CONFIG) --config=clippy --config=rustfmt "$$1" >"$$out" 2>"$$err" \
	    || { echo "FAIL: bazel-dsl-coherence broken: the cquery failed: $$1"; cat "$$err"; exit 1; }; }; \
	cq 'somepath(//brenn-dsl:brenn-dsl, @fltk//crates/fltk-cst-core:no_python)'; \
	test -s "$$out" \
	    || { echo "FAIL: bazel-dsl-coherence broken: //brenn-dsl does not reach fltk's runtime crates"; exit 1; }; \
	cq 'filter("pyo3", deps(//brenn-dsl:all + //brenn-facts-filter:all))'; \
	test ! -s "$$out" \
	    || { echo "FAIL: pyo3 is in the graph of //brenn-dsl or //brenn-facts-filter; a pyo3-flavor fltk target crept in"; cat "$$out"; exit 1; }; \
	cq 'somepath(//brenn-dsl:brenn-dsl, @crates//:serde)'; \
	test -s "$$out" \
	    || { echo "FAIL: bazel-dsl-coherence broken: //brenn-dsl links no serde from this workspace's hub"; exit 1; }; \
	cq 'somepath(@fltk//crates/fltk-serde-core:no_python, @crates//:serde)'; \
	test -s "$$out" \
	    || { echo "FAIL: fltk-serde-core does not reach @crates//:serde; the .bazelrc serde flag is not reaching it"; exit 1; }; \
	echo "bazel-dsl-coherence: no pyo3, one serde (@crates//:serde)"

# The deploy tarball's staged tree, and the gates on it.
#
# Needs BRENN_BUILD_ID: the release config stamps, and the workspace status
# command refuses to emit an unidentifiable build.
bazel-release:
	$(REC) bazel build $(BAZEL_CONFIG) --config=release-package //deploy:release_package
	$(REC) bazel test $(BAZEL_CONFIG) --config=release-package //deploy:all

# Prints the absolute path of the tree `bazel-release` staged, and nothing else,
# so the deploying repo can tar it. Derived rather than spelled out: the
# configuration segment of an output path is Bazel's to choose, and the
# convenience symlinks point at whichever configuration built last — a lane that
# also runs `bazel-check` would find a dev-configuration package there.
#
# Fail-closed, because the consumer tars whatever this prints. A command
# substitution that fails inside a `printf` leaves the enclosing recipe exiting
# 0 with a truncated path — `/` or the bare execroot, which exists and holds the
# mirrored source tree, so the tar step would succeed and ship a tarball with no
# bin/.
bazel-release-dir:
	@set -e; \
	root=$$(bazel info $(BAZEL_CONFIG) --config=release-package execution_root); \
	rel=$$(bazel cquery $(BAZEL_CONFIG) --config=release-package --output=files //deploy:release_package); \
	test -n "$$root" || { echo "bazel info printed no execution_root" >&2; exit 1; }; \
	test -n "$$rel" || { echo "bazel cquery printed no output path for //deploy:release_package" >&2; exit 1; }; \
	test -d "$$root/$$rel" || { echo "$$root/$$rel is not a directory; run bazel-release first" >&2; exit 1; }; \
	printf '%s/%s\n' "$$root" "$$rel"

# The policy scan's file set against the tracked tree, in both directions.
#
# Not a lane of `bazel-check`, and deliberately: the Bazel side is a filesystem
# glob, so every untracked scratch file in a working tree is a difference. On a
# clean checkout — CI's tree — that is exactly the signal wanted, which is where
# this runs. Two invocations because the comparison needs the manifest built
# first and then a binary run against it with the workspace still in view.
bazel-policy-parity:
	$(REC) bazel build $(BAZEL_CONFIG) //:policy_manifest
	$(REC) bazel run $(BAZEL_CONFIG) //xtask -- policy-parity --root $(CURDIR) --manifest $(CURDIR)/$(BAZEL_BIN)/policy_manifest.txt

# The out-of-tree authoring example: the same gate set an in-tree component
# gets, plus the fit check over the root document that imports the packaged
# module, plus the surface kit staging one kind from the example's own package.
#
# Not a step of `check`: the example is its own Bazel output base, so the disk
# cache does not bridge the two and every brenn-dsl/brenn-guest change would
# compile twice at the hook. CI runs it on every push (see
# TODO(example-check-precommit) at `check`).
#
# The two calls of the surface kit spell their paths differently and both are
# gated here: the example's own kind is the kit called from a consumer package,
# and the second line is one of brenn's kinds built from the example's output
# base, which is the kit called from brenn's package with brenn in the external
# repository position. One transpile each, not brenn's whole served tree.
#
# The third line covers the remaining js-tool path: it is only reachable from
# a consumer-position build, so it is gated here or nowhere.
example-check:
	cd examples/component && bazel test $(EXAMPLE_BAZEL_CONFIG) //...
	cd examples/component && bazel build $(EXAMPLE_BAZEL_CONFIG) @brenn//surface:echo-stub_assets
	cd examples/component && bazel build $(EXAMPLE_BAZEL_CONFIG) @brenn//frontend:dist

# The advisory gate over every Cargo workspace `xtask/src/deny.rs`
# `WORKSPACES` lists. Outside `bazel-check` because cargo-deny fetches an
# advisory database over the network, which a sandboxed test target has no
# business doing. `--root` is explicit: `bazel run` starts the binary in its
# runfiles tree, not the workspace.
# Install with: cargo install --locked cargo-deny
xtask-deny:
	$(REC) bazel run $(BAZEL_CONFIG) //xtask -- deny --root $(CURDIR)

# Full pre-commit check suite: the Bazel graph, the policy scan's file-set
# parity against git, the Rust advisory gate, and the scrub gate's own
# liveness. Each step is independently invocable and streams its own output.
#
# `scrub-selfcheck` is here because nothing else runs it: the hook-binary floor
# is local by nature (it reads cargo's install registry), and CI never runs
# `make check`.
#
# TODO(npm-audit-precommit): `npm-audit` is not a step here, so nothing audits
# the three npm trees — that gate has no CI job either, and nothing but the
# TODO entry forces the gap closed. The target still works; run `make npm-audit`
# by hand meanwhile. It came out because npm's
# `/-/npm/v1/security/audits/quick` endpoint timed out and returned 503 for a
# full day, failing every commit in the repo regardless of content. Put it back
# in this list once the endpoint is reliable again.
#
# TODO(example-check-precommit): `example-check` is not a step here. After ~2
# weeks of CI runs, read the step's warm-cache wall-clock from the run
# summaries: under one minute it joins this list; over, the number is recorded
# in this comment and it stays out.
check: bazel-check bazel-policy-parity xtask-deny scrub-selfcheck
	@echo "check: all steps passed (bazel-check bazel-policy-parity xtask-deny scrub-selfcheck)"

build:
	$(REC) bazel build $(BAZEL_CONFIG) //...

# The timing record's reader, over runs recorded from this checkout. It is not
# itself recorded, so reading a run adds none, and it runs with the options of
# `make build` and of the last steps of `make check`, so it discards no
# analysis cache after either. TIMING_ARGS is the view and its options:
# `runs`, `show [<run>]` (the default: the newest run) or `rebuilt`.
TIMING_ARGS ?= show
timing:
	bazel run $(BAZEL_CONFIG) //xtask -- timing --root $(CURDIR) $(TIMING_ARGS)

# What a running server reads: the binary, the two asset trees the configs name,
# and the components root it resolves packages against — which stages the
# artifact of every package a config can name, so the test-only guests are not
# built. `build` stays the everything verb; this is the subset `launchdev` and
# `e2e` need, so starting a dev server does not first compile and link every
# test binary in the graph.
RUN_TARGETS := //brenn:brenn //brenn-tool //frontend:dist //surface:dist //brenn-wasm:install_tree

# Bare apps' Claude Code runs `brenn-tool` from the server's own PATH, and boot
# refuses a bare app without it there; dev and e2e are bare-only. The directory
# put on PATH holds that one binary: the Bazel package directory beside it also
# holds the crate's test binaries, which would shadow commands of the same name.
DEV_BIN_DIR := .dev-bin
TOOL_PATH := PATH=$(abspath $(DEV_BIN_DIR)):$$PATH

run-artifacts:
	$(REC) bazel build $(BAZEL_CONFIG) $(RUN_TARGETS)

dev-bin: run-artifacts
	@rm -rf $(DEV_BIN_DIR)
	@mkdir -p $(DEV_BIN_DIR)
	@ln -s $(abspath $(BAZEL_BIN))/brenn-tool/brenn-tool $(DEV_BIN_DIR)/brenn-tool

# How the scrub gate's pinned binary is reached: the crates.io release
# tools/scrub/Cargo.toml pins, built and run by Bazel with the vended gitleaks
# first on its PATH; nothing is installed. The mode and its arguments follow
# the `--`. Recursively expanded so the `$@` in `$(REC)` names the target that
# uses it.
BRENN_SCRUB = $(REC) bazel run $(BAZEL_CONFIG) //tools/scrub:brenn-scrub --

# Asserts the scrub gate is live on this clone. The hook binary — the
# brenn-scrub the git and Claude hooks exec from PATH — exists and is at or
# above the release tools/scrub/Cargo.toml pins (dev/scrub-hook-floor.sh); the
# repo's kit (.gitleaks.toml, the three hook shims, .gitignore,
# core.hooksPath) passes `init --check` as run by the pinned binary Bazel
# builds from crates.io, the same bytes on every machine.
scrub-selfcheck:
	@$(REC) ./dev/scrub-hook-floor.sh
	$(BRENN_SCRUB) init --check

# Canonical release-gate sweep: the tree must be free of disallowed strings,
# scanned by the pinned binary with the pinned gitleaks. An `--exclude`
# prefix that matches no tracked file panics, so a stale exclude added here
# would fail this target loudly rather than silently pass.
# TODO(scrub-tree-auto-gate): nothing runs this automatically, so the
# green-tree invariant and the stale-exclude panic only fire when someone
# remembers to invoke it. Wiring it into `check` and CI waits on a release
# whose `tree` honours the `diff-only` tag.
scrub-tree:
	$(BRENN_SCRUB) tree

# Developer-machine setup, not a build lane. The hooks exec brenn-scrub from
# PATH, so the developer installs it: the newest crates.io release, unless
# cargo's registry already lists one at or above the floor
# tools/scrub/Cargo.toml pins (so re-running is free). Only the floor script's
# below-floor status (3) installs; any other failure stops the target with its
# own message. `--force` is required the first time on a machine that
# installed the in-tree crate: cargo refuses to overwrite a binary owned by
# another package (`scrub`) without it. `--locked` builds the dependency
# versions the release was tested with. The pinned bytes `make check`
# validates are Bazel's (//tools/scrub:brenn-scrub) and need nothing
# installed.
setup-hooks:
	@./dev/scrub-hook-floor.sh --registry >/dev/null || { \
	    s=$$?; [ $$s -eq 3 ] || exit $$s; \
	    cargo install --locked --force brenn-scrub; \
	}
	@./dev/scrub-hook-floor.sh
	git config core.hooksPath .githooks
	@rm -f .git/hooks/pre-commit
	@command -v gitleaks >/dev/null 2>&1 || { \
	    echo "gitleaks not found on PATH. Run 'brenn-scrub tree': it names the release it requires and where to get it."; \
	}
	@echo "setup-hooks: done."

e2e/node_modules: e2e/package-lock.json
	cd e2e && npm ci

# How pnpm is reached: the binary rules_js vendors, run through bazel. Pinned
# by MODULE.bazel and MODULE.bazel.lock like every other tool the build
# executes, and nothing has to be installed on the machine. `--dir` is absolute
# in the recipe below because `bazel run` starts the binary in its runfiles
# tree, not the workspace. Recursively expanded so the `$@` in `$(REC)` names
# the target that uses it.
PNPM = $(REC) bazel run $(BAZEL_CONFIG) -- @pnpm//:pnpm

# Fail the build on known advisories in all three npm trees (full audit, dev
# deps included). `frontend` and `surface` are audited through pnpm because
# `pnpm-lock.yaml` is the lockfile the build installs from — auditing what
# actually ships. `e2e` drives real browsers, sits outside the build graph, and
# has only `package-lock.json`, so it keeps `npm audit`.
npm-audit: e2e/node_modules
	$(PNPM) --dir $(CURDIR)/frontend audit
	$(PNPM) --dir $(CURDIR)/surface audit
	cd e2e && npm audit

DEV_PIDFILE := .dev-server.pid

# A dev server's roots come from a mounts document, and a mount is one directory
# holding `components/`, `surface/` and/or `modules/` beside a `VERSION` — a
# shape no build output has. So the document is synthesized: one mount, `brenn`,
# whose three trees are symlinks onto the loose outputs `run-artifacts` builds
# and onto the authored spec root. Regenerated on every spawn so a rebuilt tree
# is never served through a stale link.
DEV_MOUNTS_DIR := .dev-mounts
DEV_MOUNTS := $(DEV_MOUNTS_DIR)/mounts.brenn
# The `brenn` mount spec: the dev server's one mount, and the e2e server's first.
BRENN_MOUNT_SPEC := brenn=components:$(BAZEL_BIN)/brenn-wasm/install_tree,surface:$(BAZEL_BIN)/surface/dist,modules:config/specs

dev-mounts: run-artifacts
	@./bazel/wasm/dev_mounts.sh $(DEV_MOUNTS_DIR) \
	    "$(BRENN_MOUNT_SPEC)" \
	    > /dev/null

# The e2e server's mounts: the dev mount (`BRENN_MOUNT_SPEC`), plus
# `e2e-fixtures`, which serves the `processor-page-bytes-test` fixture kind from
# its staged assets and its authored spec, `e2e-sdk-fixtures` and
# `e2e-page-blobs-fixtures`, which serve `processor-sdk-bytes-test` and
# `processor-page-blobs-test` the same way, and `e2e-blobs-fixtures`, whose
# components root holds the one `processor-blobs-test` package the e2e config
# places at top level and whose surface root serves the same kind to the
# `blobs` page, and `e2e-skin-fixtures`, whose surface tree holds the `plain`
# fixture skin and nothing else, worn by the `bar-plain` page. A mount's surface
# tree is one stage directory, and a kind or skin may sit under only one mount,
# so each fixture has its own. Only `make e2e` reads this document, so neither the dev server nor
# any deployment serves the fixtures. The `modules:` directories are the ones
# `shipped_module_roots` in `brenn-lib/src/config/test_fixtures.rs` compiles
# `brenn.e2e.brenn` against under `make check`; nothing checks that the two
# agree, so move them together.
E2E_TARGETS := //surface:processor-page-bytes-test_assets //surface:processor-sdk-bytes-test_assets \
    //surface:processor-page-blobs-test_assets //surface:processor-blobs-test_assets \
    //brenn-wasm/components/processor-blobs-test:e2e_install_tree //surface:plain_skin
E2E_MOUNTS_DIR := .e2e-mounts
E2E_MOUNTS := $(E2E_MOUNTS_DIR)/mounts.brenn

e2e-mounts: run-artifacts
	$(REC) bazel build $(BAZEL_CONFIG) $(E2E_TARGETS)
	@./bazel/wasm/dev_mounts.sh $(E2E_MOUNTS_DIR) \
	    "$(BRENN_MOUNT_SPEC)" \
	    "e2e-fixtures=surface:$(BAZEL_BIN)/surface/processor-page-bytes-test_assets,modules:brenn-wasm/components/processor-page-bytes-test/spec" \
	    "e2e-sdk-fixtures=surface:$(BAZEL_BIN)/surface/processor-sdk-bytes-test_assets,modules:brenn-wasm/components/processor-sdk-bytes-test/spec" \
	    "e2e-blobs-fixtures=components:$(BAZEL_BIN)/brenn-wasm/components/processor-blobs-test/e2e_install_tree,surface:$(BAZEL_BIN)/surface/processor-blobs-test_assets,modules:brenn-wasm/components/processor-blobs-test/spec" \
	    "e2e-page-blobs-fixtures=surface:$(BAZEL_BIN)/surface/processor-page-blobs-test_assets,modules:brenn-wasm/components/processor-page-blobs-test/spec" \
	    "e2e-skin-fixtures=surface:$(BAZEL_BIN)/surface/plain_skin" \
	    > /dev/null

# Hermetic e2e config server settings, mirrored from brenn.e2e.brenn.
E2E_BIN := $(BAZEL_BIN)/brenn/brenn
E2E_BASE_URL := http://127.0.0.1:3100
# The document the harness actually serves is a copy: the reload specs rewrite
# it in place and signal the server, and the checked-in original must not move.
# It sits at the workspace root because `use config::bar::*` resolves relative
# to the document's own directory.
E2E_LIVE_CONFIG := .e2e-live.brenn
E2E_DB := target/e2e/brenn.db
# The default run leaves out the timing workload, which `e2e-measure` selects.
E2E_PLAYWRIGHT_ARGS := --grep-invert @measure

# Browser-level end-to-end tests (Playwright). Deliberately NOT part of
# `make check`: needs installed Playwright browsers and a live server. Fresh DB
# every run (rm -rf target/e2e) keeps it hermetic. Mints an invite via the
# built binary, copies the document to the writable live path the reload specs
# rewrite, starts the hermetic server backgrounded (launchdev pattern —
# no output redirection, which would hang the pipe against the backgrounded
# process), polls the login page until ready (checking server liveness first
# each iteration so a bind failure is reported, not masked by a foreign
# listener), runs the specs with the base URL and invite exported, and always
# stops the server (trap), propagating the
# test exit code. Chromium is the one genuine one-time setup step; a missing
# browser fails fast with the install command before any server starts.
#
# TODO(e2e-in-ci): no gate runs this suite, so it can rot red indefinitely —
# blocked on chromium provisioning on the runner and on the port-3100 server
# this target boots.
e2e: run-artifacts e2e-mounts dev-bin e2e/node_modules
	@cd e2e && node -e "const{chromium}=require('@playwright/test');const fs=require('fs');const p=chromium.executablePath();if(!fs.existsSync(p)){console.error('ERROR: Playwright chromium browser not installed. Run: cd e2e && npx playwright install chromium');process.exit(1);}"
	@rm -rf target/e2e
	@mkdir -p target/e2e
	@set -e; \
	if curl -sf -o /dev/null $(E2E_BASE_URL)/auth/login 2>/dev/null; then \
	    echo "ERROR: $(E2E_BASE_URL) is already serving before we started — a leaked e2e server or a port clash on 3100. Kill it before running make e2e."; exit 1; \
	fi; \
	cp brenn.e2e.brenn $(E2E_LIVE_CONFIG); \
	invite=$$($(E2E_BIN) --config $(E2E_LIVE_CONFIG) --mounts $(E2E_MOUNTS) invite); \
	$(TOOL_PATH) $(E2E_BIN) --config $(E2E_LIVE_CONFIG) --mounts $(E2E_MOUNTS) serve & \
	srv=$$!; \
	trap 'kill $$srv 2>/dev/null || true' EXIT INT TERM; \
	echo "e2e: server PID $$srv; polling $(E2E_BASE_URL)/auth/login ..."; \
	ready=0; \
	for i in $$(seq 1 60); do \
	    kill -0 $$srv 2>/dev/null || { echo "ERROR: e2e server exited before becoming ready"; exit 1; }; \
	    if curl -sf -o /dev/null $(E2E_BASE_URL)/auth/login; then ready=1; break; fi; \
	    sleep 1; \
	done; \
	[ "$$ready" -eq 1 ] || { echo "ERROR: e2e server not ready within 60s"; exit 1; }; \
	cd e2e && BRENN_E2E_BASE_URL=$(E2E_BASE_URL) BRENN_E2E_INVITE=$$invite \
	    BRENN_E2E_CONFIG=$(abspath $(E2E_LIVE_CONFIG)) \
	    BRENN_E2E_CONFIG_SOURCE=$(abspath brenn.e2e.brenn) \
	    BRENN_E2E_SERVER_PID=$$srv \
	    BRENN_E2E_BIN=$(abspath $(E2E_BIN)) \
	    BRENN_E2E_DB=$(abspath $(E2E_DB)) \
	    npx playwright test $(E2E_PLAYWRIGHT_ARGS)

# The Chromium timing workload (`e2e/tests/bytes-measure.spec.ts`), run alone
# on its own fresh `e2e` server. Hand-run; it prints timings and asserts none.
e2e-measure: E2E_PLAYWRIGHT_ARGS := --grep @measure
e2e-measure: e2e

# Start the dev server in the background. Builds what the server reads, then
# execs the built binary from the workspace root so the relative paths in
# brenn.dev.brenn — the database, the log dir, the asset trees — resolve where
# they always did.
launchdev: run-artifacts dev-mounts dev-bin
	@if [ -f $(DEV_PIDFILE) ] && kill -0 $$(cat $(DEV_PIDFILE)) 2>/dev/null; then \
		echo "Dev server already running (PID $$(cat $(DEV_PIDFILE)))"; \
	else \
		$(TOOL_PATH) $(BAZEL_BIN)/brenn/brenn --config brenn.dev.brenn --mounts $(DEV_MOUNTS) serve & \
		echo $$! > $(DEV_PIDFILE); \
		echo "Dev server started (PID $$!)"; \
		sleep 1; \
	fi

# Stop the dev server.
stopdev:
	@if [ -f $(DEV_PIDFILE) ]; then \
		kill $$(cat $(DEV_PIDFILE)) 2>/dev/null && echo "Dev server stopped" || echo "Dev server not running"; \
		rm -f $(DEV_PIDFILE); \
	else \
		echo "No PID file found"; \
	fi

clean:
	bazel clean
	rm -rf target/e2e
	rm -rf $(E2E_MOUNTS_DIR)
	rm -f $(E2E_LIVE_CONFIG)
