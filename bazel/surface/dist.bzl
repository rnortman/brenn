"""Assembly of `surface/dist`, the browser asset tree.

What the server serves and the deploy tarball carries is one directory: the
kernel's wasm-bindgen bundle under its frozen `brenn_*` name, each component's
documentation sidecars renamed to match, and one jco-transpiled tree per
processor kind beside the boot-validation manifest that binds it to the
component bytes it came from, and to the kind's stylesheet when it ships one.

Each crate stages its own contribution, so the dir → artifact naming stays in
the package that owns the crate, and `surface_dist` merges the stages.

## External authoring contract

This file is loaded across module boundaries: a repository that declares
`bazel_dep(name = "brenn")` builds and stages its page-hosted components with
it, so it is an external API with the same standing as `//bazel/wasm:defs.bzl`.
The contract is exactly three macros:

  `surface_processor_assets(name, kind, component, spec, help, schema, stylesheet)`,
  `surface_skin(name, skin, stylesheet, assets)`,
  `shell_kit_stylesheet(name, stylesheet)`.

Three are not. `surface_crate_stage` and `surface_dist` assemble *this* tree —
the kernel bundle, brenn's own kinds' flat sidecars, the merge — and a bundle's
surface root carries none of that; an out-of-tree kind's sidecars are the
macro's `help` and `schema`. `//bazel/surface:defs.bzl`'s `surface_processor_component`
is the in-tree wrapper that also builds a host half and generates help; the
guest half it builds is the `wasm_guest_cdylib` + `wasm_component` pair
`//bazel/wasm:defs.bzl` already exports, which is what an out-of-tree caller
uses.

Evolution policy and label anchoring are `//bazel/wasm:defs.bzl`'s: each macro
is a build-time contract, hard-cut at the pin a consumer names, while the
`processor/<kind>/` and `skin/<name>/` trees they emit and the records inside them are a runtime
contract and move only additively (`docs/component-packages.md`, *Contract
evolution*). Every implicit label here is `Label(...)`-wrapped, because a bare
label string in a macro body resolves against the caller's package.
"""

load("@aspect_bazel_lib//lib:copy_to_directory.bzl", "copy_to_directory")
load("@aspect_rules_js//js:defs.bzl", "js_run_binary")
load("@bazel_skylib//rules:copy_file.bzl", "copy_file")
load("//bazel/js:defs.bzl", "bindir_relative")
load("//bazel/platforms:defs.bzl", "HOST_ONLY")
load("//bazel/wasm:defs.bzl", "grant_parity_test")

def surface_crate_stage(name, bundle, artifact, sidecars = [], visibility = ["//visibility:public"]):
    """One crate's slice of the asset tree: its bundle, plus renamed sidecars.

    Args:
        name: target name; also the staging directory's name.
        bundle: name of the `rust_wasm_bindgen` target in this package whose
            files land at the root of the tree.
        artifact: the bundle's `brenn_*` basename, which the sidecars take too.
        sidecars: the crate's files that ship flat beside the bundle — its
            documentation. Hand-authored ones (`schema.json`) are renamed here;
            generated ones arrive already named for the artifact.
        visibility: visibility of the staging directory.
    """
    package = native.package_name()

    copy_to_directory(
        name = name,
        srcs = [":" + bundle] + sidecars,
        # `rust_wasm_bindgen` emits a `.empty` marker in its snippets directory;
        # the served asset tree has no use for it.
        exclude_srcs_patterns = ["**/snippets/.empty"],
        # The bundle's files sit one level deeper than the sidecars; the longest
        # matching root path wins, so both land flat.
        replace_prefixes = {
            "schema.json": artifact + ".schema.json",
        },
        root_paths = [
            package + "/" + bundle,
            package,
        ],
        target_compatible_with = HOST_ONLY,
        visibility = visibility,
    )

# ---------------------------------------------------------------------------
# jco
# ---------------------------------------------------------------------------

def _processor_stage_impl(ctx):
    out = ctx.actions.declare_directory(ctx.label.name)
    args = ctx.actions.args()
    args.add(ctx.attr.kind)
    args.add(ctx.file.component)
    args.add(ctx.file.transpiled.path)
    args.add(ctx.file.jco_version)
    args.add(ctx.file.spec)
    args.add(ctx.file._emitter)
    args.add(ctx.executable._dsl_cli)
    args.add(out.path)
    args.add("--stage-lib", ctx.file._stage_lib)
    sidecars = []
    if ctx.file.help:
        args.add("--help", ctx.file.help)
        sidecars.append(ctx.file.help)
    if ctx.file.schema:
        args.add("--schema", ctx.file.schema)
        sidecars.append(ctx.file.schema)
    if ctx.file.stylesheet:
        args.add("--stylesheet", ctx.file.stylesheet)
        sidecars.append(ctx.file.stylesheet)

    ctx.actions.run(
        outputs = [out],
        inputs = [
            ctx.file.component,
            ctx.file.transpiled,
            ctx.file.jco_version,
            ctx.file.spec,
            ctx.file._emitter,
            ctx.file._wit_lib,
        ] + sidecars,
        tools = [
            ctx.file._stage_lib,
            ctx.file._wasm_tools,
            ctx.attr._dsl_cli[DefaultInfo].files_to_run,
        ],
        executable = ctx.file._stage,
        arguments = [args],
        env = {
            "WASM_TOOLS": ctx.file._wasm_tools.path,
            "WIT_LIB": ctx.file._wit_lib.path,
        },
        mnemonic = "SurfaceProcessorStage",
        progress_message = "Staging surface processor assets for %s" % ctx.attr.kind,
    )
    return [DefaultInfo(files = depset([out]))]

_processor_stage = rule(
    implementation = _processor_stage_impl,
    doc = """`processor/<kind>/`: the transpiled tree, the component, the manifest,
    and the kind's stylesheet when it ships one.

    Beside it, at the output's root, the kind's documentation sidecars when they
    are given, named by the kind's sidecar stem.

    The manifest is emitted by the same script the component build runs, so the
    staged manifest and the component's own are comparable byte for byte.

    The kind is the BUILD author's string and the browser asks for the fold of
    the specification's class name. Staging holds the two equal, so a kind
    named one thing and a class another fails here rather than building green
    and refusing at boot with a directory nothing serves.
    """,
    attrs = {
        "component": attr.label(
            allow_single_file = [".wasm"],
            mandatory = True,
            doc = "The component artifact the transpile consumed.",
        ),
        "help": attr.label(
            allow_single_file = [".md"],
            doc = "The kind's help page, staged as `brenn_<kind_underscored>.help.md`.",
        ),
        "jco_version": attr.label(
            allow_single_file = True,
            mandatory = True,
            doc = "A file holding the jco version, recorded in the manifest.",
        ),
        "kind": attr.string(mandatory = True),
        "schema": attr.label(
            allow_single_file = [".json"],
            doc = "The kind's input schema, staged as `brenn_<kind_underscored>.schema.json`.",
        ),
        "spec": attr.label(
            allow_single_file = [".brenn"],
            mandatory = True,
            doc = "The component's authored specification, copied into the tree.",
        ),
        "stylesheet": attr.label(
            allow_single_file = [".css"],
            doc = "The kind's stylesheet, staged in the tree as `<kind>.css`.",
        ),
        "transpiled": attr.label(
            allow_single_file = True,
            mandatory = True,
            doc = "The `js_run_binary` output directory jco wrote.",
        ),
        "_dsl_cli": attr.label(
            cfg = "exec",
            default = Label("//brenn-dsl:dsl_cli"),
            executable = True,
        ),
        "_emitter": attr.label(
            allow_single_file = True,
            default = Label("//surface:emit-processor-manifest.sh"),
        ),
        "_stage": attr.label(
            allow_single_file = True,
            default = Label("//bazel/surface:processor_stage.sh"),
        ),
        "_stage_lib": attr.label(
            allow_single_file = True,
            default = Label("//bazel/release:stage_lib.sh"),
        ),
        "_wasm_tools": attr.label(
            allow_single_file = True,
            cfg = "exec",
            default = Label("//bazel/tools:wasm-tools"),
        ),
        "_wit_lib": attr.label(
            allow_single_file = True,
            default = Label("//bazel/wasm:wit_lib.sh"),
        ),
    },
)

def surface_processor_assets(name, kind, component, spec, help = None, schema = None, stylesheet = None, visibility = ["//visibility:public"]):
    """Transpile one processor component and stage the result for `surface/dist`.

    `--instantiation sync` is load-bearing: it makes the emitted module export
    an `instantiate(getCoreModule, imports)` function instead of instantiating
    at module scope, which is what one compiled module per kind and one
    instantiation per instance requires; and that function returns the
    instance rather than a promise, so the page mints one inside an activation
    entry, a sync call's or a gesture's included, which cannot await.

    Args:
        name: target name; also the staging directory's name.
        kind: the processor kind, which names the transpiled module tree. It
            must be the kebab fold of the specification's component class name,
            which is what the browser asks for; staging refuses anything else.
        component: the `wasm_component` target to transpile.
        spec: the component's authored specification. Its
            hash is the manifest's binding to the configuration that names this
            kind, so a kind whose spec is unauthored has no build.
        help: the kind's help page, or None. Staged at the output's root as
            `brenn_<kind_underscored>.help.md`, where the server reads it; with
            none, the server publishes a stub and warns at boot. brenn's own
            kinds stage theirs through their crate packages and leave this
            unset.
        schema: the kind's input schema, or None; staged beside the help page as
            `brenn_<kind_underscored>.schema.json`.
        stylesheet: one `.css` file, or None. Staged in the kind's tree as
            `<kind>.css` and recorded by name and hash, which makes the record
            version 4; a page that places the kind links it in its head, at
            document level. Unscoped: by convention its selectors root at
            `[data-kind="<kind>"]`, the wrapper the kernel stamps around each
            instance. An empty file is refused.
        visibility: visibility of the staging directory.
    """
    transpiled = name + "_transpile"
    staged_component = transpiled + "_input.wasm"

    # jco runs with the output tree's root as its working directory, so both
    # paths it is given are `bindir_relative` ones. The component is copied into
    # this package first so that they are names this macro can spell: the
    # component target's own output basename is the guest crate's, which is not
    # knowable here.
    copy_file(
        name = transpiled + "_input",
        src = component,
        out = staged_component,
        target_compatible_with = HOST_ONLY,
    )

    js_run_binary(
        name = transpiled,
        srcs = [":" + transpiled + "_input"],
        args = [
            "transpile",
            bindir_relative(staged_component),
            # Sync instantiation: `instantiate` returns the instance rather than
            # a promise, so the page can mint one inside an activation entry —
            # including a sync-call activation inside a gesture's dispatch,
            # which cannot await. Its cost is that the glue's core-module lookup
            # is synchronous too, so the page compiles every core at bring-up
            # from the names the kind's record carries.
            "--instantiation",
            "sync",
            "--name",
            kind,
            "--out-dir",
            bindir_relative(transpiled),
        ],
        out_dirs = [transpiled],
        target_compatible_with = HOST_ONLY,
        tool = Label("//surface:jco"),
    )

    _processor_stage(
        name = name,
        component = component,
        # Not an argument: the version recorded in a manifest is the version of
        # the binary that ran, and a caller who could pass one could pass a
        # version nothing transpiled with.
        help = help,
        jco_version = Label("//surface:jco_version"),
        kind = kind,
        schema = schema,
        spec = spec,
        stylesheet = stylesheet,
        target_compatible_with = HOST_ONLY,
        transpiled = ":" + transpiled,
        visibility = visibility,
    )

    # A surface-hosted kind is packaged here rather than under
    # `COMPONENT_PACKAGES`, so its edge of the grant triangle is declared here
    # too. Paired with the staging rule for the same reason the WASI gate is
    # paired with `wasm_component`: a kind cannot be made surface-hostable
    # without acquiring the gate.
    grant_parity_test(
        name = name + "_grant_parity_test",
        component = component,
        spec = spec,
    )

def shell_kit_stylesheet(name, stylesheet, visibility = ["//visibility:public"]):
    """A page shell's kind sheet with the shell kit's furniture sheet opening it.

    The output, `<name>.css`, is the bytes of `//surface/shell-kit:furniture.css`,
    a newline, then the bytes of `stylesheet`. A shell built on the kit opts into
    the kit's placement of its banner, its toast container and an overlay holder
    by passing this target as `surface_processor_assets`' `stylesheet`; a shell
    that passes its own file, or none, gets none of those rules.

    The kit's rules come first and sit in the `shell` cascade layer, so a rule of
    the shell's own that sets the same property at equal or higher specificity
    wins. The furniture is concatenated at build rather than linked, so it is
    the sheet of the same brenn the shell's kit code was built against.

    Args:
        name: target name; the output is `<name>.css`.
        stylesheet: the shell's own sheet, one `.css` file.
        visibility: visibility of the output.
    """
    native.genrule(
        name = name,
        srcs = [
            Label("//surface/shell-kit:furniture.css"),
            stylesheet,
        ],
        outs = [name + ".css"],
        cmd = "cat $(location {kit}) > $@ && echo >> $@ && cat $(location {own}) >> $@".format(
            kit = Label("//surface/shell-kit:furniture.css"),
            own = stylesheet,
        ),
        visibility = visibility,
    )

# ---------------------------------------------------------------------------
# Skins
# ---------------------------------------------------------------------------

def _skin_stage_impl(ctx):
    out = ctx.actions.declare_directory(ctx.label.name)
    sheet = ctx.file.stylesheet
    args = ctx.actions.args()
    args.add(ctx.attr.skin)
    args.add(sheet)
    args.add(sheet.short_path)
    args.add(ctx.file._core_tokens)
    args.add(out.path)
    args.add("--stage-lib", ctx.file._stage_lib)
    for asset in ctx.files.assets:
        args.add("--asset")
        args.add(asset.short_path)
        args.add(asset)

    ctx.actions.run(
        outputs = [out],
        inputs = [sheet, ctx.file._core_tokens] + ctx.files.assets,
        tools = [ctx.file._stage_lib],
        executable = ctx.file._stage,
        arguments = [args],
        mnemonic = "SurfaceSkinStage",
        progress_message = "Staging surface skin %s" % ctx.attr.skin,
    )
    return [DefaultInfo(files = depset([out]))]

_skin_stage = rule(
    implementation = _skin_stage_impl,
    doc = """`skin/<name>/`: the entry sheet, the authored sheet, its assets and
    the record. The checks and the layout are `skin_stage.sh`'s.""",
    attrs = {
        "assets": attr.label_list(
            allow_files = True,
            doc = "Files the sheet names by relative URL, and any file that travels with them unnamed, such as a font's licence text.",
        ),
        "skin": attr.string(mandatory = True),
        "stylesheet": attr.label(
            allow_single_file = [".css"],
            mandatory = True,
            doc = "The authored sheet.",
        ),
        "_core_tokens": attr.label(
            allow_single_file = True,
            default = Label("//surface/skins:core-tokens.txt"),
        ),
        "_stage": attr.label(
            allow_single_file = True,
            default = Label("//bazel/surface:skin_stage.sh"),
        ),
        "_stage_lib": attr.label(
            allow_single_file = True,
            default = Label("//bazel/release:stage_lib.sh"),
        ),
    },
)

def surface_skin(name, skin, stylesheet, assets = [], visibility = None):
    """Stage one skin package, `skin/<skin>/`, for a surface tree.

    A skin is one stylesheet plus the files it names by relative URL, under a
    name a deployment's `surface` block selects with `skin = "<name>"`. The
    page links the entry sheet the stage writes, which imports the authored
    sheet into the `skin` cascade layer: a kind's or shell's sheet, unlayered,
    outranks every rule in it that is not `!important`.

    The output is one directory, handed to `component_bundle(surface_skins =
    …)` or merged into a surface tree.

    Args:
        name: target name; also the staging directory's name.
        skin: the skin's name, in the kind grammar. Skin names are one
            namespace across every mount.
        stylesheet: one `.css` file, staged unmodified as `<skin>.src.css`. It
            declares every token in `//surface/skins:core-tokens.txt`, carries
            no `@import`, and names by `url()` only files in `assets`.
        assets: the files the sheet names, and any file that travels with
            them unnamed, such as a font's licence text, each staged at its
            path relative to the directory holding `stylesheet`; one outside
            it is refused.
        visibility: visibility of the staging directory.
    """
    _skin_stage(
        name = name,
        assets = assets,
        skin = skin,
        stylesheet = stylesheet,
        target_compatible_with = HOST_ONLY,
        visibility = visibility,
    )

# ---------------------------------------------------------------------------
# The tree
# ---------------------------------------------------------------------------

def _stage_directory(target):
    """The single directory a staging target produces."""
    files = target[DefaultInfo].files.to_list()
    if len(files) != 1 or not files[0].is_directory:
        fail("%s must produce exactly one directory, got %s" % (target.label, files))
    return files[0]

def _surface_dist_impl(ctx):
    stages = [_stage_directory(t) for t in ctx.attr.stages]
    out = ctx.actions.declare_directory(ctx.attr.dirname)

    args = ctx.actions.args()
    args.add(out.path)

    # Without this each stage would arrive as its expanded file list, and the
    # merge would be handed files where it expects directories.
    args.add_all(stages, expand_directories = False)

    ctx.actions.run(
        outputs = [out],
        inputs = stages,
        executable = ctx.file._merge,
        arguments = [args],
        mnemonic = "SurfaceDist",
        progress_message = "Assembling %s" % out.short_path,
    )
    return [DefaultInfo(
        files = depset([out]),
        runfiles = ctx.runfiles(files = [out]),
    )]

surface_dist = rule(
    implementation = _surface_dist_impl,
    doc = """Merge the staged trees into the served asset directory.

    Declared in `//surface` under the name `dist`, so a test that reads the tree
    finds it at the same workspace-relative path the build writes and the
    server config names.
    """,
    attrs = {
        "dirname": attr.string(
            mandatory = True,
            doc = "Name of the output directory, relative to this package.",
        ),
        "stages": attr.label_list(
            mandatory = True,
            doc = "Staging targets, each producing exactly one directory.",
        ),
        "_merge": attr.label(
            allow_single_file = True,
            default = Label("//bazel/surface:merge_stages.sh"),
        ),
    },
)
