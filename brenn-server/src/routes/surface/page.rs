//! Surface HTML page handler: `GET /surface/{slug}`.
//!
//! Serves the backend-rendered page a browser tab loads to run a surface: the
//! three metas the kernel reads (`surface-slug`, `brenn-build-id`,
//! `surface-config-channel`), the component module manifest the TS bootstrap
//! consumes, the kernel stylesheet, the stylesheet of every kind on the page
//! that ships one, the skin's stylesheet, the kernel DOM root, and the
//! bootstrap script. Pre-render checks (unknown slug → 404,
//! denied user → 403) mirror the WS handler so the same fail2ban signal flows
//! from both surface entry points.

use axum::Extension;
use axum::extract::{Path, State};
use axum::response::Response;
use brenn_db::auth::session::Session;
use brenn_surface_contract::{KERNEL_ARTIFACT, SURFACE_ROOT_ID, processor_module_path};
use serde::Serialize;

use super::{SurfaceDenial, authorize_surface};
use crate::client_ip::ClientIp;
use crate::router::RelaxedWasmCsp;
use crate::routes::app::page_html;
use crate::routes::html_escape;
use crate::state::AppState;

/// The component-module manifest embedded in the page as JSON.
///
/// Produced by the backend, consumed only by the TS bootstrap; never a WS frame
/// and never touched by ts-rs. Three fields: `kernel` is the fixed kernel
/// artifact URL, `components` maps each configured instance to its kind's
/// transpiled module URL and the core modules that module instantiates over,
/// and `withheld` names each configured instance this host is not serving. All
/// URLs carry `?v=` set to the serving build id.
#[derive(Serialize)]
struct SurfaceManifest {
    kernel: String,
    components: Vec<ManifestComponent>,
    withheld: Vec<WithheldInstance>,
}

/// One configured instance whose kind this host withholds: no module URL, no
/// cores, nothing to bring up.
///
/// It is named rather than omitted because the page owes the kernel a verdict
/// for every declared instance — an instance the manifest simply left out would
/// sit `pending` forever with no row, no report and nothing to read.
#[derive(Serialize)]
struct WithheldInstance {
    instance: String,
    kind: String,
    /// The record-version sentence, as the scan wrote it: what the page shows
    /// and what the kernel's failure row carries.
    reason: String,
}

#[derive(Serialize)]
struct ManifestComponent {
    instance: String,
    kind: String,
    module: String,
    /// The kind's core wasm modules, as build-stamped URLs.
    ///
    /// Named by the backend rather than discovered by the glue: the transpiled
    /// module instantiates synchronously, so its core-module lookup cannot
    /// fetch, and the page has to have compiled every core before the first
    /// activation.
    cores: Vec<String>,
    /// The component contract the kind's artifact is built against, as its
    /// displayed name (`brenn:processor@0.1.0` or `brenn:processor@0.2.0`). The
    /// page builds the instance's imports and activation entry in that
    /// contract's shape and registers the instance under it.
    contract: String,
}

/// The transpiled module URL for one declared instance.
///
/// It carries no per-instance query, and must not: the jco `--instantiation`
/// module instantiates nothing at evaluation, so one evaluation per kind is
/// correct and the per-activation instance comes from calling its `instantiate`
/// inside the entry. Forcing extra evaluations would only duplicate glue.
fn module_url(entry: &brenn_lib::messaging::config::ResolvedComponent, build_id: &str) -> String {
    format!(
        "/surface-static/{}?v={build_id}",
        processor_module_path(&entry.kind)
    )
}

/// The core-module URLs for one kind, minted exactly as `module_url` mints the
/// glue's: same directory, same build stamp.
///
/// # Panics
///
/// If no installed root offers the kind. Boot validation refuses a
/// configuration naming a kind no root offers, and a kind an installed root
/// offers but this host withholds never reaches here, so a miss is a broken
/// boot invariant and not an operator mistake.
fn core_urls(
    kind: &str,
    roots: &brenn_surface_server::SurfaceRoots,
    build_id: &str,
) -> Vec<String> {
    let cores = roots.kind_cores(kind).unwrap_or_else(|| {
        panic!(
            "surface component kind {kind:?} is configured but no installed surface root offers \
             it — boot validation guarantees a root for every configured kind"
        )
    });
    cores
        .iter()
        .map(|core| {
            format!(
                "/surface-static/{}?v={build_id}",
                brenn_surface_contract::processor_asset_path(kind, core)
            )
        })
        .collect()
}

/// The `<link>` elements for the stylesheets of the kinds on one surface.
///
/// One link per distinct served kind that has a linked sheet: the kind of the
/// chrome instance first, then the others in order of first appearance. A
/// withheld kind has no root and therefore no sheet. The `?v=` is the sheet's
/// own hash rather than the build id: a bundle is released on its own schedule,
/// and `ServeDir` revalidates by `Last-Modified` alone, so an install that
/// preserves mtimes would otherwise answer a changed sheet with a 304. Kinds
/// are boot-validated to `^[a-z0-9][a-z0-9-]*$`, so the `href` needs no
/// escaping. The hash is 64 lowercase hex digits: the asset pass re-hashes the
/// sheet of every kind a configured surface places and requires the recorded
/// value to equal that digest exactly, so a kind reaching this function cannot
/// carry another shape.
fn kind_stylesheet_links(
    components: &[brenn_lib::messaging::config::ResolvedComponent],
    roots: &brenn_surface_server::SurfaceRoots,
) -> String {
    let chrome = components.iter().filter(|entry| entry.chrome);
    let placed = components.iter().filter(|entry| !entry.chrome);
    let mut linked: Vec<&str> = Vec::new();
    let mut links = String::new();
    for entry in chrome.chain(placed) {
        if linked.contains(&entry.kind.as_str()) {
            continue;
        }
        let Some(sheet) = roots.kind_stylesheet(&entry.kind) else {
            continue;
        };
        linked.push(&entry.kind);
        let stamp = &sheet.sha256[..16];
        links.push_str(&format!(
            "\n    <link rel=\"stylesheet\" href=\"/surface-static/{}?v={stamp}\">",
            brenn_surface_contract::processor_asset_path(&entry.kind, &sheet.file)
        ));
    }
    links
}

/// The worn skin's `<link>`, with its leading newline and indent, or nothing for
/// a withheld skin. The `?v=` is the skin's own digest: the tree installing it
/// is released on its own schedule.
///
/// # Panics
///
/// On a skin neither served nor withheld, which the asset pass refuses.
fn skin_stylesheet_link(
    slug: &str,
    skin: &str,
    roots: &brenn_surface_server::SurfaceRoots,
) -> String {
    if let Some(held) = roots.skin(skin) {
        return format!(
            "\n    <link rel=\"stylesheet\" href=\"/surface-static/{}?v={}\">",
            brenn_surface_contract::skin_asset_path(skin, &held.stylesheet),
            &held.content_sha256[..16],
        );
    }
    assert!(
        roots.withheld_skin(skin).is_some(),
        "surface {slug}: configured skin {skin:?} is neither served nor withheld by any \
         installed surface tree — the asset pass guarantees one or the other"
    );
    String::new()
}

/// GET /surface/{slug} — the surface page a browser tab loads.
///
/// Auth middleware has already validated the session and injected `Session` /
/// `ClientIp`. Checks run access-first: an unknown slug 404s (probe signal), a
/// denied user 403s, both as security events feeding fail2ban exactly like the
/// WS handler.
pub async fn surface_page(
    Path(slug): Path<String>,
    Extension(session): Extension<Session>,
    Extension(ClientIp(ip)): Extension<ClientIp>,
    State(state): State<AppState>,
) -> Result<Response, SurfaceDenial> {
    // 1-2. Surface must exist and the user must pass its access check.
    let runtime = authorize_surface(&state, &slug, &session.user.username, ip, false)?;

    // 3. Render. The body is process-constant per slug (BUILD_ID and bindings
    //    are fixed at boot), so this rebuild is redundant work on a cold path.
    //    Component kinds are boot-validated to `^[a-z0-9][a-z0-9-]*$`
    //    (no `<`), and `<` is additionally escaped to `<` below so the
    //    JSON-encoded manifest cannot break out of its `<script>` container
    //    regardless of future field additions; the metas are HTML-escaped.
    let build_id = state.build_id;
    let roots = state.surface_roots();
    let mut manifest_components: Vec<ManifestComponent> = Vec::new();
    let mut withheld: Vec<WithheldInstance> = Vec::new();
    for entry in &runtime.resolved.components {
        if let Some(held) = roots.withheld_kind(&entry.kind) {
            withheld.push(WithheldInstance {
                instance: entry.instance.clone(),
                kind: entry.kind.clone(),
                reason: held.reason.clone(),
            });
            continue;
        }
        manifest_components.push(ManifestComponent {
            instance: entry.instance.clone(),
            kind: entry.kind.clone(),
            module: module_url(entry, build_id),
            cores: core_urls(&entry.kind, &roots, build_id),
            contract: roots
                .kind_contract(&entry.kind)
                .expect("a served kind has a root, and every root carries its contract")
                .to_string(),
        });
    }
    let manifest = SurfaceManifest {
        kernel: format!("/surface-static/{KERNEL_ARTIFACT}?v={build_id}"),
        components: manifest_components,
        withheld,
    };
    // `serde_json` escapes `"`/`\` but not `<`; escaping `<` to its JSON unicode
    // escape keeps the value identical while preventing a `</script>` breakout.
    let manifest_json = serde_json::to_string(&manifest)
        .expect("surface manifest serializes to JSON")
        .replace('<', "\\u003c");

    // Stylesheets, linked base first, then the sheets of the kinds on the page
    // (shell first), then the skin's entry sheet last. Precedence between the
    // groups is the cascade layers', not the order: the base sheet declares
    // `base, shell, skin` and puts its own rules in `base`, a shell's sheet may
    // put the structure a skin dresses in `shell` (brenn's `Chrome` puts all of
    // its layout there), the entry sheet imports the skin into `skin`, and every
    // unlayered rule — a placed kind's sheet, a shell rule left out of `shell` —
    // outranks all three. `data-skin` is stamped twice from
    // one value: on `<body>` (the token scope — skin custom properties are
    // produced here so they cascade down to `body`'s own `var(--surface-bg, …)`
    // chrome fill and to every component) and on `#surface-root` (the dressing
    // scope — the skin's structural selectors). `<body>` also carries
    // `data-theme="dark"`, the initial value of the runtime theme axis a
    // theme-driving component may later rewrite. A withheld skin gets no link:
    // the page renders on its other sheets' fallbacks, and its alert says why.
    // The asset pass refused any skin neither served nor withheld, so a miss
    // here is a broken boot invariant.
    let skin = &runtime.resolved.skin;
    let skin_link = skin_stylesheet_link(&slug, skin, &roots);
    let skin_escaped = html_escape(skin);

    let slug_escaped = html_escape(&slug);
    let build_id_escaped = html_escape(build_id);
    // Underivable client-side: the address hangs off the operator's channel prefix.
    let config_channel_escaped = html_escape(&runtime.description.config_channel);

    let kind_links = kind_stylesheet_links(&runtime.resolved.components, &roots);

    let mut response = page_html(format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
    <meta name="surface-slug" content="{slug_escaped}">
    <meta name="brenn-build-id" content="{build_id_escaped}">
    <meta name="surface-config-channel" content="{config_channel_escaped}">
    <title>Brenn — {slug_escaped}</title>
    <script type="application/json" id="brenn-surface-manifest">{manifest_json}</script>
    <link rel="stylesheet" href="/static/surface.css?v={build_id}">{kind_links}{skin_link}
</head>
<body data-skin="{skin_escaped}" data-theme="dark">
    <div id="{SURFACE_ROOT_ID}" data-skin="{skin_escaped}"></div>
    <script type="module" src="/static/surface.js?v={build_id}"></script>
</body>
</html>"#
    ));
    // Opt this document into the wasm-relaxed CSP; the kernel and component
    // modules are wasm and cannot compile under the strict `script-src 'self'`.
    response.extensions_mut().insert(RelaxedWasmCsp);
    Ok(response)
}

#[cfg(test)]
mod tests {

    use crate::test_support::TEST_BUILD_ID;
    use axum::body::Body;
    use axum::extract::connect_info::MockConnectInfo;
    use axum::http::{Request, StatusCode};
    use brenn_lib::messaging::config::ResolvedSurface;
    use brenn_surface_contract::SURFACE_ROOT_ID;
    use std::net::SocketAddr;
    use tower::ServiceExt;

    use crate::router::build_router;
    use crate::test_support::http::{body_string, setup_authenticated_user};
    use crate::test_support::state::{test_state, test_state_with_capturing_alerter};
    use brenn_surface_server::fixtures_config::SurfaceFixture;
    use brenn_surface_server::test_fixtures::{TEST_MAX_BODY_BYTES, install_surface_runtimes};

    /// A `deskbar` surface with an `echo-stub` component, the given access list
    /// (empty ⇒ any authenticated user).
    fn deskbar(allowed_users: Vec<String>) -> ResolvedSurface {
        SurfaceFixture::new("deskbar", "echo-stub")
            .subscribe("ephemeral:dev-stub", "echo-stub", "messages")
            .allowed_users(allowed_users)
            .build()
    }

    /// Build a router with the given surface installed and a seeded, logged-in
    /// user. Returns `(router, db, session_token)`.
    async fn surface_router(resolved: ResolvedSurface) -> (axum::Router, brenn_db::Db, String) {
        let (router, db, token, _state) = surface_router_with_state(resolved).await;
        (router, db, token)
    }

    /// As [`surface_router`], plus the state handle, so the caller can mutate
    /// the surface table against a live router.
    async fn surface_router_with_state(
        resolved: ResolvedSurface,
    ) -> (axum::Router, brenn_db::Db, String, crate::state::AppState) {
        let db = crate::test_support::init_db_memory();
        let state = test_state(&db);
        let (router, token) = router_over(&db, state.clone(), resolved).await;
        (router, db, token, state)
    }

    /// Install the surface on the given state and stand a router and a logged-in
    /// user over it. Split out so a case can bring its own state — a capturing
    /// alerter, say — and still get the fixture's wiring.
    async fn router_over(
        db: &brenn_db::Db,
        state: crate::state::AppState,
        resolved: ResolvedSurface,
    ) -> (axum::Router, String) {
        install_kind_roots(&state, &resolved);
        state.surfaces.set_runtimes(install_surface_runtimes(
            vec![resolved],
            // The page renders from the resolved bindings alone, but the surface
            // carries them, and boot gives every wire-binding surface a
            // messenger.
            Some(brenn_messaging::testutils::empty_directory_messenger(
                "test",
            )),
            TEST_MAX_BODY_BYTES,
            None,
            brenn_surface_server::fixtures_config::description_params(),
        ));
        let router = build_router(state, None, 0, 2576)
            .layer(MockConnectInfo(SocketAddr::from(([127, 0, 0, 1], 9999))));
        let (token, _) = setup_authenticated_user(db).await;
        (router, token)
    }

    /// Install a surface root for every kind the fixture declares. A kind with
    /// no root violates a boot invariant the page panics on.
    fn install_kind_roots(state: &crate::state::AppState, resolved: &ResolvedSurface) {
        let kinds = resolved.components.iter().map(|comp| {
            (
                comp.kind.clone(),
                brenn_surface_server::KindRoot::for_test_with_cores(
                    std::path::PathBuf::from("/surface"),
                    &[&format!("{}.core.wasm", comp.kind)],
                ),
            )
        });
        state.set_surface_roots(std::sync::Arc::new(brenn_surface_server::SurfaceRoots {
            withheld: Default::default(),
            skins: brenn_surface_server::SkinRoot::brenn_skins_for_test("/surface"),
            withheld_skins: Default::default(),
            kernel: Some(brenn_surface_server::KernelRoot::for_test("/surface")),
            kinds: kinds.collect(),
        }));
    }

    /// The `href` the page links for one of the skins [`install_kind_roots`]
    /// installs.
    fn skin_href(name: &str) -> String {
        let held = brenn_surface_server::SkinRoot::for_test("/surface", name);
        format!(
            "/surface-static/skin/{name}/{name}.css?v={}",
            &held.content_sha256[..16]
        )
    }

    /// One authenticated GET of a surface page.
    async fn get_surface(
        router: &axum::Router,
        slug: &str,
        token: &str,
    ) -> axum::response::Response {
        router
            .clone()
            .oneshot(
                Request::get(format!("/surface/{slug}"))
                    .header("cookie", format!("brenn_session={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    /// The retire→start window of a reload's surface swap. A page arriving in
    /// it is a legitimate page, so it is told to come back rather than told the
    /// surface does not exist — and no security event is emitted, which is what
    /// keeps first-party traffic out of fail2ban. The retired slug afterwards is
    /// the contrast: that one *is* an unrecognized URL and does raise the event,
    /// so the empty capture above is the mid-swap arm and not a rig that never
    /// alerts.
    #[tokio::test]
    async fn a_surface_mid_swap_answers_503_with_a_retry_hint_and_no_security_event() {
        let db = crate::test_support::init_db_memory();
        let (state, alerts, _handle) = test_state_with_capturing_alerter(&db);
        let flusher = state.alert_dispatcher.clone();
        let (router, token) = router_over(&db, state.clone(), deskbar(vec![])).await;
        assert_eq!(
            get_surface(&router, "deskbar", &token).await.status(),
            StatusCode::OK
        );

        state.surfaces.begin_reconfigure("deskbar");
        let response = get_surface(&router, "deskbar", &token).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get("retry-after").unwrap(),
            crate::routes::surface::RECONFIGURING_RETRY_AFTER_SECS
                .to_string()
                .as_str(),
            "the page is told how long the window is expected to be"
        );
        assert_eq!(
            response.headers().get("content-type").unwrap(),
            "text/html; charset=utf-8",
            "a navigation is answered with a document, not an empty body"
        );
        assert_eq!(
            response.headers().get("cache-control").unwrap(),
            "no-store",
            "the swap-window document is built by the shared page builder, so it inherits the \
             cache policy every other page this server emits has"
        );
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(
            body.contains(&format!(
                "<meta http-equiv=\"refresh\" content=\"{}\">",
                crate::routes::surface::RECONFIGURING_RETRY_AFTER_SECS
            )),
            "the browser acts on the refresh, not on Retry-After: {body}"
        );
        assert!(
            !body.contains("<script"),
            "the swap-window document is inert markup: {body}"
        );
        flusher.flush().await;
        assert!(
            alerts.lock().unwrap().is_empty(),
            "a page reloading through a config change is not a probe: {:?}",
            alerts.lock().unwrap(),
        );

        state.surfaces.retire("deskbar");
        assert_eq!(
            get_surface(&router, "deskbar", &token).await.status(),
            StatusCode::NOT_FOUND
        );
        flusher.flush().await;
        assert!(
            !alerts.lock().unwrap().is_empty(),
            "a request for a slug that does not exist is the probe signal",
        );
    }

    #[tokio::test]
    async fn a_swapped_surface_serves_again_and_a_retired_one_404s() {
        let (router, _db, token, state) = surface_router_with_state(deskbar(vec![])).await;
        let runtime = match state.surfaces.lookup("deskbar") {
            crate::state::SurfaceLookup::Ready(runtime) => runtime,
            _ => panic!("the fixture installed the surface"),
        };

        state.surfaces.begin_reconfigure("deskbar");
        state.surfaces.install("deskbar".to_string(), runtime);
        assert_eq!(
            get_surface(&router, "deskbar", &token).await.status(),
            StatusCode::OK,
            "installing the replacement clears the mid-swap mark"
        );

        state.surfaces.retire("deskbar");
        assert_eq!(
            get_surface(&router, "deskbar", &token).await.status(),
            StatusCode::NOT_FOUND,
            "a retired slug no longer exists, and saying so is the truth"
        );
    }

    #[tokio::test]
    async fn unknown_slug_404s() {
        let (router, _db, token) = surface_router(deskbar(vec![])).await;
        let response = router
            .oneshot(
                Request::get("/surface/nope")
                    .header("cookie", format!("brenn_session={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn denied_user_403s() {
        // `setup_authenticated_user` seeds `testuser`; restrict to someone else.
        let (router, _db, token) = surface_router(deskbar(vec!["someone-else".to_string()])).await;
        let response = router
            .oneshot(
                Request::get("/surface/deskbar")
                    .header("cookie", format!("brenn_session={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn allowed_user_gets_page_with_metas_and_manifest() {
        let (router, _db, token) = surface_router(deskbar(vec![])).await;
        let response = router
            .oneshot(
                Request::get("/surface/deskbar")
                    .header("cookie", format!("brenn_session={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        // `no-store` per the shared page_html contract.
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .unwrap()
                .to_str()
                .unwrap(),
            "no-store"
        );

        let body = body_string(response.into_body()).await;

        assert!(
            body.contains(r#"<meta name="surface-slug" content="deskbar">"#),
            "missing surface-slug meta: {body}"
        );
        assert!(
            body.contains(&format!(
                r#"<meta name="brenn-build-id" content="{TEST_BUILD_ID}">"#
            )),
            "missing brenn-build-id meta: {body}"
        );
        assert!(
            body.contains(
                r#"<meta name="surface-config-channel" content="ephemeral:surface.surface.deskbar.bindings">"#
            ),
            "missing surface-config-channel meta: {body}"
        );
        // Manifest: kernel + the echo-stub transpiled tree, build-ID-stamped.
        assert!(
            body.contains(&format!(
                r#""kernel":"/surface-static/brenn_surface_kernel.js?v={TEST_BUILD_ID}""#
            )),
            "missing manifest kernel URL: {body}"
        );
        assert!(
            body.contains(&format!(
                r#""module":"/surface-static/processor/echo-stub/echo-stub.js?v={TEST_BUILD_ID}""#
            )),
            "missing manifest echo-stub module URL: {body}"
        );
        assert!(
            body.contains(&format!(
                r#""cores":["/surface-static/processor/echo-stub/echo-stub.core.wasm?v={TEST_BUILD_ID}"]"#
            )),
            "missing manifest echo-stub core URLs: {body}"
        );
        assert!(
            body.contains(r#""instance":"echo-stub""#),
            "missing manifest component instance: {body}"
        );
        assert!(
            body.contains(r#""contract":"brenn:processor@0.1.0""#),
            "missing manifest component contract: {body}"
        );
        assert!(
            body.contains(r#""kind":"echo-stub""#),
            "missing manifest component kind: {body}"
        );
        // Stylesheet + bootstrap, build-ID-stamped.
        assert!(
            body.contains(&format!(r#"href="/static/surface.css?v={TEST_BUILD_ID}""#)),
            "missing surface.css link: {body}"
        );
        // Skin stylesheet (default bench) + data-skin on the root.
        assert!(
            body.contains(&format!(r#"href="{}""#, skin_href("bench"))),
            "missing bench skin link: {body}"
        );
        assert!(
            body.contains(&format!(r#"src="/static/surface.js?v={TEST_BUILD_ID}""#)),
            "missing surface.js bootstrap: {body}"
        );
        assert!(
            body.contains(&format!(
                r#"<div id="{SURFACE_ROOT_ID}" data-skin="bench"></div>"#
            )),
            "missing surface-root div with data-skin: {body}"
        );
        // `<body>` carries the token-scope skin stamp plus the initial theme axis.
        assert!(
            body.contains(r#"<body data-skin="bench" data-theme="dark">"#),
            "missing body data-skin/data-theme stamps: {body}"
        );
    }

    /// A kind on the byte-carrying contract is named so in the manifest, which
    /// is what selects its import table and entry on the page.
    #[tokio::test]
    async fn the_manifest_names_a_byte_contract_kinds_contract() {
        let (router, _db, token, state) = surface_router_with_state(deskbar(vec![])).await;
        state.set_surface_roots(std::sync::Arc::new(brenn_surface_server::SurfaceRoots {
            withheld: Default::default(),
            skins: brenn_surface_server::SkinRoot::brenn_skins_for_test("/surface"),
            withheld_skins: Default::default(),
            kernel: Some(brenn_surface_server::KernelRoot::for_test("/surface")),
            kinds: [(
                "echo-stub".to_string(),
                brenn_surface_server::KindRoot::for_test_with_contract(
                    "/surface",
                    brenn_envelope::grants::ProcessorContract::V0_2,
                ),
            )]
            .into_iter()
            .collect(),
        }));
        let body = body_string(get_surface(&router, "deskbar", &token).await.into_body()).await;
        assert!(
            body.contains(r#""contract":"brenn:processor@0.2.0""#),
            "missing the 0.2.0 contract: {body}"
        );
    }

    /// A surface configured with the `foundry` skin links the foundry stylesheet
    /// and stamps `data-skin="foundry"` — proving the skin selection reaches the
    /// page.
    #[tokio::test]
    async fn foundry_skin_page_links_foundry_stylesheet() {
        let resolved = SurfaceFixture::new("barpixel", "echo-stub")
            .skin("foundry")
            .subscribe("ephemeral:dev-stub", "echo-stub", "messages")
            .build();
        let (router, _db, token) = surface_router(resolved).await;
        let response = router
            .oneshot(
                Request::get("/surface/barpixel")
                    .header("cookie", format!("brenn_session={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_string(response.into_body()).await;
        assert!(
            body.contains(&format!(r#"href="{}""#, skin_href("foundry"))),
            "missing foundry skin link: {body}"
        );
        assert!(
            !body.contains("skin/bench/"),
            "foundry page must not link the bench skin: {body}"
        );
        assert!(
            body.contains(&format!(
                r#"<div id="{SURFACE_ROOT_ID}" data-skin="foundry"></div>"#
            )),
            "missing data-skin=foundry on root: {body}"
        );
        assert!(
            body.contains(r#"<body data-skin="foundry" data-theme="dark">"#),
            "missing body data-skin=foundry stamp: {body}"
        );
    }

    /// Two instances of two kinds each name their own kind's transpiled tree
    /// entry module, and neither carries an `instance=` query.
    ///
    /// The absence is the load-bearing half: the jco `--instantiation` module
    /// instantiates nothing at evaluation, so per-instance isolation comes from
    /// calling its `instantiate` once per instance. An `instance=` query here
    /// would buy nothing and duplicate the glue.
    #[tokio::test]
    async fn every_instance_gets_its_kinds_tree_url_without_an_instance_query() {
        let resolved = SurfaceFixture::new("deskbar", "echo-stub")
            .processor("counter-a", "counter", Default::default())
            .subscribe("ephemeral:dev-stub", "echo-stub", "messages")
            .build();
        let (router, _db, token) = surface_router(resolved).await;
        let response = router
            .oneshot(
                Request::get("/surface/deskbar")
                    .header("cookie", format!("brenn_session={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_string(response.into_body()).await;

        assert!(
            body.contains(&format!(
                r#""module":"/surface-static/processor/counter/counter.js?v={TEST_BUILD_ID}""#
            )),
            "missing counter module URL: {body}"
        );
        assert!(
            body.contains(&format!(
                r#""module":"/surface-static/processor/echo-stub/echo-stub.js?v={TEST_BUILD_ID}""#
            )),
            "missing echo-stub module URL: {body}"
        );
        assert!(!body.contains("instance=echo-stub"), "{body}");
    }

    /// A configured instance whose kind this host withholds is named, with the
    /// reason, and carries no module URL — the page owes the kernel a verdict for
    /// every declared instance, and an omitted one would sit `pending` forever.
    #[tokio::test]
    async fn a_configured_instance_of_a_withheld_kind_is_named_not_served() {
        let resolved = SurfaceFixture::new("deskbar", "echo-stub")
            .processor("fleet-1", "fleet", Default::default())
            .build();
        let db = crate::test_support::init_db_memory();
        let state = test_state(&db);
        let (router, token) = router_over(&db, state.clone(), resolved.clone()).await;
        // `router_over` installed a root for every kind; withhold one of them,
        // which is what the scan does for a bundle mid-upgrade.
        let mut roots = (*state.surface_roots()).clone();
        roots.kinds.remove("fleet");
        roots.withheld.insert(
            "fleet".to_string(),
            brenn_surface_server::Withheld {
                mount: "fleet-bundle".to_string(),
                root: std::path::PathBuf::from("/mnt/fleet/surface"),
                record_v: 2,
                reason: "manifest declares v = 2, but this server reads v = 3".to_string(),
            },
        );
        state.set_surface_roots(std::sync::Arc::new(roots));

        let response = get_surface(&router, "deskbar", &token).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_string(response.into_body()).await;

        assert!(
            body.contains(r#""withheld":[{"instance":"fleet-1","kind":"fleet","reason":"#),
            "the withheld instance is named with its reason: {body}"
        );
        assert!(
            body.contains("manifest declares v = 2"),
            "the page carries the scan's own sentence: {body}"
        );
        assert!(
            !body.contains("processor/fleet/fleet.js"),
            "a withheld kind has no module URL to load: {body}"
        );
        assert!(
            body.contains(&format!(
                r#""module":"/surface-static/processor/echo-stub/echo-stub.js?v={TEST_BUILD_ID}""#
            )),
            "its siblings are served as usual: {body}"
        );
    }

    /// A sheet hash whose first sixteen digits are `prefix` repeated.
    fn sheet_hash(prefix: char) -> String {
        std::iter::repeat_n(prefix, 16)
            .chain(std::iter::repeat_n('0', 48))
            .collect()
    }

    /// Give each named kind's installed root a linked stylesheet `<kind>.css`
    /// with the given hash.
    fn link_sheets(state: &crate::state::AppState, sheets: &[(&str, &str)]) {
        let mut roots = (*state.surface_roots()).clone();
        for (kind, sha256) in sheets {
            roots
                .kinds
                .get_mut(*kind)
                .expect("the fixture installed a root for every kind it declares")
                .stylesheet = Some(brenn_surface_server::KindStylesheet {
                file: format!("{kind}.css"),
                sha256: (*sha256).to_string(),
            });
        }
        state.set_surface_roots(std::sync::Arc::new(roots));
    }

    /// The byte offset of `needle` in `body`, failing the test where it is
    /// absent.
    fn offset_of(body: &str, needle: &str) -> usize {
        body.find(needle)
            .unwrap_or_else(|| panic!("missing {needle:?}: {body}"))
    }

    /// A kind that ships a sheet is linked once however many instances of it the
    /// page places, after the base sheet and before the skin, stamped with its
    /// own hash rather than the build id; a kind without a sheet is not linked.
    #[tokio::test]
    async fn a_sheeted_kind_is_linked_once_between_the_base_sheet_and_the_skin() {
        let resolved = SurfaceFixture::new("deskbar", "echo-stub")
            .processor("echo-again", "echo-stub", Default::default())
            .processor("counter-a", "counter", Default::default())
            .build();
        let (router, _db, token, state) = surface_router_with_state(resolved).await;
        link_sheets(&state, &[("echo-stub", &sheet_hash('a'))]);

        let body = body_string(get_surface(&router, "deskbar", &token).await.into_body()).await;

        let link = r#"<link rel="stylesheet" href="/surface-static/processor/echo-stub/echo-stub.css?v=aaaaaaaaaaaaaaaa">"#;
        assert_eq!(
            body.matches("echo-stub.css").count(),
            1,
            "two instances of one kind give one link: {body}"
        );
        let base = offset_of(&body, &format!("/static/surface.css?v={TEST_BUILD_ID}"));
        let kind = offset_of(&body, link);
        let skin = offset_of(&body, &skin_href("bench"));
        assert!(
            base < kind && kind < skin,
            "the kind's sheet sits between the base sheet and the skin: {body}"
        );
        assert_eq!(
            body.rfind(r#"<link rel="stylesheet""#),
            body[..skin].rfind(r#"<link rel="stylesheet""#),
            "the skin's entry sheet is the last stylesheet linked: {body}"
        );
        assert!(
            !body.contains("counter.css"),
            "a kind without a sheet is not linked: {body}"
        );
    }

    /// The chrome instance's kind is linked ahead of every placed kind, wherever
    /// the chrome instance stands in the component list; the placed kinds follow
    /// in order of first appearance.
    #[tokio::test]
    async fn the_chrome_kinds_sheet_precedes_the_placed_kinds_sheets() {
        let mut resolved = SurfaceFixture::new("deskbar", "shell")
            .processor("zeta-1", "zeta", Default::default())
            .processor("alpha-1", "alpha", Default::default())
            .build();
        // Stand the chrome instance last, so the order is the chrome rule's and
        // not the list's.
        resolved.components.rotate_left(1);
        assert!(resolved.components.last().unwrap().chrome);
        let (router, _db, token, state) = surface_router_with_state(resolved).await;
        link_sheets(
            &state,
            &[
                ("shell", &sheet_hash('c')),
                ("zeta", &sheet_hash('d')),
                ("alpha", &sheet_hash('e')),
            ],
        );

        let body = body_string(get_surface(&router, "deskbar", &token).await.into_body()).await;

        let shell = offset_of(&body, "processor/shell/shell.css?v=cccccccccccccccc");
        let zeta = offset_of(&body, "processor/zeta/zeta.css?v=dddddddddddddddd");
        let alpha = offset_of(&body, "processor/alpha/alpha.css?v=eeeeeeeeeeeeeeee");
        assert!(
            shell < zeta && zeta < alpha,
            "shell first, then placed kinds in order of first appearance: {body}"
        );
    }

    /// A page whose shell is not brenn's `Chrome` links none of `Chrome`'s
    /// layout, even with the `chrome` kind installed and sheeted beside it: a
    /// kind's sheet follows the kind onto the pages that carry it and nowhere
    /// else.
    #[tokio::test]
    async fn a_page_whose_shell_is_not_chrome_links_no_chrome_sheet() {
        let resolved = SurfaceFixture::new("deskbar", "shell")
            .processor("echo-1", "echo-stub", Default::default())
            .build();
        assert!(
            resolved
                .components
                .iter()
                .any(|entry| entry.chrome && entry.kind == "shell"),
            "the fixture's shell instance is kind `shell`"
        );
        let (router, _db, token, state) = surface_router_with_state(resolved).await;
        let mut roots = (*state.surface_roots()).clone();
        roots.kinds.insert(
            "chrome".to_string(),
            brenn_surface_server::KindRoot::for_test_with_cores(
                std::path::PathBuf::from("/surface"),
                &["chrome.core.wasm"],
            ),
        );
        state.set_surface_roots(std::sync::Arc::new(roots));
        link_sheets(
            &state,
            &[("chrome", &sheet_hash('c')), ("shell", &sheet_hash('d'))],
        );

        let body = body_string(get_surface(&router, "deskbar", &token).await.into_body()).await;
        assert!(
            body.contains("processor/shell/shell.css?v=dddddddddddddddd"),
            "the page's own shell's sheet is linked: {body}"
        );
        assert!(
            !body.contains("processor/chrome/"),
            "a page that does not carry `chrome` links none of its sheet: {body}"
        );
    }

    /// The server links no sheet for the shell kit: a page whose shell ships a
    /// sheet of its own links exactly the base sheet, that sheet and the skin's.
    /// The kit's furniture reaches a page only inside a shell's kind sheet, so
    /// whether that sheet carries it is the shell's build, not this route's.
    #[tokio::test]
    async fn a_shell_that_does_not_opt_in_links_no_furniture() {
        let resolved = SurfaceFixture::new("deskbar", "shell")
            .processor("echo-1", "echo-stub", Default::default())
            .build();
        let (router, _db, token, state) = surface_router_with_state(resolved).await;
        link_sheets(&state, &[("shell", &sheet_hash('d'))]);

        let body = body_string(get_surface(&router, "deskbar", &token).await.into_body()).await;
        let hrefs: Vec<&str> = body
            .split(r#"<link rel="stylesheet" href=""#)
            .skip(1)
            .map(|rest| rest.split('"').next().unwrap_or_default())
            .collect();
        assert_eq!(
            hrefs.len(),
            3,
            "base, shell and skin sheets only: {hrefs:?}"
        );
        assert!(
            hrefs[0].starts_with("/static/surface.css?v="),
            "the base sheet is first: {hrefs:?}"
        );
        assert_eq!(
            hrefs[1], "/surface-static/processor/shell/shell.css?v=dddddddddddddddd",
            "the shell's own sheet follows: {hrefs:?}"
        );
        assert!(
            hrefs[2].starts_with("/surface-static/skin/"),
            "the skin's sheet is last: {hrefs:?}"
        );
        for href in &hrefs {
            assert!(
                !href.contains("shell-kit") && !href.contains("furniture"),
                "a page links the kit's furniture sheet on its own: {href}"
            );
        }
    }

    /// A surface whose skin is withheld renders on its other sheets' fallbacks:
    /// no skin link, and both `data-skin` stamps as for a served skin.
    #[tokio::test]
    async fn a_withheld_skin_is_not_linked_and_its_name_is_still_stamped() {
        let (router, _db, token, state) = surface_router_with_state(deskbar(vec![])).await;
        let mut roots = (*state.surface_roots()).clone();
        roots.skins.remove("bench");
        roots.withheld_skins.insert(
            "bench".to_string(),
            brenn_surface_server::Withheld {
                mount: "brenn".to_string(),
                root: std::path::PathBuf::from("/surface"),
                record_v: 2,
                reason: "skin record declares v = 2".to_string(),
            },
        );
        state.set_surface_roots(std::sync::Arc::new(roots));

        let body = body_string(get_surface(&router, "deskbar", &token).await.into_body()).await;
        assert!(
            !body.contains("/skin/"),
            "a withheld skin is not linked: {body}"
        );
        assert_eq!(
            body.matches(r#"<link rel="stylesheet""#).count(),
            1,
            "the base sheet alone: {body}"
        );
        assert!(
            body.contains(r#"<body data-skin="bench" data-theme="dark">"#),
            "the body stamp survives: {body}"
        );
        assert!(
            body.contains(&format!(
                r#"<div id="{SURFACE_ROOT_ID}" data-skin="bench"></div>"#
            )),
            "the root stamp survives: {body}"
        );
    }

    /// A withheld kind is not brought up, so its sheet is not linked; with no
    /// sheeted kind on the page the head holds brenn's two sheets alone.
    #[tokio::test]
    async fn a_withheld_kind_and_an_unsheeted_page_link_no_kind_sheet() {
        let resolved = SurfaceFixture::new("deskbar", "echo-stub")
            .processor("fleet-1", "fleet", Default::default())
            .build();
        let db = crate::test_support::init_db_memory();
        let state = test_state(&db);
        let (router, token) = router_over(&db, state.clone(), resolved).await;

        let body = body_string(get_surface(&router, "deskbar", &token).await.into_body()).await;
        assert_eq!(
            body.matches(r#"<link rel="stylesheet""#).count(),
            2,
            "no kind ships a sheet, so the head links the base sheet and the skin: {body}"
        );

        link_sheets(&state, &[("fleet", &sheet_hash('f'))]);
        let mut roots = (*state.surface_roots()).clone();
        roots.kinds.remove("fleet");
        roots.withheld.insert(
            "fleet".to_string(),
            brenn_surface_server::Withheld {
                mount: "fleet-bundle".to_string(),
                root: std::path::PathBuf::from("/mnt/fleet/surface"),
                record_v: 5,
                reason: "manifest declares v = 5".to_string(),
            },
        );
        state.set_surface_roots(std::sync::Arc::new(roots));

        let body = body_string(get_surface(&router, "deskbar", &token).await.into_body()).await;
        assert!(
            !body.contains("fleet.css"),
            "a withheld kind's sheet is not linked: {body}"
        );
    }

    #[tokio::test]
    async fn surface_page_csp_is_wasm_relaxed() {
        let (router, _db, token) = surface_router(deskbar(vec![])).await;
        let response = router
            .oneshot(
                Request::get("/surface/deskbar")
                    .header("cookie", format!("brenn_session={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let headers = response.headers();
        let csp = headers
            .get("content-security-policy")
            .expect("missing CSP header")
            .to_str()
            .unwrap();
        assert!(
            csp.contains("script-src 'self' 'wasm-unsafe-eval'"),
            "surface CSP must relax script-src for wasm, got: {csp}"
        );
        // The bare `'unsafe-eval'` string→code primitive must never appear;
        // only the `'wasm-unsafe-eval'` compile-only keyword is permitted.
        assert!(
            !csp.replace("'wasm-unsafe-eval'", "")
                .contains("unsafe-eval"),
            "surface CSP must not contain bare 'unsafe-eval', got: {csp}"
        );
        assert!(
            !csp.contains("unsafe-inline"),
            "surface CSP must not contain 'unsafe-inline', got: {csp}"
        );
        // Other helmet headers are still present on the relaxed response.
        assert!(
            headers.contains_key("x-frame-options"),
            "missing X-Frame-Options on surface page"
        );
        assert!(
            headers.contains_key("x-content-type-options"),
            "missing X-Content-Type-Options on surface page"
        );
        assert!(
            headers.contains_key("strict-transport-security"),
            "missing HSTS on surface page"
        );
    }

    #[tokio::test]
    async fn surface_static_asset_keeps_strict_csp() {
        // The marker is set only by the page handler, so the asset tree keeps
        // the strict policy. A missing file 404s but still carries the header.
        let (router, _db, token) = surface_router(deskbar(vec![])).await;
        let response = router
            .oneshot(
                Request::get("/surface-static/brenn_surface_kernel.js")
                    .header("cookie", format!("brenn_session={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let csp = response
            .headers()
            .get("content-security-policy")
            .expect("missing CSP header")
            .to_str()
            .unwrap();
        assert!(
            !csp.contains("wasm-unsafe-eval"),
            "asset response must keep the strict CSP, got: {csp}"
        );
    }
}
