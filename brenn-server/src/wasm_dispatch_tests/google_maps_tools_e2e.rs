//! The `google-maps-tools` component, end to end.
//!
//! The compiled component serves its provided tools through the one registry:
//! an app conversation acting for alice calls a tool, the request lands on the
//! component's `brenn:tool-requests/<slug>` inbox, the component issues its
//! nested `api-request`s through a real `WasmProvidesHost`, the executor runs
//! each against the OAuth test stub through a key provider, and the result
//! comes back on the component's `brenn:tool-results/<slug>` inbox. Every
//! Google host the component's `config` names is the stub, which answers by
//! request path. The component and the executor are stepped by hand; the
//! conversation's call runs on a spawned task.

use super::*;

use std::collections::{BTreeMap, HashMap};

use brenn_lib::config::{ApiKeyProviderConfig, PACKAGED, config_from_dsl};
use brenn_lib::messaging::config::WasmConsumerConfigRaw;
use brenn_messaging::MountDebt;
use brenn_oauth::testutil;
use brenn_tool_registry::ToolError;
use serde_json::{Value, json};

use super::provider_rig::{CallerSetup, MARGIN};
use super::stub_rig::{self, StubProvider, StubRig, assert_could_not_be_issued, pairs};

const MAPS_WASM: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../brenn-wasm/target/components/brenn_google_maps_tools.wasm"
);

/// The component's packaged specification.
const MAPS_SPEC: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../config/specs/google-maps-tools.brenn"
);

/// The providing instance.
const PROVIDER: &str = "maps";
/// The component that calls a provided tool on its own account.
const CALLER: &str = "agenda";
/// The key provider the instance's `config` names.
const KEY_PROVIDER: &str = "maps";

const GEOCODE_ADDRESS: &str = "/v4/geocode/address";
const GEOCODE_LOCATION: &str = "/v4/geocode/location";
const CURRENT_CONDITIONS: &str = "/v1/currentConditions:lookup";
const COMPUTE_ROUTES: &str = "/directions/v2:computeRoutes";
const SEARCH_TEXT: &str = "/v1/places:searchText";

/// The instance's `api-request` clauses, as method and exact path, each on the
/// stub's host: one per endpoint the component calls.
const CLAUSES: &[(&str, &str)] = &[
    ("GET", "/v1/currentConditions:lookup"),
    ("GET", "/v1/forecast/hours:lookup"),
    ("GET", "/v1/forecast/days:lookup"),
    ("GET", "/v1/publicAlerts:lookup"),
    ("GET", GEOCODE_ADDRESS),
    ("GET", GEOCODE_LOCATION),
    ("POST", SEARCH_TEXT),
    ("GET", "/v1/places/*"),
    ("POST", COMPUTE_ROUTES),
];

/// One instance of the component's class, lowered from its packaged
/// specification: its `provide` statements, its grants and its fuel.
fn lowered() -> WasmConsumerConfigRaw {
    let spec =
        std::fs::read_to_string(MAPS_SPEC).unwrap_or_else(|e| panic!("read {MAPS_SPEC}: {e}"));
    let config = config_from_dsl(&format!(
        r#"{PACKAGED}{spec}{PACKAGED}
new {PROVIDER}: GoogleMapsTools {{
    grants = [log, store, config, tools, provides];
    fuel = {{ per_body_byte = 640 }};
    store_path = "/var/lib/brenn/maps.db";
    tool api-request {{}}
}}
"#
    ));
    config
        .wasm_consumers
        .into_iter()
        .find(|consumer| consumer.slug == PROVIDER)
        .expect("the instance lowers")
}

/// One Geocoding v4 result for Mountain View.
fn geocode_body() -> Value {
    json!({
        "results": [{
            "placeId": "ChIJiQHsW0m3j4ARm69rRkrUF3w",
            "location": { "latitude": 37.4220, "longitude": -122.0841 },
            "formattedAddress": "Mountain View, CA, USA",
            "granularity": "APPROXIMATE",
            "types": ["locality", "political"],
        }],
    })
}

/// Current conditions as the Weather API answers them, pretty-printed as
/// Google sends it.
fn current_body() -> String {
    serde_json::to_string_pretty(&json!({
        "currentTime": "2026-10-30T17:00:00Z",
        "timeZone": { "id": "America/Los_Angeles" },
        "isDaytime": true,
        "weatherCondition": {
            "iconBaseUri": "https://maps.gstatic.com/weather/v1/sunny",
            "description": { "text": "Sunny", "languageCode": "en" },
            "type": "CLEAR",
        },
        "temperature": { "degrees": 18.5, "unit": "CELSIUS" },
        "feelsLikeTemperature": { "degrees": 18.0, "unit": "CELSIUS" },
        "relativeHumidity": 40,
    }))
    .unwrap()
}

/// The rig with every clause and the stub's key provider as
/// `testutil::key_provider_config` builds it.
async fn rig() -> StubRig {
    rig_with(CLAUSES, |_| {}, None, None).await
}

/// Stand up the rig: the provider's `api-request` grant holds `clauses`,
/// `key` adjusts the key provider before the registry is built, `caller` is
/// the calling component, if any, and `max_body_bytes` the bus cap on a
/// message body, the default when `None`.
async fn rig_with(
    clauses: &[(&str, &str)],
    key: impl FnOnce(&mut ApiKeyProviderConfig),
    caller: Option<CallerSetup<'_>>,
    max_body_bytes: Option<usize>,
) -> StubRig {
    let started = stub_rig::start().await;
    let host = started.host.clone();
    let (service, vault) = testutil::service(vec![]);
    let (key_name, mut key_config) = testutil::key_provider_config(KEY_PROVIDER, &started.base);
    key(&mut key_config);
    let instance = lowered();
    let api_blobs = brenn_oauth::tools::BlobStoreSlot::default();
    StubRig::build(
        started,
        StubProvider {
            slug: PROVIDER,
            wasm: MAPS_WASM,
            decls: instance.provides,
            grants: instance.grants.into_iter().collect(),
            fuel: instance.fuel,
            blob_limits: None,
            limits: None,
            max_body_bytes,
            native: brenn_oauth::tools::registered(
                Some(&service),
                brenn_lib::config::ApiKeyTable::new(std::sync::Arc::new(BTreeMap::from([(
                    key_name, key_config,
                )]))),
                api_blobs.clone(),
            ),
            api_blobs,
            clauses: clauses
                .iter()
                .map(|&(method, path)| {
                    vec![
                        ("provider", KEY_PROVIDER),
                        ("method", method),
                        ("path", path),
                    ]
                })
                .collect(),
            config: HashMap::from([
                ("provider".to_string(), KEY_PROVIDER.to_string()),
                ("weather_host".to_string(), host.clone()),
                ("geocoding_host".to_string(), host.clone()),
                ("places_host".to_string(), host.clone()),
                ("routes_host".to_string(), host),
            ]),
            caller,
            conversations: None,
            vault,
        },
    )
    .await
}

/// A rig whose `api-request` grant admits every clause but `path`'s.
async fn rig_without_clause(path: &str) -> StubRig {
    let clauses: Vec<(&str, &str)> = CLAUSES
        .iter()
        .copied()
        .filter(|(_, admitted)| *admitted != path)
        .collect();
    rig_with(&clauses, |_| {}, None, None).await
}

/// Weather for a place geocodes the place, then looks up the weather at the
/// first result's location: two nested calls, each a keyed `GET` on the
/// stub, and one compact answer naming the resolved place.
#[tokio::test]
async fn weather_for_a_place_geocodes_then_looks_up() {
    let r = rig().await;
    r.answer(GEOCODE_ADDRESS, geocode_body().to_string());
    r.answer(CURRENT_CONDITIONS, current_body());
    let call = r.call_for_alice(
        "Weather",
        json!({ "kind": "current", "place": "Mountain View" }),
    );
    let id = r.requested_id().await;

    // Step 1: the geocode, issued serving the request.
    r.serve().await;
    let nested = r.owed(&r.executor_sub(), 1).await;
    assert_eq!(nested[0]["tool"], "api-request");
    assert_eq!(nested[0]["serving"], id.as_str());
    assert_eq!(nested[0]["call_id"], format!("{id}/1"));
    r.executor.drain_step().await;
    r.owed(&r.provider_sub, 1).await;
    assert_eq!(r.inflight_keys(), [format!("{id}/1")]);

    // Step 2: the weather lookup at the geocoded location.
    r.serve().await;
    assert_eq!(r.inflight_keys(), [format!("{id}/2")]);
    let result = r.run_nested().await;
    assert_eq!(result["call_id"], format!("{id}/2"));
    r.serve().await;

    let answer = call.await.unwrap().expect("the component answered");
    assert_eq!(
        answer,
        json!({
            "location": { "lat": 37.4220, "lng": -122.0841, "place": "Mountain View, CA, USA" },
            "time": "2026-10-30T17:00:00Z",
            "timezone": "America/Los_Angeles",
            "units": { "temperature": "°C", "speed": "km/h", "distance": "km", "precipitation": "mm" },
            "condition": "Sunny",
            "humidity_percent": 40,
            "temperature": 18.5,
            "feels_like": 18.0,
            "is_daytime": true,
        })
    );

    let seen = r.seen();
    assert_eq!(
        seen,
        [
            (
                "GET".to_string(),
                GEOCODE_ADDRESS.to_string(),
                pairs(&[("addressQuery", "Mountain View")]),
            ),
            (
                "GET".to_string(),
                CURRENT_CONDITIONS.to_string(),
                pairs(&[
                    ("location.latitude", "37.422"),
                    ("location.longitude", "-122.0841"),
                    ("unitsSystem", "METRIC"),
                ]),
            ),
        ]
    );
    let stub = r.stub.lock().unwrap();
    for request in &stub.api_seen {
        assert_eq!(
            request.headers.get("x-api-key").unwrap(),
            testutil::KEY,
            "{}",
            request.path_and_query
        );
    }
    assert_eq!(
        stub.api_seen[0].headers.get("x-goog-fieldmask").unwrap(),
        "results.placeId,results.location,results.formattedAddress,results.granularity,results.types"
    );
    drop(stub);
    r.assert_finished(&id);
}

/// Geocode by coordinates is one reverse lookup, answered with Google's
/// results compacted.
#[tokio::test]
async fn geocode_reverse_answers_compactly() {
    let r = rig().await;
    r.answer(GEOCODE_LOCATION, geocode_body().to_string());
    let call = r.call_for_alice("Geocode", json!({ "lat": 37.422, "lng": -122.0841 }));
    r.requested_id().await;
    r.serve().await;
    r.run_nested().await;
    r.serve().await;

    let answer = call.await.unwrap().expect("the component answered");
    assert_eq!(
        answer,
        json!({
            "results": [{
                "address": "Mountain View, CA, USA",
                "lat": 37.4220,
                "lng": -122.0841,
                "place_id": "ChIJiQHsW0m3j4ARm69rRkrUF3w",
                "granularity": "APPROXIMATE",
                "types": ["locality", "political"],
            }],
        })
    );
    assert_eq!(
        r.seen(),
        [(
            "GET".to_string(),
            GEOCODE_LOCATION.to_string(),
            pairs(&[
                ("location.latitude", "37.422"),
                ("location.longitude", "-122.0841"),
            ]),
        )]
    );
}

/// Google's error answer is the tool's error: its status and message, and
/// nothing else of its body.
#[tokio::test]
async fn a_google_error_body_is_the_tools_error() {
    let r = rig().await;
    r.respond(
        GEOCODE_ADDRESS,
        403,
        json!({
            "error": {
                "code": 403,
                "message": "Geocoding API has not been used in project 1234 before or it is disabled.",
                "status": "PERMISSION_DENIED",
                "details": [{ "reason": "SERVICE_DISABLED", "metadata": { "consumer": "projects/1234" } }],
            },
        })
        .to_string()
        .into_bytes(),
    );
    let call = r.call_for_alice("Geocode", json!({ "address": "Mountain View" }));
    r.requested_id().await;
    r.serve().await;
    r.run_nested().await;
    r.serve().await;

    assert_eq!(
        call.await.unwrap(),
        Err(ToolError::Internal(
            "Google PERMISSION_DENIED (HTTP 403): Geocoding API has not been used in project 1234 \
             before or it is disabled."
                .to_string()
        ))
    );
}

/// An answer the key provider cut at its `max_response_bytes` is not
/// compacted: the request is answered `internal`, naming the cut.
#[tokio::test]
async fn a_truncated_answer_is_internal() {
    let r = rig_with(CLAUSES, |key| key.raw.max_response_bytes = 64, None, None).await;
    r.answer(GEOCODE_ADDRESS, geocode_body().to_string());
    let call = r.call_for_alice("Geocode", json!({ "address": "Mountain View" }));
    r.requested_id().await;
    r.serve().await;
    let result = r.run_nested().await;
    assert_eq!(result["outcome"]["ok"]["truncated"], true, "{result}");
    r.serve().await;

    let answer = call.await.unwrap();
    let Err(ToolError::Internal(detail)) = answer else {
        panic!("expected an internal answer, got {answer:?}");
    };
    assert!(
        detail.starts_with("Google's answer (")
            && detail.ends_with(
                "exceeds api-request's read limit for this provider (max_response_bytes)"
            ),
        "{detail}"
    );
}

/// An in-flight row past its TTL is swept by the next activation, and a
/// result whose row is gone — here a second delivery of one already
/// answered — is ignored without failing the activation it arrives in.
#[tokio::test]
async fn a_stale_result_is_ignored_and_a_swept_row_is_gone() {
    let r = rig().await;
    r.answer(GEOCODE_ADDRESS, geocode_body().to_string());
    // A row a request lost to a restart left behind, issued long ago.
    const ABANDONED: &str = "00000000000000000000000000000000/1";
    r.plant_inflight(ABANDONED, br#"{"issued_at_ms":0}"#);
    assert_eq!(r.inflight_keys(), [ABANDONED]);

    // The first activation sweeps the abandoned row and records its own.
    let first = r.call_for_alice("Geocode", json!({ "address": "Mountain View" }));
    let first_id = r.requested_id().await;
    r.serve().await;
    assert_eq!(r.inflight_keys(), [format!("{first_id}/1")]);
    let result = r.run_nested().await;
    r.serve().await;
    first.await.unwrap().expect("the first request is answered");
    assert!(r.inflight_keys().is_empty());

    // The same result again, beside a new request: the duplicate finds no
    // row and is ignored, and the activation goes on to serve the request.
    let second = r.call_for_alice("Geocode", json!({ "address": "Mountain View" }));
    let second_id = r.requested_id().await;
    testutils::insert_bus_message(
        &r.messenger,
        &r.provider_results,
        &result.to_string(),
        ChannelScheme::Brenn,
    )
    .await;
    r.owed(&r.provider_sub, 2).await;
    r.serve().await;
    assert_eq!(r.inflight_keys(), [format!("{second_id}/1")]);
    r.run_nested().await;
    r.serve().await;
    let answer = second
        .await
        .unwrap()
        .expect("the second request is answered");
    assert_eq!(answer["results"][0]["address"], "Mountain View, CA, USA");
    assert_eq!(r.seen().len(), 2, "the duplicate reached no API");
}

/// A nested call the instance's grant does not admit is refused when it is
/// queued: the request is answered `internal` with Brenn's text and the
/// clause guidance, and nothing reaches the API.
#[tokio::test]
async fn a_clause_miss_is_internal_could_not_be_issued() {
    let r = rig_without_clause(GEOCODE_ADDRESS).await;
    let call = r.call_for_alice("Geocode", json!({ "address": "Mountain View" }));
    r.requested_id().await;
    r.serve().await;

    assert_could_not_be_issued(call.await.unwrap());
    r.owed(&r.executor_sub(), 0).await;
    assert!(r.seen().is_empty(), "a refused call reaches no API");
    assert!(r.inflight_keys().is_empty(), "a refused call leaves no row");
}

/// A place-based Weather call whose lookup the grant does not admit is refused
/// at its second step: the geocode runs, its row is deleted, and the request is
/// answered `internal` with nothing queued and no row left for the lookup.
#[tokio::test]
async fn a_clause_miss_at_the_second_step_is_internal_could_not_be_issued() {
    let r = rig_without_clause(CURRENT_CONDITIONS).await;
    r.answer(GEOCODE_ADDRESS, geocode_body().to_string());
    let call = r.call_for_alice(
        "Weather",
        json!({ "kind": "current", "place": "Mountain View" }),
    );
    let id = r.requested_id().await;
    r.serve().await;
    r.run_nested().await;
    r.serve().await;

    assert_could_not_be_issued(call.await.unwrap());
    r.owed(&r.executor_sub(), 0).await;
    assert_eq!(
        r.seen(),
        [(
            "GET".to_string(),
            GEOCODE_ADDRESS.to_string(),
            pairs(&[("addressQuery", "Mountain View")]),
        )]
    );
    assert!(r.inflight_keys().is_empty(), "neither step left a row");
    assert!(r.runtime.serving(PROVIDER, &id).is_none());
}

/// The `Directions` field mask, as Google's Routes reference spells its
/// fields.
const DIRECTIONS_FIELD_MASK: &str = "routes.description,routes.warnings,routes.distanceMeters,\
routes.duration,routes.staticDuration,routes.legs.distanceMeters,routes.legs.duration,\
routes.legs.steps.distanceMeters,routes.legs.steps.staticDuration,routes.legs.steps.travelMode,\
routes.legs.steps.navigationInstruction,routes.legs.steps.transitDetails,fallbackInfo";

/// A one-leg driving route as the Routes API answers it.
fn route_body() -> String {
    serde_json::to_string_pretty(&json!({
        "routes": [{
            "description": "Shoreline Blvd",
            "distanceMeters": 3200,
            "duration": "540s",
            "staticDuration": "480s",
            "legs": [{
                "distanceMeters": 3200,
                "duration": "540s",
                "steps": [{
                    "distanceMeters": 3200,
                    "staticDuration": "480s",
                    "travelMode": "DRIVE",
                    "navigationInstruction": {
                        "maneuver": "DEPART",
                        "instructions": "Head north on Shoreline Blvd",
                    },
                }],
            }],
        }],
    }))
    .unwrap()
}

/// Directions for a conversation is one keyed `POST` to `computeRoutes`,
/// stamped with the conversation's user, carrying the field mask and the
/// route request, and answered with the route compacted.
#[tokio::test]
async fn directions_posts_compute_routes_for_a_user() {
    let r = rig().await;
    r.answer(COMPUTE_ROUTES, route_body());
    let call = r.call_for_alice(
        "Directions",
        json!({
            "origin": "37.422,-122.0841",
            "destination": "place_id:ChIJiQHsW0m3j4ARm69rRkrUF3w",
            "depart_at": "2026-10-30T17:00:00Z",
        }),
    );
    let id = r.requested_id().await;
    r.serve().await;
    assert_eq!(r.inflight_keys(), [format!("{id}/1")]);
    r.run_nested().await;
    r.serve().await;

    let answer = call.await.unwrap().expect("the component answered");
    assert_eq!(
        answer,
        json!({
            "mode": "drive",
            "summary": "Shoreline Blvd",
            "warnings": [],
            "distance": { "value": 3.2, "unit": "km" },
            "duration_minutes": 9,
            "duration_without_traffic_minutes": 8,
            "legs": [{
                "distance": { "value": 3.2, "unit": "km" },
                "duration_minutes": 9,
                "steps": [{
                    "instruction": "Head north on Shoreline Blvd",
                    "maneuver": "DEPART",
                    "distance": { "value": 3.2, "unit": "km" },
                    "duration_minutes": 8,
                    "mode": "DRIVE",
                }],
            }],
        })
    );

    assert_eq!(
        r.seen(),
        [("POST".to_string(), COMPUTE_ROUTES.to_string(), Vec::new())]
    );
    let stub = r.stub.lock().unwrap();
    let request = &stub.api_seen[0];
    assert_eq!(request.headers.get("x-api-key").unwrap(), testutil::KEY);
    assert_eq!(
        request.headers.get("x-goog-fieldmask").unwrap(),
        DIRECTIONS_FIELD_MASK
    );
    let body: Value = serde_json::from_slice(&request.body).expect("a JSON body");
    assert_eq!(
        body,
        json!({
            "origin": { "location": { "latLng": { "latitude": 37.422, "longitude": -122.0841 } } },
            "destination": { "placeId": "ChIJiQHsW0m3j4ARm69rRkrUF3w" },
            "travelMode": "DRIVE",
            "routingPreference": "TRAFFIC_AWARE",
            "departureTime": "2026-10-30T17:00:00Z",
            "computeAlternativeRoutes": false,
            "units": "METRIC",
        })
    );
    drop(stub);
    r.assert_finished(&id);
}

/// A component calling `directions` on its own account has no user, so the
/// executor refuses the component's nested `POST`: the caller's result is
/// `denied` naming the call and why, and nothing reaches the API.
#[tokio::test]
async fn a_userless_callers_directions_are_denied_with_the_reason() {
    let r = rig_with(
        CLAUSES,
        |_| {},
        Some(CallerSetup {
            slug: CALLER,
            tool: "directions",
            args: json!({ "origin": "37.422,-122.0841", "destination": "Mountain View" }),
        }),
        None,
    )
    .await;
    let caller = r.caller();
    testutils::insert_bus_message(&r.messenger, &caller.trigger, "go", ChannelScheme::Brenn).await;
    drain_step(&caller.component, &caller.sub, MountDebt::Settled).await;

    // The executor hands the call to the provider, which issues its `POST`.
    r.executor.drain_step().await;
    let id = r.requested_id().await;
    r.serve().await;
    let nested = r.owed(&r.executor_sub(), 1).await;
    assert_eq!(nested[0]["serving"], id.as_str());

    r.executor.drain_step().await;
    assert!(r.seen().is_empty(), "a refused call reaches no API");
    r.owed(&r.provider_sub, 1).await;
    r.serve().await;

    let results = r.owed(&caller.sub, 1).await;
    assert_eq!(results[0]["tool"], "directions");
    let error = &results[0]["outcome"]["err"];
    assert_eq!(error["kind"], "denied", "{}", results[0]);
    let detail = error["detail"].as_str().expect("a detail");
    assert!(
        detail.starts_with(&format!(
            "api-request refused the nested POST {}{COMPUTE_ROUTES}: ",
            r.host
        )) && detail.contains("a caller with no acting user may only read"),
        "{detail}"
    );
    assert!(
        r.inflight_keys().is_empty(),
        "the denied request left no row"
    );
    assert!(r.runtime.serving(PROVIDER, &id).is_none());
}

/// The `PlacesSearch` field mask, as Google's Places reference spells its
/// fields.
const PLACES_SEARCH_FIELD_MASK: &str = "places.id,places.displayName,places.formattedAddress,\
places.location,places.primaryTypeDisplayName,places.rating,places.userRatingCount,\
places.priceLevel,places.currentOpeningHours.openNow,places.businessStatus,nextPageToken";

/// One place as Places text search answers it, with a further page.
fn places_body() -> String {
    serde_json::to_string_pretty(&json!({
        "places": [{
            "id": "ChIJ1",
            "displayName": { "text": "Blue Cup", "languageCode": "en" },
            "formattedAddress": "1 Main St, Mountain View, CA, USA",
            "location": { "latitude": 37.39, "longitude": -122.08 },
            "primaryTypeDisplayName": { "text": "Coffee Shop", "languageCode": "en" },
            "rating": 4.6,
            "userRatingCount": 312,
            "priceLevel": "PRICE_LEVEL_INEXPENSIVE",
            "currentOpeningHours": { "openNow": true },
            "businessStatus": "OPERATIONAL",
        }],
        "nextPageToken": "next",
    }))
    .unwrap()
}

/// PlacesSearch near a place geocodes the place with a keyed `GET`, then posts
/// a text search biased toward the first result's location, stamped with the
/// conversation's user, and answers with the places and the resolved place.
#[tokio::test]
async fn places_search_near_a_place_geocodes_then_posts() {
    let r = rig().await;
    r.answer(GEOCODE_ADDRESS, geocode_body().to_string());
    r.answer(SEARCH_TEXT, places_body());
    let call = r.call_for_alice(
        "PlacesSearch",
        json!({ "query": "coffee", "near": "Mountain View", "open_now": true, "max": 5 }),
    );
    let id = r.requested_id().await;

    // Step 1: the geocode of `near`.
    r.serve().await;
    assert_eq!(r.inflight_keys(), [format!("{id}/1")]);
    let result = r.run_nested().await;
    assert_eq!(result["call_id"], format!("{id}/1"));

    // Step 2: the search around the geocoded location.
    r.serve().await;
    assert_eq!(r.inflight_keys(), [format!("{id}/2")]);
    let result = r.run_nested().await;
    assert_eq!(result["call_id"], format!("{id}/2"));
    r.serve().await;

    let answer = call.await.unwrap().expect("the component answered");
    assert_eq!(
        answer,
        json!({
            "location": { "lat": 37.4220, "lng": -122.0841, "place": "Mountain View, CA, USA" },
            "places": [{
                "id": "ChIJ1",
                "name": "Blue Cup",
                "address": "1 Main St, Mountain View, CA, USA",
                "lat": 37.39,
                "lng": -122.08,
                "type": "Coffee Shop",
                "rating": 4.6,
                "rating_count": 312,
                "price_level": "PRICE_LEVEL_INEXPENSIVE",
                "open_now": true,
                "status": "OPERATIONAL",
            }],
            "more": true,
        })
    );

    assert_eq!(
        r.seen(),
        [
            (
                "GET".to_string(),
                GEOCODE_ADDRESS.to_string(),
                pairs(&[("addressQuery", "Mountain View")]),
            ),
            ("POST".to_string(), SEARCH_TEXT.to_string(), Vec::new()),
        ]
    );
    let stub = r.stub.lock().unwrap();
    for request in &stub.api_seen {
        assert_eq!(
            request.headers.get("x-api-key").unwrap(),
            testutil::KEY,
            "{}",
            request.path_and_query
        );
    }
    let search = &stub.api_seen[1];
    assert_eq!(
        search.headers.get("x-goog-fieldmask").unwrap(),
        PLACES_SEARCH_FIELD_MASK
    );
    let body: Value = serde_json::from_slice(&search.body).expect("a JSON body");
    assert_eq!(
        body,
        json!({
            "textQuery": "coffee",
            "pageSize": 5,
            "openNow": true,
            "locationBias": { "circle": {
                "center": { "latitude": 37.4220, "longitude": -122.0841 },
                "radius": 5000,
            } },
        })
    );
    drop(stub);
    r.assert_finished(&id);
}

/// The path Place Details reads the test's place at.
const PLACE_DETAILS: &str = "/v1/places/ChIJ1";

/// The `PlaceDetails` field mask without reviews, as Google's Places reference
/// spells its fields.
const PLACE_DETAILS_FIELD_MASK: &str = "id,displayName,formattedAddress,location,\
primaryTypeDisplayName,rating,userRatingCount,priceLevel,businessStatus,\
currentOpeningHours.openNow,regularOpeningHours.periods,nationalPhoneNumber,\
internationalPhoneNumber,websiteUri,googleMapsUri";

/// One place as Place Details answers it, reviews included: the stub answers
/// whatever the mask asked for.
fn place_details_body() -> String {
    serde_json::to_string_pretty(&json!({
        "id": "ChIJ1",
        "displayName": { "text": "Blue Cup", "languageCode": "en" },
        "formattedAddress": "1 Main St, Mountain View, CA, USA",
        "location": { "latitude": 37.39, "longitude": -122.08 },
        "websiteUri": "https://example.com/",
        "editorialSummary": { "text": "A small cafe.", "languageCode": "en" },
        "reviews": [{
            "rating": 5,
            "relativePublishTimeDescription": "a week ago",
            "text": { "text": "Good coffee.", "languageCode": "en" },
            "authorAttribution": { "displayName": "Alice" },
        }],
    }))
    .unwrap()
}

/// PlaceDetails is one keyed `GET` on the place's path. Its field mask asks for
/// reviews and the editorial summary only when the caller does, and the answer
/// carries them only then.
#[tokio::test]
async fn place_details_omits_reviews_unless_asked() {
    let r = rig().await;
    r.answer(PLACE_DETAILS, place_details_body());
    let place = json!({
        "id": "ChIJ1",
        "name": "Blue Cup",
        "address": "1 Main St, Mountain View, CA, USA",
        "lat": 37.39,
        "lng": -122.08,
        "website": "https://example.com/",
    });

    for (reviews, mask) in [
        (false, PLACE_DETAILS_FIELD_MASK.to_string()),
        (
            true,
            format!("{PLACE_DETAILS_FIELD_MASK},reviews,editorialSummary"),
        ),
    ] {
        let call = r.call_for_alice("PlaceDetails", json!({ "id": "ChIJ1", "reviews": reviews }));
        let id = r.requested_id().await;
        r.serve().await;
        assert_eq!(r.inflight_keys(), [format!("{id}/1")]);
        r.run_nested().await;
        r.serve().await;

        let answer = call.await.unwrap().expect("the component answered");
        let mut want = place.clone();
        if reviews {
            want["summary"] = json!("A small cafe.");
            want["reviews"] = json!([{
                "rating": 5, "when": "a week ago", "author": "Alice", "text": "Good coffee.",
            }]);
        }
        assert_eq!(answer, want, "reviews: {reviews}");

        let stub = r.stub.lock().unwrap();
        let request = stub.api_seen.last().expect("a request");
        assert_eq!(request.method, "GET");
        assert_eq!(request.path_and_query, PLACE_DETAILS);
        assert_eq!(request.headers.get("x-api-key").unwrap(), testutil::KEY);
        assert_eq!(
            request.headers.get("x-goog-fieldmask").unwrap(),
            mask.as_str(),
            "reviews: {reviews}"
        );
        drop(stub);
        r.assert_finished(&id);
    }
    assert_eq!(r.seen().len(), 2);
}

/// SearchAlongRoute's route field mask.
const ALONG_ROUTE_FIELD_MASK: &str = "routes.polyline.encodedPolyline,routes.distanceMeters,\
routes.duration,routes.staticDuration,routes.legs.steps.distanceMeters,\
routes.legs.steps.staticDuration,fallbackInfo";

/// A line from 37.40,-122.10 to 37.38,-122.06: the place [`places_body`]
/// answers with is at its middle.
const ALONG_ROUTE_LINE: &str = "_ugcF~sfhV~{B_yF";

/// SearchAlongRoute computes the route with a keyed `POST` asking for an
/// overview polyline, then posts a text search along that polyline, both
/// stamped with the conversation's user, and answers with the route — Google's
/// fallback included — and the places, each with its position on the route and
/// the minutes it adds to the drive.
#[tokio::test]
async fn search_along_route_computes_then_searches() {
    let r = rig().await;
    r.answer(
        COMPUTE_ROUTES,
        serde_json::to_string_pretty(&json!({
            "routes": [{
                "polyline": { "encodedPolyline": ALONG_ROUTE_LINE },
                "distanceMeters": 3200,
                "duration": "540s",
                "staticDuration": "360s",
                "legs": [{ "steps": [
                    { "distanceMeters": 1600, "staticDuration": "120s" },
                    { "distanceMeters": 1600, "staticDuration": "240s" },
                ] }],
            }],
            "fallbackInfo": { "routingMode": "FALLBACK_TRAFFIC_UNAWARE", "reason": "SERVER_ERROR" },
        }))
        .unwrap(),
    );
    let mut found: Value = serde_json::from_str(&places_body()).unwrap();
    found["routingSummaries"] = json!([{ "legs": [
        { "duration": "200s", "distanceMeters": 1700 },
        { "duration": "400s", "distanceMeters": 1700 },
    ] }]);
    r.answer(SEARCH_TEXT, found.to_string());
    let call = r.call_for_alice(
        "SearchAlongRoute",
        json!({ "origin": "37.422,-122.0841", "destination": "Mountain View", "query": "coffee" }),
    );
    let id = r.requested_id().await;

    // Step 1: the route.
    r.serve().await;
    assert_eq!(r.inflight_keys(), [format!("{id}/1")]);
    let result = r.run_nested().await;
    assert_eq!(result["call_id"], format!("{id}/1"));

    // Step 2: the search along it.
    r.serve().await;
    assert_eq!(r.inflight_keys(), [format!("{id}/2")]);
    let result = r.run_nested().await;
    assert_eq!(result["call_id"], format!("{id}/2"));
    r.serve().await;

    let answer = call.await.unwrap().expect("the component answered");
    assert_eq!(
        answer,
        json!({
            "route": {
                "distance": { "value": 3.2, "unit": "km" },
                "duration_minutes": 9,
                "fallback": { "routing_mode": "FALLBACK_TRAFFIC_UNAWARE", "reason": "SERVER_ERROR" },
            },
            "places": [{
                "id": "ChIJ1",
                "name": "Blue Cup",
                "address": "1 Main St, Mountain View, CA, USA",
                "lat": 37.39,
                "lng": -122.08,
                "type": "Coffee Shop",
                "rating": 4.6,
                "rating_count": 312,
                "price_level": "PRICE_LEVEL_INEXPENSIVE",
                "open_now": true,
                "status": "OPERATIONAL",
                "along_km": 1.6,
                "along_minutes": 3,
                "off_route_km": 0.0,
                "detour_minutes": 4,
            }],
            "windows": [{ "from": "0 km", "to": "3.2 km", "found": 1, "more": true }],
        })
    );

    assert_eq!(
        r.seen(),
        [
            ("POST".to_string(), COMPUTE_ROUTES.to_string(), Vec::new()),
            ("POST".to_string(), SEARCH_TEXT.to_string(), Vec::new()),
        ]
    );
    let stub = r.stub.lock().unwrap();
    for request in &stub.api_seen {
        assert_eq!(
            request.headers.get("x-api-key").unwrap(),
            testutil::KEY,
            "{}",
            request.path_and_query
        );
    }
    let (route, search) = (&stub.api_seen[0], &stub.api_seen[1]);
    assert_eq!(
        route.headers.get("x-goog-fieldmask").unwrap(),
        ALONG_ROUTE_FIELD_MASK
    );
    let body: Value = serde_json::from_slice(&route.body).expect("a JSON body");
    assert_eq!(
        body,
        json!({
            "origin": { "location": { "latLng": { "latitude": 37.422, "longitude": -122.0841 } } },
            "destination": { "address": "Mountain View" },
            "travelMode": "DRIVE",
            "routingPreference": "TRAFFIC_AWARE",
            "computeAlternativeRoutes": false,
            "polylineQuality": "OVERVIEW",
            "units": "METRIC",
        })
    );
    assert_eq!(
        search.headers.get("x-goog-fieldmask").unwrap(),
        format!("{PLACES_SEARCH_FIELD_MASK},routingSummaries").as_str()
    );
    let body: Value = serde_json::from_slice(&search.body).expect("a JSON body");
    assert_eq!(
        body,
        json!({
            "textQuery": "coffee",
            "pageSize": 20,
            "searchAlongRouteParameters": { "polyline": { "encodedPolyline": ALONG_ROUTE_LINE } },
        })
    );
    drop(stub);
    r.assert_finished(&id);
}

/// `points`, in units of 1e-5 degrees, as Google's encoded polyline.
fn polyline(points: impl IntoIterator<Item = (i64, i64)>) -> String {
    let mut out = String::new();
    let mut last = (0, 0);
    for (lat, lng) in points {
        for delta in [lat - last.0, lng - last.1] {
            let mut zigzag = (delta << 1) ^ (delta >> 63);
            while zigzag >= 0x20 {
                out.push(char::from(63 + (0x20 | (zigzag & 0x1f)) as u8));
                zigzag >>= 5;
            }
            out.push(char::from(63 + zigzag as u8));
        }
        last = (lat, lng);
    }
    out
}

/// SearchAlongRoute's work on a route's line fits an activation's fuel with
/// the margin a component's bounds are held to, on the two lines that cost
/// it most: a long one too jagged to simplify cheaply, and the one with the
/// most points that is sent as Google gave it. Each is searched in four
/// windows, each search a full page of places not yet found to put on it,
/// so the last search adds its page to the most places a request keeps.
///
/// Each line is searched by one request, and by as many as the class's
/// `max_concurrency` for the tool, whose answers arrive in one activation.
#[tokio::test]
async fn search_along_route_places_results_on_the_costliest_lines_within_fuel() {
    // A cosine costs more above 45 degrees, so the line that costs most in the
    // route step lies there.
    const NORTH: i64 = 47;
    // Every other point swings aside, from about 1.5 km to about 90 m, so no
    // span of points is ever within the first tolerance of its chord.
    let jagged = polyline((0..54_000).map(|n| {
        let swing = 1_400 - 21 * (n % 64);
        (NORTH * 100_000 + if n % 2 == 0 { 0 } else { swing }, n * 10)
    }));
    assert!((190 * 1024..210 * 1024).contains(&jagged.len()));
    // The searches cost most on this line, and at the equator.
    let dense = polyline((0..12 * 1024).map(|n| (0, n * 15)));
    assert_eq!(dense.len(), 24 * 1024);
    let steps: Vec<Value> = (0..600)
        .map(|_| json!({ "distanceMeters": 1000, "staticDuration": "60s" }))
        .collect();
    // Places spread along the quarter of a line `degrees` long at latitude
    // `north` that a search covers, clear of its ends, each with the drive
    // through it.
    let page = |search: usize, north: i64, degrees: f64| {
        let places: Vec<Value> = (0..20)
            .map(|n| {
                let along = (search as f64 + 0.1 + 0.04 * n as f64) / 4.0;
                json!({
                    "id": format!("ChIJ{search}x{n}"),
                    "location": {
                        "latitude": north as f64 + 0.01,
                        "longitude": degrees * along,
                    },
                })
            })
            .collect();
        let summaries: Vec<Value> = (0..20)
            .map(|n| {
                json!({
                    "legs": [
                        { "duration": format!("{}s", 4000 + n), "distanceMeters": 75_000 },
                        { "duration": "4600s", "distanceMeters": 75_000 },
                    ],
                    "directionsUri": "https://maps.example.com/dir",
                })
            })
            .collect();
        json!({ "places": places, "routingSummaries": summaries }).to_string()
    };
    let most = lowered()
        .provides
        .iter()
        .find(|tool| tool.mcp_name == "SearchAlongRoute")
        .expect("the class provides the tool")
        .max_concurrency as usize;
    for (line, north, degrees) in [(jagged, NORTH, 5.4), (dense, 0, 1.8432)] {
        for requests in [1, most] {
            let r = rig_with(CLAUSES, |_| {}, None, Some(super::kit_file_e2e::LARGE)).await;
            r.answer(
                COMPUTE_ROUTES,
                json!({ "routes": [{
                    "polyline": { "encodedPolyline": line },
                    "distanceMeters": 600_000,
                    "duration": "36000s",
                    "staticDuration": "30000s",
                    "legs": [{ "steps": steps }],
                }] })
                .to_string(),
            );
            let calls: Vec<_> = (0..requests)
                .map(|_| {
                    r.call_for_alice(
                        "SearchAlongRoute",
                        json!({ "origin": "a", "destination": "b", "query": "coffee", "max": 80 }),
                    )
                })
                .collect();
            r.owed(&r.provider_sub, requests).await;
            r.serve_under(Some(MARGIN)).await;
            // The route, then four searches.
            for search in 0..5 {
                if search > 0 {
                    r.answer(SEARCH_TEXT, page(search - 1, north, degrees));
                }
                r.run_nested_calls(requests).await;
                let answers: usize = r
                    .owed_windows()
                    .await
                    .iter()
                    .filter(|port| port.port == "tool-results")
                    .map(|port| port.entries.len() - port.new_from)
                    .sum();
                assert_eq!(answers, requests, "one activation is handed every answer");
                r.serve_under(Some(MARGIN)).await;
            }
            for call in calls {
                let answer = call.await.unwrap().expect("the component answered");
                let places = answer["places"].as_array().unwrap();
                let along: Vec<f64> = places
                    .iter()
                    .map(|place| place["along_km"].as_f64().unwrap())
                    .collect();
                assert_eq!(along.len(), 80);
                assert!(along.is_sorted(), "{along:?}");
                for place in places {
                    assert!(place["detour_minutes"].is_i64(), "{place}");
                }
            }
        }
    }
}
