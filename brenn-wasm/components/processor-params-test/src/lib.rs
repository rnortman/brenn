// The `publish-parameterized` test fixture, built on the guest SDK.
//
// Every new text message on `in` is a script: commands separated by newlines
// or `;`, run in order. Each command appends one result word to the
// activation's report, a JSON object `{"results": [...]}` published untyped on
// `report` after every other publish of the activation. The host traps the
// activation on a parameter set the port's declaration does not name, and
// then no report is published.
//
// Commands:
//
//   pp <port> <text> [<name>=<value> ...] [@<deliver-after>]
//                                  -> id:<uuid> | invalid-parameter
//                                     | <publish-error>
//   handle state <text> <device>   -> id:<uuid> | invalid-parameter, through
//                                     the generated `state` handle, publishing
//                                     `{"text": <text>}`
//   plain <port> <text>            -> ok | the error (ports.publish)
//   parked <port>                  -> the bodies of the port's deferred window,
//                                     release-ordered, joined by `,`; `-` when
//                                     it is empty, `none` when there is none
//   cancel <port> <index>          -> ok | the error (ports.defer-cancel)
//   edit <port> <index> <text>     -> ok | the error (ports.defer-edit)

mod spec;

use brenn_guest::{
    Activation, Body, Error, Message, Processor, PublishAttachmentsError, PublishOptions,
    PublishParameterizedError, PublishParameterizedJsonError, log,
};

struct ProcessorParamsTest;

/// What the `handle` command publishes on `state`.
#[derive(brenn_guest::serde::Serialize)]
#[serde(crate = "brenn_guest::serde")]
struct StateBody<'a> {
    text: &'a str,
}

impl spec::StatePayload for StateBody<'_> {}

fn plain_word(e: &PublishAttachmentsError) -> &'static str {
    match e {
        PublishAttachmentsError::NotPermitted => "not-permitted",
        PublishAttachmentsError::InvalidPayload(_) => "invalid-payload",
        PublishAttachmentsError::InvalidBody(_) => "invalid-body",
        PublishAttachmentsError::TextOnlyChannel => "text-only-channel",
        PublishAttachmentsError::QuotaExceeded => "quota-exceeded",
        PublishAttachmentsError::InvalidAttachmentName(_) => "invalid-attachment-name",
        PublishAttachmentsError::DuplicateAttachmentName(_) => "duplicate-attachment-name",
        PublishAttachmentsError::TooManyAttachments => "too-many-attachments",
    }
}

fn word<'a>(word: Option<&'a str>, what: &str) -> Result<&'a str, Error> {
    word.ok_or_else(|| Error::failed(format!("missing {what}")))
}

fn index(word: Option<&str>) -> Result<u32, Error> {
    let word = word.ok_or_else(|| Error::failed("missing index"))?;
    word.parse()
        .map_err(|_| Error::failed(format!("index {word:?} is not a number")))
}

/// Run one command and return its result word.
fn command(activation: &Activation, line: &str) -> Result<String, Error> {
    let mut words = line.split_whitespace();
    let verb = word(words.next(), "command")?;
    let port = word(words.next(), "port")?;
    let result = match verb {
        "pp" => {
            let text = word(words.next(), "text")?;
            let mut parameters: Vec<(&str, &str)> = Vec::new();
            let mut options = PublishOptions::default();
            for arg in words.by_ref() {
                if let Some(at) = arg.strip_prefix('@') {
                    options.deliver_after = Some(at.parse().map_err(|_| {
                        Error::failed(format!("deliver-after {at:?} is not a number"))
                    })?);
                } else {
                    parameters.push(arg.split_once('=').ok_or_else(|| {
                        Error::failed(format!("parameter {arg:?} is not name=value"))
                    })?);
                }
            }
            match brenn_guest::publish_parameterized(port, text, &[], &parameters, options) {
                Ok(id) => format!("id:{id}"),
                Err(PublishParameterizedError::InvalidParameter(_)) => {
                    "invalid-parameter".to_string()
                }
                Err(PublishParameterizedError::Plain(e)) => plain_word(&e).to_string(),
            }
        }
        "handle" => {
            if port != spec::port::STATE {
                return Err(Error::failed(format!(
                    "handle: only `state` has a generated handle here, not {port:?}"
                )));
            }
            let text = word(words.next(), "text")?;
            let device = word(words.next(), "device")?;
            match spec::state().publish(
                &StateBody { text },
                spec::StateParameters { device },
                PublishOptions::default(),
            ) {
                Ok(id) => format!("id:{id}"),
                Err(PublishParameterizedJsonError::Publish(
                    PublishParameterizedError::InvalidParameter(_),
                )) => "invalid-parameter".to_string(),
                Err(e) => return Err(e.into()),
            }
        }
        "plain" => match brenn_guest::publish(port, word(words.next(), "text")?) {
            Ok(()) => "ok".to_string(),
            Err(e) => format!("{e:?}"),
        },
        "parked" => match activation.deferred_for(port) {
            None => "none".to_string(),
            Some(w) if w.entries().is_empty() => "-".to_string(),
            Some(w) => w
                .entries()
                .iter()
                .map(|e| e.body().as_text().unwrap_or("<bytes>").to_string())
                .collect::<Vec<_>>()
                .join(","),
        },
        "cancel" => match brenn_guest::defer_cancel(port, index(words.next())?) {
            Ok(()) => "ok".to_string(),
            Err(e) => format!("{e:?}"),
        },
        "edit" => {
            let at = index(words.next())?;
            let text = word(words.next(), "text")?;
            match brenn_guest::defer_edit(port, at, Some(text.into()), None) {
                Ok(()) => "ok".to_string(),
                Err(e) => format!("{e:?}"),
            }
        }
        other => return Err(Error::failed(format!("unknown command {other:?}"))),
    };
    if let Some(extra) = words.next() {
        return Err(Error::failed(format!(
            "{verb}: unexpected argument {extra:?}"
        )));
    }
    Ok(result)
}

impl Processor for ProcessorParamsTest {
    fn receive(activation: Activation) -> Result<Option<Body>, Error> {
        let scripts: Vec<&Message> = activation
            .port_windows()
            .filter(|w| w.port() == "in")
            .flat_map(|w| w.new_messages())
            .collect();
        let mut results: Vec<String> = Vec::new();
        for this in scripts {
            let Ok(text) = this.body().as_text() else {
                continue;
            };
            for line in text.split(['\n', ';']).filter(|l| !l.trim().is_empty()) {
                let result = command(&activation, line).inspect_err(|e| {
                    log::error(format_args!("params-test: {line:?}: {e:?}"));
                })?;
                results.push(result);
            }
        }
        let report = brenn_guest::serde_json::json!({ "results": results });
        brenn_guest::publish("report", &report.to_string())?;
        Ok(None)
    }
}

brenn_guest::export_processor!(ProcessorParamsTest);
