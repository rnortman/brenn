// The `mqtt-port` test fixture, built on the guest SDK.
//
// Every new text message on `in` is a script: commands separated by newlines
// or `;`, run in order. Each command appends one result word to the
// activation's report, a JSON object `{"results": [...]}` published untyped on
// `report` after every other publish of the activation. The host traps the
// activation on a typed publish to a port not declared `on mqtt`, and then no
// report is published.
//
// Commands:
//
//   mp <port> <text> [<option> ...]
//                                  -> id:<uuid> | invalid-parameter
//                                     | invalid-option | <publish-error>,
//                                     through `mqtt_port::publish`; a <text>
//                                     of `-` is an empty body
//   handle session <text> <id> [<option> ...]
//                                  -> as `mp`, through the generated `session`
//                                     handle, publishing `{"text": <text>}`
//                                     with `id` = <id>; a <name>=<value>
//                                     option is an error
//   outcome <port>                 -> the input port `mqtt_port::outcome_port`
//                                     names | none
//   parked <port>                  -> the bodies of the port's deferred window,
//                                     release-ordered, joined by `,`; `-` when
//                                     it is empty, `none` when there is none
//   edit <port> <index> <text>     -> ok | the error (ports.defer-edit)
//
// Options:
//
//   <name>=<value>   a parameter value
//   qos:<n>          the stated QoS
//   retain:<bool>    the stated retain flag
//   life:<secs>      a stated lifetime of that many seconds
//   life:forever     a stated lifetime with no end
//   @<millis>        deliver-after, epoch milliseconds

mod spec;

use std::num::NonZeroU32;

use brenn_guest::mqtt_port::{self, Lifetime, PublishError, PublishJsonError, PublishOptions};
use brenn_guest::{Activation, Body, Error, Message, Processor, PublishAttachmentsError, log};

struct ProcessorMqttPortTest;

/// What the `handle` command publishes on `session`.
#[derive(brenn_guest::serde::Serialize)]
#[serde(crate = "brenn_guest::serde")]
struct SessionBody<'a> {
    text: &'a str,
}

impl spec::SessionPayload for SessionBody<'_> {}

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

/// The result word of a typed publish.
fn published(result: Result<brenn_guest::uuid::Uuid, PublishError>) -> String {
    match result {
        Ok(id) => format!("id:{id}"),
        Err(PublishError::InvalidParameter(_)) => "invalid-parameter".to_string(),
        Err(PublishError::InvalidOption(_)) => "invalid-option".to_string(),
        Err(PublishError::Plain(e)) => plain_word(&e).to_string(),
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

fn number<T: std::str::FromStr>(text: &str, what: &str) -> Result<T, Error> {
    text.parse()
        .map_err(|_| Error::failed(format!("{what} {text:?} is not a number")))
}

/// The options the remaining words state, and the parameter values among them.
struct Stated<'a> {
    parameters: Vec<(&'a str, &'a str)>,
    deliver_after: Option<u64>,
    qos: Option<u8>,
    retain: Option<bool>,
    lifetime: Option<Lifetime>,
}

impl<'a> Stated<'a> {
    fn parse(words: impl Iterator<Item = &'a str>) -> Result<Stated<'a>, Error> {
        let mut stated = Stated {
            parameters: Vec::new(),
            deliver_after: None,
            qos: None,
            retain: None,
            lifetime: None,
        };
        for arg in words {
            if let Some(at) = arg.strip_prefix('@') {
                stated.deliver_after = Some(number(at, "deliver-after")?);
            } else if let Some(qos) = arg.strip_prefix("qos:") {
                stated.qos = Some(number(qos, "qos")?);
            } else if let Some(retain) = arg.strip_prefix("retain:") {
                stated.retain = Some(match retain {
                    "true" => true,
                    "false" => false,
                    other => return Err(Error::failed(format!("retain {other:?} is no bool"))),
                });
            } else if let Some(life) = arg.strip_prefix("life:") {
                stated.lifetime = Some(if life == "forever" {
                    Lifetime::Forever
                } else {
                    let secs: u32 = number(life, "lifetime")?;
                    Lifetime::Seconds(NonZeroU32::new(secs).ok_or_else(|| {
                        Error::failed("the SDK cannot state a lifetime of zero seconds")
                    })?)
                });
            } else {
                stated.parameters.push(
                    arg.split_once('=').ok_or_else(|| {
                        Error::failed(format!("option {arg:?} is not name=value"))
                    })?,
                );
            }
        }
        Ok(stated)
    }

    fn options(&self) -> PublishOptions {
        PublishOptions {
            urgency: None,
            deliver_after: self.deliver_after,
            qos: self.qos,
            retain: self.retain,
            lifetime: self.lifetime,
        }
    }
}

/// Run one command and return its result word.
fn command(activation: &Activation, line: &str) -> Result<String, Error> {
    let mut words = line.split_whitespace();
    let verb = word(words.next(), "command")?;
    let port = word(words.next(), "port")?;
    let result = match verb {
        "mp" => {
            let text = word(words.next(), "text")?;
            let text = if text == "-" { "" } else { text };
            let stated = Stated::parse(words.by_ref())?;
            published(mqtt_port::publish(
                port,
                text,
                &[],
                &stated.parameters,
                stated.options(),
            ))
        }
        "handle" => {
            if port != spec::port::SESSION {
                return Err(Error::failed(format!(
                    "handle: only `session` has a generated handle here, not {port:?}"
                )));
            }
            let text = word(words.next(), "text")?;
            let id = word(words.next(), "id")?;
            let stated = Stated::parse(words.by_ref())?;
            if !stated.parameters.is_empty() {
                return Err(Error::failed(
                    "handle: the handle's one parameter is <id>, not a name=value option",
                ));
            }
            match spec::session().publish(
                &SessionBody { text },
                spec::SessionParameters { id },
                stated.options(),
            ) {
                Ok(id) => format!("id:{id}"),
                Err(PublishJsonError::Publish(e)) => published(Err(e)),
                Err(e) => return Err(e.into()),
            }
        }
        "outcome" => {
            let named = if port == spec::port::SESSION {
                spec::session::<SessionBody<'_>>().outcome_port()
            } else {
                mqtt_port::outcome_port(port)
            };
            named.unwrap_or_else(|| "none".to_string())
        }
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

impl Processor for ProcessorMqttPortTest {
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
                    log::error(format_args!("mqtt-port-test: {line:?}: {e:?}"));
                })?;
                results.push(result);
            }
        }
        let report = brenn_guest::serde_json::json!({ "results": results });
        brenn_guest::publish("report", &report.to_string())?;
        Ok(None)
    }
}

brenn_guest::export_processor!(ProcessorMqttPortTest);
