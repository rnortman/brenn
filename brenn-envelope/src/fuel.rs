//! The figures an activation's fuel is computed from.

/// One of the four figures of an activation's fuel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum FuelFigure {
    /// The least fuel of any activation, before bytes are added.
    Minimum,
    /// Fuel per envelope in the activation's windows.
    PerEnvelope,
    /// Fuel per byte of new body, and of a provider's pending requests.
    PerBodyByte,
    /// Fuel per byte of attachment, new and pending. Granted only with
    /// `blobs`.
    PerAttachmentByte,
}

impl FuelFigure {
    /// Every figure, in the order messages list them.
    pub const ALL: [Self; 4] = [
        Self::Minimum,
        Self::PerEnvelope,
        Self::PerBodyByte,
        Self::PerAttachmentByte,
    ];

    /// The key a `.brenn` document writes the figure under.
    #[must_use]
    pub const fn key(self) -> &'static str {
        match self {
            Self::Minimum => "minimum",
            Self::PerEnvelope => "per_envelope",
            Self::PerBodyByte => "per_body_byte",
            Self::PerAttachmentByte => "per_attachment_byte",
        }
    }

    /// The figure written under `key`, `None` for any other word.
    #[must_use]
    pub fn from_key(key: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|figure| figure.key() == key)
    }
}

/// The four figures one component instance's fuel is computed from. Each field
/// is defined by the [`FuelFigure`] variant of its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FuelFigures {
    pub minimum: u64,
    pub per_envelope: u64,
    pub per_body_byte: u64,
    pub per_attachment_byte: u64,
}

impl FuelFigures {
    /// What an instance is granted when nothing is written, and the least it
    /// is granted whatever is written.
    pub const STANDARD: Self = Self {
        minimum: 50_000_000,
        per_envelope: 10_000_000,
        per_body_byte: 256,
        per_attachment_byte: 256,
    };

    /// The value of `figure`.
    #[must_use]
    pub const fn get(&self, figure: FuelFigure) -> u64 {
        match figure {
            FuelFigure::Minimum => self.minimum,
            FuelFigure::PerEnvelope => self.per_envelope,
            FuelFigure::PerBodyByte => self.per_body_byte,
            FuelFigure::PerAttachmentByte => self.per_attachment_byte,
        }
    }

    /// The figures that `written` amounts to: each the larger of the written
    /// value and the standard, and the standard where nothing is written.
    ///
    /// A written figure means "at least this", so a rise of the standard never
    /// makes a document that was accepted ask for less than it is given.
    #[must_use]
    pub fn effective(written: impl Fn(FuelFigure) -> Option<u64>) -> Self {
        let figure = |figure| {
            let standard = Self::STANDARD.get(figure);
            written(figure).map_or(standard, |value| value.max(standard))
        };
        Self {
            minimum: figure(FuelFigure::Minimum),
            per_envelope: figure(FuelFigure::PerEnvelope),
            per_body_byte: figure(FuelFigure::PerBodyByte),
            per_attachment_byte: figure(FuelFigure::PerAttachmentByte),
        }
    }

    /// The figures on which `self` is below `needed`, in [`FuelFigure::ALL`]
    /// order.
    pub fn short_of(self, needed: Self) -> impl Iterator<Item = FuelFigure> {
        FuelFigure::ALL
            .into_iter()
            .filter(move |&figure| self.get(figure) < needed.get(figure))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_key_names_its_own_figure_and_no_other_word_names_one() {
        for figure in FuelFigure::ALL {
            assert_eq!(FuelFigure::from_key(figure.key()), Some(figure));
        }
        assert_eq!(FuelFigure::from_key("per_byte"), None);
        assert_eq!(FuelFigure::from_key(""), None);
    }

    #[test]
    fn nothing_written_is_the_standard() {
        assert_eq!(FuelFigures::effective(|_| None), FuelFigures::STANDARD);
    }

    #[test]
    fn a_written_figure_raises_only_itself() {
        for raised in FuelFigure::ALL {
            let value = FuelFigures::STANDARD.get(raised) + 1;
            let figures = FuelFigures::effective(|figure| (figure == raised).then_some(value));
            for figure in FuelFigure::ALL {
                let expected = if figure == raised {
                    value
                } else {
                    FuelFigures::STANDARD.get(figure)
                };
                assert_eq!(figures.get(figure), expected, "{raised:?} on {figure:?}");
            }
        }
    }

    #[test]
    fn a_figure_written_at_or_below_the_standard_is_the_standard() {
        assert_eq!(FuelFigures::effective(|_| Some(1)), FuelFigures::STANDARD);
        assert_eq!(
            FuelFigures::effective(|figure| Some(FuelFigures::STANDARD.get(figure))),
            FuelFigures::STANDARD
        );
    }

    #[test]
    fn short_of_names_each_figure_below_the_need() {
        let needed = FuelFigures {
            minimum: 60_000_000,
            per_body_byte: 640,
            ..FuelFigures::STANDARD
        };
        assert_eq!(
            FuelFigures::STANDARD.short_of(needed).collect::<Vec<_>>(),
            [FuelFigure::Minimum, FuelFigure::PerBodyByte]
        );
        assert_eq!(needed.short_of(needed).count(), 0);
        assert_eq!(needed.short_of(FuelFigures::STANDARD).count(), 0);
    }
}
