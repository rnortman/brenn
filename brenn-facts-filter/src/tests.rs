use graf_facts::Facts;

use super::*;

const LIST: &str = "\
// facts v1. Next ID: 10.
2 20261201 20261224 Garage door sticks in the cold
 - remote battery replaced
4 20261224 Wifi password is on the
 fridge, says \"Bob\"
5 20261224 20270115 The front
 door squeaks
7 20261226 20270101 Path is C:\\temp
9 20261230 Größe of the GARAGE shelf
";

/// The IDs of the items in `list` that match.
fn selected(list: &str, filter: &str) -> Vec<u32> {
    let parsed = Filter::parse(filter).unwrap_or_else(|error| panic!("{filter:?}: {error}"));
    let facts = Facts::parse(list).unwrap();
    let matching = facts.items().iter().filter(|item| parsed.matches(item));
    matching.map(|item| item.id).collect()
}

#[test]
fn filters_select_these_items() {
    let all: &[u32] = &[2, 4, 5, 7, 9];
    let cases: &[(&str, &[u32])] = &[
        ("", all),
        (" \n\n \r\n ", all),
        ("ID<5", &[2, 4]),
        ("ID<=5", &[2, 4, 5]),
        ("ID=5", &[5]),
        ("ID=005", &[5]),
        ("ID!=5", &[2, 4, 7, 9]),
        ("ID>=5", &[5, 7, 9]),
        ("ID>5", &[7, 9]),
        ("ID > 5", &[7, 9]),
        ("ID<=4294967295", all),
        ("last_used<20261224", &[2]),
        ("last_used<=20261224", &[2, 4, 5]),
        ("last_used=20261224", &[4, 5]),
        ("last_used!=20261224", &[2, 7, 9]),
        ("last_used>=20261224", &[4, 5, 7, 9]),
        ("last_used>20261224", &[7, 9]),
        // Items 4 and 9 have no expiry date.
        ("expiry<20270101", &[2]),
        ("expiry<=20270101", &[2, 7]),
        ("expiry=20270101", &[7]),
        ("expiry!=20270101", &[2, 4, 5, 9]),
        ("expiry>=20270101", &[4, 5, 7, 9]),
        ("expiry>20270101", &[4, 5, 9]),
        ("expiry>99991231", &[4, 9]),
        ("text~garage", &[2, 9]),
        ("text~GRÖSSE", &[]),
        ("text~GRÖß", &[9]),
        ("text~\"front door\"", &[5]),
        ("text~\"front\n  door\"", &[5]),
        ("text~\"the fridge\"", &[4]),
        (r#"text~"says \"bob\"""#, &[4]),
        (r#"text~"c:\\temp""#, &[7]),
        (r"text~c:\temp", &[7]),
        ("text~\"\"", all),
        ("ID>4\nlast_used>20261224", &[7, 9]),
        ("\n ID>4 \r\n\n  last_used>20261224\n", &[7, 9]),
        ("ID>4 AND last_used>20261224", &[7, 9]),
        ("ID=2 OR ID=7", &[2, 7]),
        ("ID=2 OR\nID=7", &[2, 7]),
        ("ID=2\nOR ID=7", &[2, 7]),
        ("ID>4\nAND ID<9", &[5, 7]),
        ("(\nID=2 OR\nID=7\n)", &[2, 7]),
        ("(ID=2 OR ID=9) AND text~shelf", &[9]),
        ("ID=2 OR ID=9 AND text~shelf", &[2, 9]),
        ("ID=2 OR ID=9\nAND text~shelf", &[2, 9]),
        ("(ID>4)\n(ID<9)", &[5, 7]),
        ("ID>4 AND text~shelf OR text~battery", &[2, 9]),
        ("ID>4\ntext~shelf OR text~battery", &[9]),
    ];
    for (filter, expected) in cases {
        assert_eq!(selected(LIST, filter), *expected, "{filter:?}");
    }
}

#[test]
fn every_form_of_sigma_is_the_same_letter() {
    let list = "\
// facts v1. Next ID: 4.
1 20261226 Garage ΟΔΟΣΑ
2 20261226 Garage οδος
3 20261226 Garage
";
    for filter in ["text~ΟΔΟΣ", "text~οδος", "text~οδοσ"] {
        assert_eq!(selected(list, filter), [1, 2], "{filter:?}");
    }
}

#[test]
fn the_example_is_one_filter_of_three_lines() {
    let (_, example) = FILTER_DESCRIPTION
        .split_once(" Example:\n\n")
        .expect("an example");
    assert_eq!(Filter::parse(example).unwrap().0.len(), 3);
    let list = "\
// facts v1. Next ID: 10.
4 20261226 Garage door fixed
5 20261223 Garage door fixed
6 20261226 Dishwasher leaks
7 20261226 20270201 Dishwasher leaks
8 20261224 The front door squeaks
9 20261226 20270131 Dishwasher leaks
";
    assert_eq!(selected(list, example), [8, 9]);
}

#[test]
fn faulty_filters_are_refused_in_these_words() {
    let long = format!("ID>4 {}", "é".repeat(41));
    let long_answer = format!("cannot read this part: {}[…]", "é".repeat(40));
    let whole = format!("ID>4 {}", "é".repeat(40));
    let whole_answer = format!("cannot read this part: {}", "é".repeat(40));
    for (filter, expected) in [
        (
            "ID>4 last_used>=20261224",
            "cannot read this part: last_used>=20261224",
        ),
        (
            "ID>4 text~a OR text~b",
            "cannot read this part: text~a OR text~b",
        ),
        ("(ID>4 ID<9)", "cannot read this part: ID<9)"),
        ("(ID>4\nID<9)", "cannot read this part: ID<9)"),
        ("text~garage door", "cannot read this part: door"),
        ("id>4", "cannot read this part: id>4"),
        ("ID==4", "cannot read this part: =4"),
        ("ID>4 or ID<2", "cannot read this part: or ID<2"),
        ("()", "cannot read this part: )"),
        ("last_used>2026-12-24", "cannot read this part: 2026-12-24"),
        ("last_used>5\nID<9\n", "cannot read this part: 5 ID<9"),
        ("last_used>5", "cannot read this part: 5"),
        (&long, &long_answer),
        (&whole, &whole_answer),
        ("ID>4 AND", "incomplete"),
        ("ID>4 AND\n", "incomplete"),
        ("text~", "incomplete"),
        ("(ID>4", "incomplete"),
        ("text~\"open", "incomplete"),
        ("last_used>20269999", "20269999 is not a date"),
        ("expiry=00000000", "00000000 is not a date"),
        ("(ID=1 OR ID>4294967296)", "4294967296 is not an ID"),
    ] {
        let error = Filter::parse(filter).unwrap_err();
        assert_eq!(error.to_string(), expected, "{filter:?}");
    }
}

#[test]
fn deep_nesting_is_refused_and_does_not_overflow_the_stack() {
    let nested = |levels: usize| format!("{}ID>4{}", "(".repeat(levels), ")".repeat(levels));
    let on_2_mib = |filter: String| {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || Filter::parse(&filter).map(drop))
            .unwrap()
            .join()
            .unwrap()
    };
    assert_eq!(on_2_mib(nested(61)), Ok(()));
    for filter in [nested(62), "(".repeat(100_000)] {
        let error = on_2_mib(filter).unwrap_err();
        assert_eq!(error.to_string(), "too many nested parentheses");
    }
}
