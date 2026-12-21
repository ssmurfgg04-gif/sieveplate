//! Reachability auditor probe (experiment, Dec 2026).
//!
//! Question: "who can ever reach the money cell, through any chain of grants?"
//! Grants are facts. Reachability is a recursive Datalog rule, the same shape
//! as the transitive closure used in the store's own tests. This probe runs
//! the query layer only (sieveplate_store::datalog), not a live host with
//! capability tables. It proves the query model answer changes correctly
//! when a link is revoked.
//!
//! Run: cargo run -p sieveplate-store --release --example reachability_probe

use sieveplate_store::{datalog_query, parse_program, Term};
use std::time::Instant;

fn names(rows: Vec<Vec<Term>>) -> Vec<String> {
    let mut out: Vec<String> = rows
        .into_iter()
        .map(|row| match &row[0] {
            Term::Sym(s) => s.clone(),
            other => format!("{other}"),
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

fn ask(
    label: &str,
    facts: &[sieveplate_store::Fact],
    rules: &[sieveplate_store::Rule],
    goal: &str,
) {
    let t = Instant::now();
    let rows = datalog_query(facts, rules, goal).expect("query must parse and run");
    let took = t.elapsed();
    println!("{label}: {goal} -> {:?}  ({took:?})", names(rows));
}

fn main() {
    let rules =
        parse_program("reach(X, Y) :- grant(X, Y). reach(X, Y) :- grant(X, Z), reach(Z, Y).")
            .unwrap()
            .rules;

    // Grant graph: intern -> manager -> money, intern -> vault,
    // auditor -> manager, temp -> money (direct holder).
    let facts = parse_program(
        "grant(intern, manager). grant(manager, money). grant(intern, vault). \
         grant(auditor, manager). grant(temp, money).",
    )
    .unwrap()
    .facts;

    println!("== before revoke ==");
    ask("who can reach money", &facts, &rules, "reach(Who, money)?");
    ask("what can intern reach", &facts, &rules, "reach(intern, X)?");

    // Revoke manager -> money. Temp keeps its direct grant.
    let after: Vec<_> = facts
        .iter()
        .filter(|f| {
            !(f.terms.len() == 2
                && f.terms[0] == Term::Sym("manager".into())
                && f.terms[1] == Term::Sym("money".into()))
        })
        .cloned()
        .collect();

    println!("== after revoking manager -> money ==");
    ask("who can reach money", &after, &rules, "reach(Who, money)?");
    ask("what can intern reach", &after, &rules, "reach(intern, X)?");
    ask(
        "what can auditor reach",
        &after,
        &rules,
        "reach(auditor, X)?",
    );
}
