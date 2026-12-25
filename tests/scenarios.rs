//! Checks that every scenario of the connector's event integration tests has a test here.
//!
//! The four test classes of the connector that run against a live server are listed below,
//! method by method. A test stands for a scenario by naming it in its documentation as
//! ``Connector scenario: `Class#method` ``, and the file it is in says on which kind of
//! context: every scenario has a test on a DCB context, and the scenarios of the classes the
//! connector runs on a classic context have one there as well. This test fails when a
//! scenario has no test on a kind of context it belongs on, when it has more than one there,
//! or when a test names a scenario the connector does not have on that kind of context.

use std::collections::BTreeMap;

/// The scenarios of the connector, by test class.
const CONNECTOR_SCENARIOS: &[(&str, &[&str])] = &[
    (
        "EventHandlingIntegrationTest",
        &[
            "testCallbackNotifiedOfAvailableEvent",
            "testReadAggregateEvents",
            "testCancelAggregateStream",
            "testReadAggregateEventsAsStream",
            "testEventChannelReconnectsAutomatically",
            "testScheduleAndCancel",
            "testCancelUnknownToken",
            "testSubscribeUsingInitialToken",
            "testResubscribeUsingReceivedTokenContinuesOnStream",
            "testQueryEvents_WithLive",
            "testQueryEvents_WithoutLive",
            "testQuerySnapshotEvents_WithLive",
            "testQuerySnapshotEvents_WithoutLive",
            "testCreateTokenAt",
        ],
    ),
    (
        "DcbEndToEndTest",
        &[
            "streamWhileAppendingWithASingleTagCriterion",
            "streamWhileAppendingWithTwoCriterionsWithTwoTags",
            "streamWhileAppendingWithNoCriteria",
            "streamBeforeAppends",
            "streamAfterAppends",
            "source",
            "sourceAnEmptyEventStore",
            "sourceSingleTagAndEventName",
            "sourceWithSnapshotWhenNoneStored",
            "sourceWithSnapshotWhenPresent",
            "noConditionAppend",
            "tagsFor",
            "addTags",
            "removeTags",
            "addExistingTag",
            "removeNonExistingTag",
            "head",
            "tail",
            "twoNonClashingAppends",
            "twoClashingAppendsWithTheSameCondition",
            "concurrentAppends",
            "transactionRollback",
            "sourceAtTheHead",
            "streamAtTheHead",
            "getSequenceAtEmptyStore",
            "getSequenceAtBeforeAllEvents",
            "getSequenceAtAfterAllEvents",
            "getSequenceAtExactMatch",
            "getSequenceAtBetweenEvents",
            "scheduleEvent",
            "cancelScheduledEvent",
            "rescheduleEvent",
            "rescheduleAndReplaceEvent",
        ],
    ),
    (
        "DcbSnapshotChannelTest",
        &[
            "addSnapshotWithSameSequenceReplacesExisting",
            "addNewSnapshotToEmptyStoreIsRetrievable",
            "addingSnapshotWithPruneEnabledKeepsOnlySnapshotsGreaterOrEqualToAddedSequence",
            "pruningOnlyAffectsSnapshotsWithSameKey",
            "addingSubsequentSnapshotsWithPruneDisabledKeepsAllSnapshots",
            "deleteRangeRemovesSnapshotsWithinExclusiveBounds",
            "deletingAllSnapshotsMakesGetLastThrowException",
            "sequenceBecomesImmediatelyReusableAfterDeletion",
            "listReturnsEmptyWhenNoSnapshotsExistInRange",
            "listReturnsSnapshotsOrderedBySequence",
            "listRespectsInclusiveLowerAndExclusiveUpperBounds",
            "getLastReturnsNullWhenNoSnapshotExistsForKey",
            "switchingFromNonPruningToPruningStrategyCleansUpOldSnapshots",
            "addDeleteAddSameSequenceDemonstratesSequenceReusability",
            "appendingTwoMillionSnapshotsWithPruneEnabledCompletesInReasonableTime",
        ],
    ),
    ("ETChannelTest", &["deleteAll", "replaceAll", "cancel", "fluentApiTest"]),
];

/// The classes the connector runs on a classic context. It runs the other two on a DCB
/// context only.
const ON_A_CLASSIC_CONTEXT: &[&str] = &["EventHandlingIntegrationTest", "ETChannelTest"];

/// The test files that hold the scenarios as a DCB context answers them.
const DCB_SUITES: &[&str] = &[
    include_str!("event_handling.rs"),
    include_str!("dcb_end_to_end.rs"),
    include_str!("dcb_snapshot_channel.rs"),
    include_str!("event_transformation.rs"),
];

/// The test files that hold the scenarios as a classic context answers them.
const CLASSIC_SUITES: &[&str] = &[
    include_str!("classic_event_handling.rs"),
    include_str!("classic_event_transformation.rs"),
];

/// Returns the scenarios the suites name, with how many tests name each.
fn named(suites: &[&str]) -> BTreeMap<String, usize> {
    let mut named = BTreeMap::new();
    for suite in suites {
        // A long scenario name is on the line after the marker.
        let flat = suite.replace("\n/// ", " ");
        for after in flat.split("Connector scenario: `").skip(1) {
            let scenario = after.split('`').next().expect("split yields a first part");
            *named.entry(scenario.to_owned()).or_insert(0) += 1;
        }
    }
    named
}

/// Returns how many scenarios the classes have that `on_this_kind` picks, and what is wrong
/// with the tests `suites` hold for them on a `kind` context: a scenario without a test,
/// one with several, a test for a scenario that is not among them.
fn check(kind: &str, suites: &[&str], on_this_kind: impl Fn(&str) -> bool) -> (usize, Vec<String>) {
    let mut named = named(suites);
    let mut problems = Vec::new();
    let mut total = 0;
    for (class, methods) in CONNECTOR_SCENARIOS {
        if !on_this_kind(class) {
            continue;
        }
        for method in *methods {
            total += 1;
            match named.remove(&format!("{class}#{method}")) {
                Some(1) => {}
                Some(count) => problems.push(format!("{class}#{method} has {count} tests on a {kind} context")),
                None => problems.push(format!("{class}#{method} has no test on a {kind} context")),
            }
        }
    }
    problems.extend(
        named
            .keys()
            .map(|unknown| format!("{unknown} is not a connector scenario on a {kind} context")),
    );
    (total, problems)
}

#[test]
fn every_connector_scenario_has_exactly_one_test_on_a_dcb_context() {
    let (total, problems) = check("DCB", DCB_SUITES, |_| true);

    assert_eq!(total, 66, "the connector has 66 event scenarios");
    assert_eq!(problems, Vec::<String>::new());
}

#[test]
fn every_scenario_the_connector_runs_on_a_classic_context_has_exactly_one_test_there() {
    let (total, problems) = check("classic", CLASSIC_SUITES, |class| ON_A_CLASSIC_CONTEXT.contains(&class));

    assert_eq!(total, 18, "the connector runs 18 event scenarios on a classic context");
    assert_eq!(problems, Vec::<String>::new());
}

/// Checks the check itself, on files made up for it: it has to find the scenario that is
/// missing, the one that has two tests, and the one that belongs to a class the connector
/// does not run on that kind of context.
#[test]
fn a_missing_a_doubled_and_a_misplaced_scenario_are_found() {
    let doubled = "/// Connector scenario: `ETChannelTest#deleteAll`.\n".repeat(2);
    let others = "/// Connector scenario: `ETChannelTest#replaceAll`.\n\
                  /// Connector scenario:\n/// `ETChannelTest#cancel`.\n\
                  /// Connector scenario: `DcbEndToEndTest#source`.\n";

    let (total, problems) = check("classic", &[&doubled, others], |class| class == "ETChannelTest");

    assert_eq!(total, 4);
    assert_eq!(
        problems,
        [
            "ETChannelTest#deleteAll has 2 tests on a classic context",
            "ETChannelTest#fluentApiTest has no test on a classic context",
            "DcbEndToEndTest#source is not a connector scenario on a classic context",
        ]
    );
}
