//! Checks that every scenario of the connector's event integration tests has a test here.
//!
//! The four test classes of the connector that run against a live server are listed below,
//! method by method. A test stands for a scenario by naming it in its documentation as
//! ``Connector scenario: `Class#method` ``. This test fails when a scenario has no test,
//! when one has more than one, or when a test names a scenario the connector does not have.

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

/// The test files that stand for the connector's scenarios.
const SUITES: &[&str] = &[
    include_str!("event_handling.rs"),
    include_str!("dcb_end_to_end.rs"),
    include_str!("dcb_snapshot_channel.rs"),
    include_str!("event_transformation.rs"),
];

/// Returns the scenarios the suites name, with how many tests name each.
fn named() -> BTreeMap<String, usize> {
    let mut named = BTreeMap::new();
    for suite in SUITES {
        // A long scenario name is on the line after the marker.
        let flat = suite.replace("\n/// ", " ");
        for after in flat.split("Connector scenario: `").skip(1) {
            let scenario = after.split('`').next().expect("split yields a first part");
            *named.entry(scenario.to_owned()).or_insert(0) += 1;
        }
    }
    named
}

#[test]
fn every_connector_scenario_has_exactly_one_test() {
    let mut named = named();
    let mut problems = Vec::new();
    let mut total = 0;
    for (class, methods) in CONNECTOR_SCENARIOS {
        for method in *methods {
            total += 1;
            match named.remove(&format!("{class}#{method}")) {
                Some(1) => {}
                Some(count) => problems.push(format!("{class}#{method} has {count} tests")),
                None => problems.push(format!("{class}#{method} has no test")),
            }
        }
    }
    problems.extend(
        named
            .keys()
            .map(|unknown| format!("{unknown} is not a connector scenario")),
    );

    assert_eq!(total, 66, "the connector has 66 event scenarios");
    assert_eq!(problems, Vec::<String>::new());
}
