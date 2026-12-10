package com.recoveryguard.evidence;

/** The kinds of evidence represented in a reconstructed timeline. */
public enum TimelineEntryType {
    SNAPSHOT,
    BROKER_EVENT,
    PARTITION_EVENT,
    QUORUM_EVENT,
    UNCLASSIFIED_CHANGE
}
