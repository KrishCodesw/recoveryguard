package com.recoveryguard.evidence;

public enum RecoverySignal {
    BROKER_UNAVAILABLE,
    BROKER_AVAILABLE,
    LEADER_CHANGED,
    ISR_CHANGED,
    QUORUM_LEADER_CHANGED,
    QUORUM_VOTERS_CHANGED,
    UNCLASSIFIED_CHANGE
}
