package com.recoveryguard.evidence;

public enum RecoverySignal {
    BROKER_UNAVAILABLE,
    BROKER_AVAILABLE,
    LEADER_CHANGED,
    ISR_CHANGED,
    UNCLASSIFIED_CHANGE
}
